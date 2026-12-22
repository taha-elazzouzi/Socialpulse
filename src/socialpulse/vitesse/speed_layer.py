"""
COUCHE VITESSE (Lambda) : Spark Structured Streaming, tourne en continu.

Deux requêtes de streaming :
  1. Kafka (posts_raw)  ->  BRONZE  (bronze/posts_stream)          données brutes, sans perte
  2. BRONZE (flux Delta) -> micro-lots (foreachBatch) :
        parsing + nettoyage + pseudonymisation   (MÊMES fonctions que le batch)
        contrôle qualité Great Expectations      (rejets -> quarantaine)
        SILVER  silver/posts_speed               (MERGE = déduplication)
        GOLD    faits_posts_speed (sentiment) + tendances_speed + volumes_speed
        PostgreSQL : tendances_temps_reel, activite_minute, metriques_streaming (pour Grafana)
"""
import os
import time

from pyspark.sql import functions as F

from socialpulse import config
from socialpulse.commun import lakehouse, nettoyage, postgres, sentiment
from socialpulse.commun.schemas import SCHEMA_BRONZE, SCHEMA_FAITS, SCHEMA_QUARANTAINE, SCHEMA_SILVER
from socialpulse.commun.spark_session import creer_session
from socialpulse.gold.gold_batch import COLONNES_FAITS
from socialpulse.silver import qualite

INTERVALLE = os.getenv("INTERVALLE_MICRO_LOT", "30 seconds")
MAX_OFFSETS_PAR_LOT = int(os.getenv("MAX_OFFSETS_PAR_LOT", "5000"))

_cache_modele = {"modele": None, "charge_a": 0.0}


def modele_courant(spark):
    """Le modèle champion peut être remplacé par Airflow : on le recharge toutes les 5 minutes."""
    if time.time() - _cache_modele["charge_a"] > 300:
        _cache_modele["modele"] = sentiment.charger_modele_sentiment(spark)
        _cache_modele["charge_a"] = time.time()
    return _cache_modele["modele"]


# ------------------------------------------------------------------ Requête 1
def demarrer_kafka_vers_bronze(spark):
    flux = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.TOPIC_POSTS)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PAR_LOT)
        .option("failOnDataLoss", "false")
        .load()
    )
    bronze = flux.select(
        F.col("value").cast("string").alias("valeur"),                      # message brut, intact
        F.lit("kafka").alias("origine"),
        F.concat_ws(":", "topic", "partition", "offset").alias("detail_source"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingestion_ts"),
    )
    return (
        bronze.writeStream.format("delta").outputMode("append")
        .option("checkpointLocation", config.chemin("checkpoints", "stream_bronze"))
        .trigger(processingTime=INTERVALLE)
        .queryName("kafka_vers_bronze")
        .start(config.chemin("bronze", "posts_stream"))
    )


# ------------------------------------------------------------------ Requête 2
def traiter_micro_lot(lot, id_lot):
    """Appelée par Spark pour chaque micro-lot de lignes Bronze."""
    debut = time.time()
    spark = lot.sparkSession
    lot = lot.persist()
    nb_recus = lot.count()
    if nb_recus == 0:
        lot.unpersist()
        return

    # Latence = temps entre l'arrivée du message dans Kafka et son traitement ici
    latence = lot.agg(F.avg(F.current_timestamp().cast("double") - F.col("kafka_ts").cast("double"))).first()[0]

    # 1) Parsing, nettoyage, pseudonymisation (code partagé avec le batch)
    posts = nettoyage.typer_et_nettoyer(nettoyage.parser_posts(lot)).dropDuplicates(["post_id"])

    # 2) Contrôle qualité Great Expectations
    controle = qualite.ajouter_controle_qualite(posts.repartition(1)).persist()
    valides = controle.filter("est_valide").select(*nettoyage.COLONNES_SILVER)
    rejets = controle.filter(~F.col("est_valide")).select(
        *nettoyage.COLONNES_SILVER, F.lit("stream").alias("origine"), "raison_rejet", F.current_timestamp().alias("rejete_le"))
    nb_valides, nb_rejetes = valides.count(), rejets.count()

    # 3) SILVER : MERGE insert-only -> un post rejoué par Kafka n'est jamais inséré deux fois
    lakehouse.inserer_si_absent(spark, valides, "silver", "posts_speed", ["post_id"])
    if nb_rejetes:
        lakehouse.ecrire(rejets, "silver", "quarantaine", mode="append")

    if nb_valides:
        # 4) GOLD : sentiment (modèle champion, ou lexique de repli) puis faits par post
        faits = sentiment.ajouter_sentiment(valides, modele_courant(spark)).select(*COLONNES_FAITS).persist()
        lakehouse.inserer_si_absent(spark, faits, "gold", "faits_posts_speed", ["post_id"])

        # 5) On recalcule les agrégats des seules heures touchées par ce lot (calcul idempotent)
        heures_touchees = faits.select("heure").distinct()
        faits_heures = lakehouse.lire(spark, "gold", "faits_posts_speed").join(heures_touchees, "heure", "left_semi")
        tendances = nettoyage.agreger_tendances(faits_heures)
        volumes = nettoyage.agreger_volumes(faits_heures)
        lakehouse.upsert(spark, tendances, "gold", "tendances_speed", ["hashtag", "langue", "heure"])
        lakehouse.upsert(spark, volumes, "gold", "volumes_speed", ["heure", "langue"])

        # 6) Couche de service temps réel pour Grafana
        try:
            publier_temps_reel(tendances, faits)
        except Exception as erreur:      # PostgreSQL indisponible ne doit pas arrêter le streaming
            print(f"[AVERTISSEMENT] export PostgreSQL impossible pour le lot {id_lot} : {erreur}")
        faits.unpersist()

    duree = time.time() - debut
    try:
        postgres.executer(
            "INSERT INTO serving.metriques_streaming (lot_id, nb_recus, nb_valides, nb_rejetes, latence_s, duree_traitement_s) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (int(id_lot), nb_recus, nb_valides, nb_rejetes, float(latence or 0.0), duree))
        nettoyer_postgres()
    except Exception as erreur:
        print(f"[AVERTISSEMENT] métriques non écrites : {erreur}")
    print(f"[lot {id_lot}] reçus={nb_recus} valides={nb_valides} rejetés={nb_rejetes} latence={latence or 0:.1f}s durée={duree:.1f}s")
    controle.unpersist()
    lot.unpersist()


def _texte_heure(colonne):
    return F.date_format(colonne, "yyyy-MM-dd HH:mm:ss")


def publier_temps_reel(tendances, faits):
    """Upserts dans PostgreSQL (petits volumes : on passe par psycopg2)."""
    lignes = [tuple(r) for r in tendances.select(
        "hashtag", "langue", _texte_heure("heure"), "nb_posts", "nb_positifs", "nb_negatifs", "nb_neutres",
        "score_sentiment_moyen", "nb_auteurs").collect()]
    postgres.executer_lignes(
        """INSERT INTO serving.tendances_temps_reel
           (hashtag, langue, heure, nb_posts, nb_positifs, nb_negatifs, nb_neutres, score_sentiment_moyen, nb_auteurs)
           VALUES %s
           ON CONFLICT (hashtag, langue, heure) DO UPDATE SET
             nb_posts = EXCLUDED.nb_posts, nb_positifs = EXCLUDED.nb_positifs, nb_negatifs = EXCLUDED.nb_negatifs,
             nb_neutres = EXCLUDED.nb_neutres, score_sentiment_moyen = EXCLUDED.score_sentiment_moyen,
             nb_auteurs = EXCLUDED.nb_auteurs, maj_le = now()""",
        lignes)

    # Débit par minute de traitement (cumulatif : un lot ajoute ses posts à la minute en cours)
    par_minute = faits.groupBy(F.date_trunc("minute", F.current_timestamp()).alias("minute"), "langue").agg(
        F.count("*").alias("nb_posts"), F.sum("score_sentiment").alias("somme_score"))
    lignes_minute = [tuple(r) for r in par_minute.select(
        _texte_heure("minute"), "langue", "nb_posts", "somme_score").collect()]
    postgres.executer_lignes(
        """INSERT INTO serving.activite_minute (minute, langue, nb_posts, somme_score) VALUES %s
           ON CONFLICT (minute, langue) DO UPDATE SET
             nb_posts = serving.activite_minute.nb_posts + EXCLUDED.nb_posts,
             somme_score = serving.activite_minute.somme_score + EXCLUDED.somme_score""",
        lignes_minute)


def nettoyer_postgres():
    """Rétention : on ne garde que 48 h de temps réel dans PostgreSQL (minimisation RGPD / performance)."""
    postgres.executer("DELETE FROM serving.tendances_temps_reel WHERE heure < now() - interval '48 hours'")
    postgres.executer("DELETE FROM serving.activite_minute WHERE minute < now() - interval '24 hours'")
    postgres.executer("DELETE FROM serving.metriques_streaming WHERE horodatage < now() - interval '24 hours'")


def demarrer_bronze_vers_silver_gold(spark):
    flux = (
        spark.readStream.format("delta")
        .option("skipChangeCommits", "true")      # tolère les suppressions RGPD faites dans Bronze
        .option("maxFilesPerTrigger", 20)
        .load(config.chemin("bronze", "posts_stream"))
    )
    return (
        flux.writeStream.foreachBatch(traiter_micro_lot)
        .option("checkpointLocation", config.chemin("checkpoints", "stream_silver_gold"))
        .trigger(processingTime=INTERVALLE)
        .queryName("bronze_vers_silver_gold")
        .start()
    )


def main():
    spark = creer_session("couche_vitesse")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    # Un flux Delta ne peut pas lire une table inexistante : on les crée vides au premier démarrage
    lakehouse.creer_table_vide_si_absente(spark, "bronze", "posts_stream", SCHEMA_BRONZE)
    lakehouse.creer_table_vide_si_absente(spark, "silver", "posts_speed", SCHEMA_SILVER)
    lakehouse.creer_table_vide_si_absente(spark, "silver", "quarantaine", SCHEMA_QUARANTAINE)
    lakehouse.creer_table_vide_si_absente(spark, "gold", "faits_posts_speed", SCHEMA_FAITS)

    demarrer_kafka_vers_bronze(spark)
    demarrer_bronze_vers_silver_gold(spark)
    print("Couche vitesse démarrée. Ctrl+C pour arrêter.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
