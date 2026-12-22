"""
ML (non supervisé) : DÉTECTION DE SUJETS avec LDA (Latent Dirichlet Allocation, MLlib).

LDA découvre des "sujets" = groupes de mots qui apparaissent ensemble. On :
  1. transforme les textes en sacs de mots (CountVectorizer) ;
  2. entraîne LDA (k sujets) ;
  3. écrit les mots-clés de chaque sujet et le nombre de posts par sujet et par jour (Gold).
"""
import os

import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.clustering import LDA
from pyspark.ml.feature import CountVectorizer, RegexTokenizer, StopWordsRemover
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from socialpulse import config
from socialpulse.commun import lakehouse
from socialpulse.commun.sentiment import MOTS_NEGATIFS, MOTS_POSITIFS, SEPARATEUR_MOTS
from socialpulse.commun.spark_session import creer_session

NB_SUJETS = int(os.getenv("NB_SUJETS", "7"))
MAX_LIGNES = int(os.getenv("MAX_LIGNES_LDA", "100000"))
# Mots "de liaison" très fréquents qui n'apportent rien au sujet (jetons de masquage inclus)
MOTS_PARASITES = ["url", "email", "utilisateur", "tel", "autour", "sujet", "puis", "parler", "fait", "aujourd",
                  "hui", "cc", "information", "rappel", "note", "info", "matin", "prévu", "demain", "reminder",
                  "update", "fyi", "contact", "appelez", "suis", "très", "vrai", "vraiment", "franchement",
                  "tout", "résultat", "nouvelle", "belle", "quelle", "pas", "comme"]
# Pour trouver des sujets (et non des opinions) on retire aussi les mots d'opinion et les mots vides anglais
MOTS_OPINION = MOTS_POSITIFS + MOTS_NEGATIFS + ["news", "work", "really", "this", "about", "good", "bad"]


def main():
    spark = creer_session("entrainement_sujets")
    mlflow.set_tracking_uri(config.MLFLOW_URI)
    mlflow.set_experiment("socialpulse_sujets")

    silver = lakehouse.lire(spark, "silver", "posts_batch")
    echantillon = silver.select("post_id", "jour", "texte_nettoye")
    total = echantillon.count()
    app = echantillon.sample(fraction=min(1.0, MAX_LIGNES / max(total, 1)), seed=7)

    prepa = Pipeline(stages=[
        RegexTokenizer(inputCol="texte_nettoye", outputCol="tokens", pattern=SEPARATEUR_MOTS, gaps=True, minTokenLength=3),
        StopWordsRemover(inputCol="tokens", outputCol="mots",
                         stopWords=StopWordsRemover.loadDefaultStopWords("french") + StopWordsRemover.loadDefaultStopWords("english")
                                  + MOTS_PARASITES + MOTS_OPINION),
        CountVectorizer(inputCol="mots", outputCol="compte", vocabSize=2000, minDF=20),
    ]).fit(app)
    vocabulaire = prepa.stages[-1].vocabulary

    with mlflow.start_run(run_name="lda"):
        mlflow.log_params({"k": NB_SUJETS, "max_iter": 20, "taille_vocabulaire": len(vocabulaire), "nb_posts": app.count()})
        lda = LDA(k=NB_SUJETS, maxIter=20, featuresCol="compte", seed=42, optimizer="online")
        modele = lda.fit(prepa.transform(app))
        mlflow.log_metrics({"log_perplexity": modele.logPerplexity(prepa.transform(app)),
                            "log_vraisemblance": modele.logLikelihood(prepa.transform(app))})

        # ---- Mots-clés de chaque sujet
        lignes, libelles = [], {}
        for ligne in modele.describeTopics(maxTermsPerTopic=8).collect():
            termes = [vocabulaire[i] for i in ligne["termIndices"]]
            libelles[ligne["topic"]] = " / ".join(termes[:3])
            for rang, (terme, poids) in enumerate(zip(termes, ligne["termWeights"]), start=1):
                lignes.append((int(ligne["topic"]), rang, terme, float(poids), libelles[ligne["topic"]]))
        sujets = spark.createDataFrame(lignes, "sujet_id int, rang int, terme string, poids double, libelle string")
        lakehouse.ecrire(sujets, "gold", "sujets_lda", mode="overwrite", overwriteSchema="true")
        mlflow.log_dict({str(k): v for k, v in libelles.items()}, "libelles_sujets.json")

    # ---- Sujet dominant de chaque post -> volume par sujet et par jour
    attribue = (
        modele.transform(prepa.transform(silver.select("jour", "texte_nettoye")))
        .withColumn("distribution", vector_to_array(F.col("topicDistribution")))
        .select("jour", F.expr("array_position(distribution, array_max(distribution)) - 1").cast("int").alias("sujet_id"))
    )
    par_jour = attribue.groupBy("jour", "sujet_id").agg(F.count("*").alias("nb_posts"))
    mapping = spark.createDataFrame([(int(k), v) for k, v in libelles.items()], "sujet_id int, libelle string")
    lakehouse.ecrire(par_jour.join(mapping, "sujet_id"), "gold", "sujets_par_jour", mode="overwrite", overwriteSchema="true")

    modele.write().overwrite().save(config.chemin("modeles", "lda"))
    print("Sujets découverts :", libelles)
    spark.stop()


if __name__ == "__main__":
    main()
