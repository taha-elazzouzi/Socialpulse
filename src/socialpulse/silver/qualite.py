"""
Contrôle qualité avec GREAT EXPECTATIONS, appliqué à l'ENTRÉE de la couche Silver.

Principe : chaque règle est une "expectation" Great Expectations. Spark découpe les
données en petits blocs pandas (mapInPandas), GE valide chaque bloc et nous donne les
lignes en échec. Une ligne qui viole au moins une règle est envoyée en QUARANTAINE
(avec la raison) au lieu d'entrer dans Silver.

Le même code sert pour le batch (silver_batch) et pour le streaming (micro-lots).
"""
import os

os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")   # pas de télémétrie
os.environ.setdefault("TQDM_DISABLE", "1")                # pas de barres de progression dans les logs

import great_expectations as gx
import great_expectations.expectations as gxe
from great_expectations.data_context.types.base import ProgressBarsConfig
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

SOURCES_VALIDES = ["bluesky", "synthetique", "historique"]
LABELS_VALIDES = ["positif", "negatif", "neutre"]

# Colonnes passées à Great Expectations (pas besoin des tableaux comme hashtags)
COLONNES_CONTROLE = [
    "post_id", "auteur_hash", "texte_nettoye", "langue", "date_publication",
    "ecart_jours", "source", "sentiment_label", "nb_mots",
]


def construire_regles() -> list:
    """Liste de (nom de règle, expectation GE). Les noms servent dans la table de quarantaine."""
    return [
        ("post_id_non_nul", gxe.ExpectColumnValuesToNotBeNull(column="post_id")),
        ("auteur_non_nul", gxe.ExpectColumnValuesToNotBeNull(column="auteur_hash")),
        ("texte_non_nul", gxe.ExpectColumnValuesToNotBeNull(column="texte_nettoye")),
        ("nb_mots_entre_1_et_600", gxe.ExpectColumnValuesToBeBetween(column="nb_mots", min_value=1, max_value=600)),
        ("date_non_nulle", gxe.ExpectColumnValuesToNotBeNull(column="date_publication")),
        # un post ne peut pas venir du futur (tolérance 1h) ni avoir plus de 10 ans
        ("date_plausible", gxe.ExpectColumnValuesToBeBetween(column="ecart_jours", min_value=-0.05, max_value=3650)),
        ("langue_valide", gxe.ExpectColumnValuesToMatchRegex(column="langue", regex=r"^(?:[a-z]{2,3}|inconnue)$")),
        ("source_valide", gxe.ExpectColumnValuesToBeInSet(column="source", value_set=SOURCES_VALIDES)),
        ("source_non_nulle", gxe.ExpectColumnValuesToNotBeNull(column="source")),
        ("label_valide", gxe.ExpectColumnValuesToBeInSet(column="sentiment_label", value_set=LABELS_VALIDES)),
    ]


_BATCH_DEF = None


def _batch_definition():
    """Le contexte GE est créé une seule fois par processus (c'est la partie la plus coûteuse)."""
    global _BATCH_DEF
    if _BATCH_DEF is None:
        contexte = gx.get_context(mode="ephemeral")
        contexte.variables.progress_bars = ProgressBarsConfig(globally=False, metric_calculations=False)
        source = contexte.data_sources.add_pandas("pandas_spark")
        actif = source.add_dataframe_asset("posts")
        _BATCH_DEF = actif.add_batch_definition_whole_dataframe("lot")
    return _BATCH_DEF


def valider_pandas(pdf: pd.DataFrame) -> pd.DataFrame:
    """Valide un bloc pandas et renvoie le même bloc + colonnes est_valide et raison_rejet."""
    pdf = pdf.reset_index(drop=True)
    raisons = [[] for _ in range(len(pdf))]
    if len(pdf) > 0:
        lot = _batch_definition().get_batch(batch_parameters={"dataframe": pdf[COLONNES_CONTROLE]})
        for nom, expectation in construire_regles():
            resultat = lot.validate(expectation, result_format={"result_format": "COMPLETE"})
            if not resultat.success:
                for indice in resultat.result.get("unexpected_index_list", []):
                    raisons[indice].append(nom)
    pdf["est_valide"] = [len(r) == 0 for r in raisons]
    pdf["raison_rejet"] = [";".join(r) if r else None for r in raisons]
    return pdf


def ajouter_controle_qualite(df: DataFrame) -> DataFrame:
    """Ajoute les colonnes est_valide / raison_rejet (exécution distribuée de GE).
    df doit contenir les colonnes Silver ; ecart_jours est calculée ici."""
    colonnes_silver = df.columns
    avec_ecart = df.withColumn(
        "ecart_jours",
        (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("date_publication")) / 86400.0,
    )
    # Attention : StructType.add() modifie l'objet d'origine, on construit donc un nouveau schéma
    schema_sortie = StructType(list(avec_ecart.schema.fields) + [
        StructField("est_valide", BooleanType()), StructField("raison_rejet", StringType()),
    ])

    def _fonction(iterateur):
        for bloc in iterateur:
            yield valider_pandas(bloc)

    controle = avec_ecart.mapInPandas(_fonction, schema_sortie)
    return controle.select(*colonnes_silver, "est_valide", "raison_rejet")


def resume_par_regle(rejets: DataFrame) -> DataFrame:
    """Nombre de lignes rejetées par règle (une ligne peut violer plusieurs règles)."""
    return (
        rejets.select(F.explode(F.split("raison_rejet", ";")).alias("regle"))
        .groupBy("regle").agg(F.count("*").alias("nb_rejets"))
    )
