"""Création de la SparkSession (mode local) avec Delta Lake."""
import os

from pyspark.sql import SparkSession

from socialpulse.config import SPARK_DRIVER_MEMORY

OPTIONS_JAVA = "-Dio.netty.tryReflectionSetAccessible=true --add-opens=java.base/java.nio=ALL-UNNAMED"


def creer_session(nom: str, delta: bool = True) -> SparkSession:
    """
    Crée une SparkSession locale.

    delta=True active Delta Lake (les jars Delta sont déjà dans l'image Docker).
    delta=False sert uniquement aux tests unitaires sur la machine du développeur
    (la variable SPARK_SANS_DELTA=1 force aussi ce mode pour les tests sans jars Delta).
    """
    delta = delta and os.getenv("SPARK_SANS_DELTA") != "1"
    builder = (
        SparkSession.builder.appName(nom)
        .master("local[*]")
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "8")      # peu de données : 8 suffisent
        .config("spark.sql.session.timeZone", "UTC")      # tout le projet est en UTC
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
        # Arrow (utilisé par mapInPandas / Great Expectations) a besoin de cette option avec Java 17+
        .config("spark.driver.extraJavaOptions", OPTIONS_JAVA)
        .config("spark.executor.extraJavaOptions", OPTIONS_JAVA)
    )
    if delta:
        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
