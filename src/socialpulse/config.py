"""
Configuration centrale du projet SocialPulse.

Toutes les valeurs viennent des variables d'environnement (définies dans
docker-compose.yml / .env). Les valeurs par défaut permettent aussi de lancer
les scripts à la main pendant le développement.
"""
import os

# ---------------------------------------------------------------- Lakehouse
LAKEHOUSE = os.getenv("LAKEHOUSE_DIR", "/data/lakehouse")
HISTORIQUE_DIR = os.getenv("HISTORIQUE_DIR", "/data/historique")


def chemin(couche: str, table: str) -> str:
    """Chemin d'une table du lakehouse. Ex : chemin("silver", "posts_batch")."""
    return f"{LAKEHOUSE}/{couche}/{table}"


# -------------------------------------------------------------------- Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_POSTS = os.getenv("TOPIC_POSTS", "posts_raw")
TOPIC_CDC_CAMPAGNES = os.getenv("TOPIC_CDC_CAMPAGNES", "src.public.campagnes")

# --------------------------------------------------------------- PostgreSQL
PG_HOTE = os.getenv("PG_HOTE", "postgres")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_BASE = os.getenv("PG_BASE", "entrepot")
PG_UTILISATEUR = os.getenv("PG_UTILISATEUR", "pipeline")
PG_MOT_DE_PASSE = os.getenv("PG_MOT_DE_PASSE", "pipeline_pwd")
PG_JDBC_URL = f"jdbc:postgresql://{PG_HOTE}:{PG_PORT}/{PG_BASE}"

# ------------------------------------------------------------------- MLflow
MLFLOW_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
SEUIL_F1_PROMOTION = float(os.getenv("SEUIL_F1_PROMOTION", "0.70"))

# --------------------------------------------------------------------- RGPD
# Sel utilisé pour pseudonymiser les identifiants d'auteurs (hash SHA-256 salé).
RGPD_SEL = os.getenv("RGPD_SEL", "changez-moi-en-production")

# ------------------------------------------------------------------- Spark
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "2g")
