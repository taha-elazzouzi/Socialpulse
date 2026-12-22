import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "changez-moi-superset")
SQLALCHEMY_DATABASE_URI = os.environ.get(
    "SUPERSET_DB_URI", "postgresql+psycopg2://superset:superset_pwd@postgres:5432/superset")
WTF_CSRF_ENABLED = False          # démo : permet au script de bootstrap d'utiliser l'API REST
FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True}
