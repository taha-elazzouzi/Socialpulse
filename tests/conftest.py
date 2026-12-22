import os
import sys

# Les tests s'exécutent sans Delta (pas besoin des jars) et avec des chemins temporaires
os.environ.setdefault("SPARK_SANS_DELTA", "1")
os.environ.setdefault("SPARK_DRIVER_MEMORY", "1g")
RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(RACINE, "src"))
sys.path.insert(0, os.path.join(RACINE, "tests"))
os.environ["PYTHONPATH"] = os.path.join(RACINE, "src")          # pour les workers Python de Spark

import pytest

from socialpulse.commun.spark_session import creer_session


@pytest.fixture(scope="session")
def spark():
    session = creer_session("tests")
    session.conf.set("spark.sql.shuffle.partitions", "2")
    yield session
    session.stop()
