"""Accès PostgreSQL en Python pur (psycopg2) pour les petites écritures :
upserts du streaming, métriques de monitoring, catalogue de gouvernance."""
from contextlib import contextmanager

import psycopg2
from psycopg2.extras import execute_values

from socialpulse import config


@contextmanager
def connexion():
    conn = psycopg2.connect(
        host=config.PG_HOTE, port=config.PG_PORT, dbname=config.PG_BASE,
        user=config.PG_UTILISATEUR, password=config.PG_MOT_DE_PASSE,
    )
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def executer(sql: str, params=None) -> None:
    with connexion() as conn, conn.cursor() as cur:
        cur.execute(sql, params)


def executer_lignes(sql: str, lignes: list) -> None:
    """Exécute un INSERT ... VALUES %s pour plusieurs lignes d'un coup."""
    if not lignes:
        return
    with connexion() as conn, conn.cursor() as cur:
        execute_values(cur, sql, lignes)
