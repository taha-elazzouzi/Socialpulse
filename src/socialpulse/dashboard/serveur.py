"""
TABLEAU DE BORD WEB de SocialPulse (alternative à Superset, "ou équivalent" du cahier des charges).

Un mini serveur HTTP (bibliothèque standard Python) qui :
  - sert la page index.html (graphiques Chart.js) ;
  - expose des API JSON qui interrogent les tables Gold exportées dans PostgreSQL (schémas serving et gouvernance).
Il se connecte avec le rôle PostgreSQL en LECTURE SEULE `bi_lecteur` : le tableau de bord ne peut rien modifier.
"""
import json
import os
import traceback
from datetime import date, datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import psycopg2
from psycopg2.extras import RealDictCursor

PORT = int(os.getenv("PORT", "8000"))
DOSSIER = os.path.dirname(os.path.abspath(__file__))


def interroger(sql: str, params=None) -> list:
    """Exécute une requête SELECT et renvoie une liste de dictionnaires."""
    conn = psycopg2.connect(
        host=os.getenv("PG_HOTE", "postgres"), port=os.getenv("PG_PORT", "5432"), dbname=os.getenv("PG_BASE", "entrepot"),
        user=os.getenv("PG_UTILISATEUR", "bi_lecteur"), password=os.getenv("PG_MOT_DE_PASSE", "bi_lecteur_pwd"),
        connect_timeout=5,
    )
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(ligne) for ligne in cur.fetchall()]
    finally:
        conn.close()


# Niveaux du cube (GROUPING_ID de jour, langue, sentiment, source) :
#   15 = total général | 7 = par jour | 13 = par sentiment | 5 = jour x sentiment
REQUETES = {
    "kpis": """
        SELECT
          (SELECT nb_posts FROM serving.cube_activite WHERE niveau_agregation = 15) AS total_posts,
          (SELECT nb_auteurs FROM serving.cube_activite WHERE niveau_agregation = 15) AS nb_auteurs,
          (SELECT score_sentiment_moyen FROM serving.cube_activite WHERE niveau_agregation = 15) AS sentiment_moyen,
          (SELECT count(*) FROM serving.emergence WHERE statut = 'emergent' AND nb_recent >= 20) AS nb_emergents,
          (SELECT round(100.0 * nb_rejets / NULLIF(nb_total, 0), 2) FROM serving.qualite_donnees
             WHERE regle = 'TOTAL' ORDER BY horodatage DESC LIMIT 1) AS taux_rejet""",
    "volume_jour": """SELECT jour, nb_posts FROM serving.cube_activite
                      WHERE niveau_agregation = 7 AND jour <> 'TOUS' ORDER BY jour""",
    "sentiment": """SELECT sentiment, nb_posts FROM serving.cube_activite WHERE niveau_agregation = 13""",
    "sentiment_jour": """SELECT jour, sentiment, nb_posts FROM serving.cube_activite
                         WHERE niveau_agregation = 5 AND jour <> 'TOUS' ORDER BY jour""",
    "top_hashtags": """SELECT hashtag, sum(nb_posts) AS nb_posts FROM serving.tendances_unifiees
                       GROUP BY hashtag ORDER BY 2 DESC LIMIT 10""",
    "emergents": """SELECT hashtag, nb_recent, nb_reference, taux_croissance, score_emergence, score_sentiment_moyen
                    FROM serving.emergence WHERE statut = 'emergent' AND nb_recent >= 20
                    ORDER BY score_emergence DESC LIMIT 15""",
    "sujets": """SELECT libelle, string_agg(terme, ', ' ORDER BY rang) AS termes FROM serving.sujets_lda
                 GROUP BY sujet_id, libelle ORDER BY sujet_id""",
    "sujets_volume": """SELECT libelle, sum(nb_posts) AS nb_posts FROM serving.sujets_par_jour
                        GROUP BY libelle ORDER BY 2 DESC""",
    "debit": """SELECT to_char(minute, 'HH24:MI') AS minute, sum(nb_posts) AS nb_posts FROM serving.activite_minute
                WHERE minute > now() - interval '60 minutes' GROUP BY minute ORDER BY minute""",
    "hashtags_heure": """SELECT hashtag, sum(nb_posts) AS nb_posts FROM serving.tendances_temps_reel
                         WHERE heure >= date_trunc('hour', now()) GROUP BY hashtag ORDER BY 2 DESC LIMIT 8""",
    "qualite": """SELECT regle, sum(nb_rejets) AS nb_rejets FROM serving.qualite_donnees
                  WHERE regle <> 'TOTAL' GROUP BY regle ORDER BY 2 DESC""",
    "reconciliation": """SELECT horodatage, coupure_batch, nb_heures_communes, ecart_relatif_moyen
                         FROM serving.reconciliation_controle ORDER BY horodatage DESC LIMIT 1""",
    "campagnes": """SELECT campagne, hashtag, sum(nb_posts) AS nb_posts, round(avg(score_sentiment_moyen)::numeric, 3) AS sentiment
                    FROM serving.mentions_campagnes GROUP BY campagne, hashtag ORDER BY 3 DESC""",
    "catalogue": """SELECT couche, nom, classification, contient_pii, nb_lignes, retention
                    FROM gouvernance.catalogue_tables
                    ORDER BY CASE couche WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 ELSE 3 END, nom""",
}


def _json(objet):
    def convertir(x):
        if isinstance(x, Decimal):
            return float(x)
        if isinstance(x, (datetime, date)):
            return x.isoformat(sep=" ")
        return str(x)
    return json.dumps(objet, default=convertir, ensure_ascii=False).encode("utf-8")


class Gestionnaire(BaseHTTPRequestHandler):
    def _repondre(self, code, contenu: bytes, type_mime: str):
        self.send_response(code)
        self.send_header("Content-Type", type_mime)
        self.send_header("Content-Length", str(len(contenu)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(contenu)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path in ("/", "/index.html"):
            with open(os.path.join(DOSSIER, "index.html"), "rb") as f:
                return self._repondre(200, f.read(), "text/html; charset=utf-8")
        if url.path == "/sante":
            return self._repondre(200, b"ok", "text/plain")
        if url.path.startswith("/api/"):
            nom = url.path[len("/api/"):]
            if nom not in REQUETES:
                return self._repondre(404, _json({"erreur": "API inconnue"}), "application/json")
            sql = REQUETES[nom]
            try:
                lignes = interroger(sql)
            except Exception:           # table absente (pas encore exportée), base indisponible...
                traceback.print_exc()
                lignes = []
            return self._repondre(200, _json(lignes), "application/json; charset=utf-8")
        self._repondre(404, b"introuvable", "text/plain")

    def log_message(self, format, *args):   # on évite de noyer les logs de requêtes
        pass


def main():
    print(f"Tableau de bord SocialPulse sur http://0.0.0.0:{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Gestionnaire).serve_forever()


if __name__ == "__main__":
    main()
