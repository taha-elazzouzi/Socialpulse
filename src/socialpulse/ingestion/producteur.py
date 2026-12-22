"""
Producteur Kafka : envoie les publications dans le topic `posts_raw`.

Modes (variable SOURCE) :
  bluesky      -> flux public réel Bluesky (Jetstream, sans authentification)
  synthetique  -> générateur interne (aucun accès réseau nécessaire)
  mixte        -> les deux en parallèle
  auto         -> (défaut) Bluesky ; si la connexion échoue ou reste muette, REPLI automatique
                  sur le générateur synthétique, puis nouvelle tentative Bluesky.

Format du message JSON (identique pour toutes les sources) :
  post_id, auteur_id, texte, langue, hashtags[], cree_le (ISO 8601 UTC), source, sentiment_label
"""
import json
import logging
import os
import threading
import time

import websocket                     # paquet "websocket-client"
from confluent_kafka import Producer

from socialpulse.ingestion.generateur import GenerateurFlux

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producteur")

SOURCE = os.getenv("SOURCE", "auto")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC_POSTS", "posts_raw")
LANGUES = [x.strip() for x in os.getenv("LANGUES", "fr").split(",") if x.strip()]
TAUX_SYNTHETIQUE = float(os.getenv("TAUX_SYNTHETIQUE", "3"))        # posts / seconde
DUREE_REPLI_S = int(os.getenv("DUREE_REPLI_S", "120"))             # durée du repli avant de réessayer Bluesky
SILENCE_MAX_S = int(os.getenv("SILENCE_MAX_S", "30"))               # pas de message pendant 30 s = panne
URL_JETSTREAM = os.getenv(
    "URL_JETSTREAM",
    "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post",
)

producteur = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 50, "client.id": "socialpulse-producteur"})
compteur = {"envoyes": 0}


def envoyer(post: dict) -> None:
    producteur.produce(TOPIC, key=post["post_id"], value=json.dumps(post, ensure_ascii=False))
    producteur.poll(0)
    compteur["envoyes"] += 1
    if compteur["envoyes"] % 500 == 0:
        log.info("%d messages envoyés dans Kafka", compteur["envoyes"])


# ------------------------------------------------------------------------- Bluesky
def convertir_bluesky(evenement: dict):
    """Transforme un événement Jetstream en notre format commun. Renvoie None si on l'ignore."""
    if evenement.get("kind") != "commit":
        return None
    commit = evenement.get("commit", {})
    if commit.get("operation") != "create" or commit.get("collection") != "app.bsky.feed.post":
        return None
    record = commit.get("record", {})
    texte = (record.get("text") or "").strip()
    langues = record.get("langs") or []
    if not texte or (LANGUES and not any(l[:2] in LANGUES for l in langues)):
        return None

    hashtags = []
    for facette in record.get("facets", []) or []:
        for element in facette.get("features", []):
            if element.get("$type") == "app.bsky.richtext.facet#tag":
                hashtags.append(element.get("tag", ""))
    hashtags += record.get("tags", []) or []

    return {
        "post_id": f"bluesky-{evenement['did']}-{commit['rkey']}",
        "auteur_id": evenement["did"],
        "texte": texte,
        "langue": langues[0][:2] if langues else None,
        "hashtags": hashtags,
        "cree_le": record.get("createdAt"),
        "source": "bluesky",
        "sentiment_label": None,
    }


def lire_bluesky() -> None:
    """Boucle de lecture. Sort en levant une exception si le flux est coupé ou muet."""
    log.info("Connexion à Bluesky Jetstream ...")
    ws = websocket.create_connection(URL_JETSTREAM, timeout=SILENCE_MAX_S)
    log.info("Connecté. Langues filtrées : %s", LANGUES)
    try:
        while True:
            message = ws.recv()          # lève WebSocketTimeoutException après SILENCE_MAX_S sans message
            post = convertir_bluesky(json.loads(message))
            if post:
                envoyer(post)
    finally:
        ws.close()


# ------------------------------------------------------------------------ Synthétique
def lire_synthetique(duree_s=None, arret=None) -> None:
    generateur = GenerateurFlux()
    debut = time.time()
    while True:
        if duree_s is not None and time.time() - debut > duree_s:
            return
        if arret is not None and arret.is_set():
            return
        envoyer(generateur.prochain_post())
        time.sleep(1.0 / TAUX_SYNTHETIQUE)


# --------------------------------------------------------------------------- Main
def main() -> None:
    log.info("Démarrage du producteur, mode = %s, Kafka = %s, topic = %s", SOURCE, KAFKA_BOOTSTRAP, TOPIC)
    if SOURCE == "synthetique":
        lire_synthetique()
    elif SOURCE == "bluesky":
        while True:
            try:
                lire_bluesky()
            except Exception as erreur:
                log.warning("Bluesky indisponible (%s), nouvelle tentative dans 10 s", erreur)
                time.sleep(10)
    elif SOURCE == "mixte":
        threading.Thread(target=lire_synthetique, daemon=True).start()
        while True:
            try:
                lire_bluesky()
            except Exception as erreur:
                log.warning("Bluesky indisponible (%s)", erreur)
                time.sleep(10)
    else:   # auto : Bluesky avec repli synthétique
        while True:
            try:
                lire_bluesky()
            except Exception as erreur:
                log.warning("Bluesky indisponible (%s) -> REPLI synthétique pendant %d s", erreur, DUREE_REPLI_S)
                lire_synthetique(duree_s=DUREE_REPLI_S)


if __name__ == "__main__":
    main()
