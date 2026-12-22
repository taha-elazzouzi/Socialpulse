"""
Générateur de publications synthétiques en français (repli de Bluesky + historique batch).

Deux usages :
  1. Historique (couche BATCH) : fichiers JSON Lines, un par jour, avec des tendances,
     des "pics" de hashtags, des doublons et quelques données volontairement corrompues
     (pour démontrer le contrôle qualité).
  2. Flux (couche VITESSE) : classe GenerateurFlux, utilisée par le producteur Kafka.
     Toutes les 3 minutes un hashtag "explose" pendant 2 minutes -> sujet émergent à détecter.

Lancement :  python -m socialpulse.ingestion.generateur --jours 10 --posts-par-heure 1000
"""
import argparse
import itertools
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

# Chaque sujet a ses hashtags et son vocabulaire (utile pour que LDA retrouve les sujets).
SUJETS = {
    "sport": {
        "hashtags": ["football", "ligue1", "rugby", "tennis", "marathon"],
        "termes": ["match", "équipe", "but", "victoire", "entraînement", "stade", "championnat", "joueur", "arbitre"],
    },
    "technologie": {
        "hashtags": ["ia", "python", "cybersecurite", "opensource", "smartphone"],
        "termes": ["application", "algorithme", "données", "logiciel", "serveur", "code", "innovation", "puce"],
    },
    "politique": {
        "hashtags": ["election", "assemblee", "reforme", "europe"],
        "termes": ["gouvernement", "vote", "loi", "ministre", "débat", "député", "campagne", "citoyens"],
    },
    "culture": {
        "hashtags": ["cinema", "musique", "livre", "festival"],
        "termes": ["film", "concert", "album", "roman", "spectacle", "auteur", "scène", "exposition"],
    },
    "economie": {
        "hashtags": ["bourse", "inflation", "emploi", "startup"],
        "termes": ["marché", "prix", "entreprise", "croissance", "salaire", "investisseurs", "banque", "budget"],
    },
    "sante": {
        "hashtags": ["sante", "vaccin", "nutrition", "sommeil"],
        "termes": ["médecin", "hôpital", "patients", "traitement", "santé", "recherche", "bien-être", "régime"],
    },
    "voyage": {
        "hashtags": ["voyage", "meteo", "vacances", "plage"],
        "termes": ["billet", "avion", "hôtel", "soleil", "pluie", "température", "destination", "valise"],
    },
}
HASHTAG_VERS_SUJET = {h: s for s, d in SUJETS.items() for h in d["hashtags"]}
TOUS_LES_HASHTAGS = list(HASHTAG_VERS_SUJET)

PHRASES = {
    "positif": ["J'adore", "Franchement génial", "Quelle excellente nouvelle", "Je suis ravi", "Bravo, c'est magnifique",
                "Vraiment super", "Très satisfait du résultat", "Un vrai bonheur", "C'est une belle réussite",
                "Merci, c'était parfait"],
    "negatif": ["Quelle déception", "C'est vraiment nul", "Je suis très en colère", "Honteux, c'est inadmissible",
                "Pas du tout satisfait", "Un vrai désastre", "C'est décevant et ennuyeux", "Je déteste ça",
                "Franchement horrible", "Quelle catastrophe"],
    "neutre": ["Information :", "Rappel :", "À noter :", "Aujourd'hui,", "Pour info,", "Ce matin,", "Prévu demain :"],
}
PHRASES_EN = {
    "positif": ["I love it", "Great news", "Amazing work", "Really happy about this"],
    "negatif": ["This is terrible", "So disappointing", "I hate this", "Awful news"],
    "neutre": ["Reminder:", "Update:", "FYI,"],
}
MODELES_SUJET = [
    "autour de {t1} et de {t2}, {t3} fait parler",
    "{t1} / {t2} / {t3}",
    "sur le sujet {t1} : {t2} puis {t3}",
    "{t1}, {t2} et {t3} aujourd'hui",
]
LABELS = ["negatif", "neutre", "positif"]
POIDS_LABELS = [0.30, 0.32, 0.38]
BRUIT_LABEL = 0.08           # 8 % des étiquettes sont fausses (réalisme)
FACTEUR_HORAIRE = [0.3, 0.2, 0.15, 0.15, 0.2, 0.4, 0.7, 1.0, 1.2, 1.2, 1.1, 1.2,
                   1.4, 1.3, 1.1, 1.1, 1.2, 1.3, 1.5, 1.6, 1.5, 1.2, 0.8, 0.5]


def _post(rng: random.Random, horodatage: datetime, poids_cumules: list, source: str, avec_label: bool) -> dict:
    """Fabrique un post. Le hashtag principal est tiré selon les poids (c'est ce qui crée les tendances)."""
    principal = rng.choices(TOUS_LES_HASHTAGS, cum_weights=poids_cumules)[0]
    sujet = SUJETS[HASHTAG_VERS_SUJET[principal]]
    hashtags = [principal] + rng.sample(sujet["hashtags"], k=rng.choice([0, 0, 1, 2]))
    hashtags = list(dict.fromkeys(hashtags))
    if rng.random() < 0.10:                      # un peu de hashtags hors sujet
        hashtags.append(rng.choice(TOUS_LES_HASHTAGS))
    if rng.random() < 0.12:                      # certains posts n'ont aucun hashtag
        hashtags = []

    label = rng.choices(LABELS, weights=POIDS_LABELS)[0]
    langue = "en" if rng.random() < 0.06 else "fr"
    phrase = rng.choice((PHRASES_EN if langue == "en" else PHRASES)[label])
    t1, t2, t3 = rng.sample(sujet["termes"], 3)
    corps = rng.choice(MODELES_SUJET).format(t1=t1, t2=t2, t3=t3)
    texte = f"{phrase} {corps}"
    if rng.random() < 0.15:
        texte += rng.choice([" !", " !!", " ?", "..."])

    # Données personnelles injectées volontairement (à masquer en Silver)
    if rng.random() < 0.05:
        texte += f" cc @{rng.choice(['alice', 'karim', 'sara', 'youssef'])}.bsky.social"
    if rng.random() < 0.06:
        texte += f" https://exemple.fr/{uuid.uuid4().hex[:6]}"
    if rng.random() < 0.01:
        texte += f" contact: prenom.nom{rng.randint(1, 99)}@mail.com"
    if rng.random() < 0.007:
        texte += f" appelez le 06 {rng.randint(10, 99)} {rng.randint(10, 99)} {rng.randint(10, 99)} {rng.randint(10, 99)}"
    if hashtags and rng.random() < 0.6:          # parfois les hashtags sont aussi écrits dans le texte
        texte += " " + " ".join("#" + h for h in hashtags)

    label_observe = label
    if rng.random() < BRUIT_LABEL:
        label_observe = rng.choice([x for x in LABELS if x != label])

    return {
        "post_id": f"{source}-{uuid.UUID(int=rng.getrandbits(128)).hex[:16]}",
        "auteur_id": f"did:plc:{rng.randint(1, 20000):06d}",
        "texte": texte,
        "langue": langue,
        "hashtags": hashtags,
        "cree_le": horodatage.strftime("%Y-%m-%dT%H:%M:%S.") + f"{horodatage.microsecond // 1000:03d}Z",
        "source": source,
        "sentiment_label": label_observe if avec_label else None,
    }


def _corrompre(rng: random.Random, post: dict) -> dict:
    """Ajoute une anomalie : texte vide, date dans le futur ou langue invalide."""
    anomalie = rng.choice(["texte_vide", "date_future", "langue_invalide"])
    if anomalie == "texte_vide":
        post["texte"] = ""
    elif anomalie == "date_future":
        post["cree_le"] = "2099-01-01T00:00:00.000Z"
    else:
        post["langue"] = "???"
    return post


# ------------------------------------------------------------------ Historique batch
def generer_historique(sortie: str, jours: int, posts_par_heure: int, graine: int = 42) -> int:
    """Écrit un fichier posts_AAAA-MM-JJ.jsonl par jour. L'historique se termine à minuit (UTC) aujourd'hui."""
    rng = random.Random(graine)
    os.makedirs(sortie, exist_ok=True)
    fin = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    debut = fin - timedelta(days=jours)

    # Quelques pics historiques : (hashtag, début, fin, facteur)
    pics = []
    for _ in range(max(2, jours // 3)):
        h = rng.choice(TOUS_LES_HASHTAGS)
        d = debut + timedelta(hours=rng.randint(0, jours * 24 - 12))
        pics.append((h, d, d + timedelta(hours=rng.randint(4, 10)), rng.choice([4, 6, 8])))

    total = 0
    for numero_jour in range(jours):
        jour = debut + timedelta(days=numero_jour)
        fichier = os.path.join(sortie, f"posts_{jour:%Y-%m-%d}.jsonl")
        with open(fichier, "w", encoding="utf-8") as f:
            for heure in range(24):
                debut_heure = jour + timedelta(hours=heure)
                poids = [1.0] * len(TOUS_LES_HASHTAGS)
                for h, d, e, facteur in pics:
                    if d <= debut_heure < e:
                        poids[TOUS_LES_HASHTAGS.index(h)] *= facteur
                cumules = list(itertools.accumulate(poids))
                n = int(posts_par_heure * FACTEUR_HORAIRE[heure] * rng.uniform(0.85, 1.15))
                for _ in range(n):
                    instant = debut_heure + timedelta(seconds=rng.uniform(0, 3599.99))
                    post = _post(rng, instant, cumules, "historique", avec_label=True)
                    if rng.random() < 0.01:
                        post = _corrompre(rng, post)
                    ligne = json.dumps(post, ensure_ascii=False)
                    f.write(ligne + "\n")
                    total += 1
                    if rng.random() < 0.015:      # doublon exact (rejeu)
                        f.write(ligne + "\n")
                        total += 1
        print(f"  {fichier}")
    return total


# ------------------------------------------------------------------ Flux temps réel
class GenerateurFlux:
    """Produit un post à la demande. Cycle de 180 s : un hashtag est 'viral' pendant les 120 premières secondes."""

    CYCLE_S = 180
    DUREE_PIC_S = 120
    FACTEUR_PIC = 8

    def __init__(self, graine=None):
        self.rng = random.Random(graine)
        self.dernier_post = None

    def hashtag_viral(self, maintenant: float):
        """Renvoie le hashtag en pic à cet instant (ou None). Déterministe : dépend du numéro de cycle."""
        if maintenant % self.CYCLE_S >= self.DUREE_PIC_S:
            return None
        return random.Random(int(maintenant // self.CYCLE_S)).choice(TOUS_LES_HASHTAGS)

    def prochain_post(self) -> dict:
        maintenant = time.time()
        poids = [1.0] * len(TOUS_LES_HASHTAGS)
        viral = self.hashtag_viral(maintenant)
        if viral:
            poids[TOUS_LES_HASHTAGS.index(viral)] *= self.FACTEUR_PIC
        # 2 % de rejeu d'un message déjà envoyé (doublon) pour tester la déduplication
        if self.dernier_post and self.rng.random() < 0.02:
            return dict(self.dernier_post)
        instant = datetime.fromtimestamp(maintenant, tz=timezone.utc)
        post = _post(self.rng, instant, list(itertools.accumulate(poids)), "synthetique", avec_label=False)
        if self.rng.random() < 0.01:
            post = _corrompre(self.rng, post)
        self.dernier_post = post
        return post


def main():
    analyseur = argparse.ArgumentParser(description="Génère l'historique de posts (couche batch).")
    analyseur.add_argument("--jours", type=int, default=10)
    analyseur.add_argument("--posts-par-heure", type=int, default=1000)
    analyseur.add_argument("--sortie", default=os.getenv("HISTORIQUE_DIR", "data/historique"))
    analyseur.add_argument("--graine", type=int, default=42)
    args = analyseur.parse_args()
    print(f"Génération de {args.jours} jours dans {args.sortie} ...")
    total = generer_historique(args.sortie, args.jours, args.posts_par_heure, args.graine)
    print(f"Terminé : {total} lignes écrites.")


if __name__ == "__main__":
    main()
