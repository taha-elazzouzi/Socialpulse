import json

from socialpulse.ingestion.generateur import GenerateurFlux, generer_historique


def test_historique_cree_des_fichiers_json_valides(tmp_path):
    total = generer_historique(str(tmp_path), jours=2, posts_par_heure=20, graine=1)
    fichiers = sorted(tmp_path.glob("posts_*.jsonl"))
    assert len(fichiers) == 2 and total > 0
    ligne = json.loads(fichiers[0].read_text(encoding="utf-8").splitlines()[0])
    assert {"post_id", "auteur_id", "texte", "langue", "hashtags", "cree_le", "source", "sentiment_label"} <= set(ligne)


def test_flux_synthetique_sans_label():
    post = GenerateurFlux(graine=1).prochain_post()
    assert post["source"] == "synthetique" and post["sentiment_label"] is None
