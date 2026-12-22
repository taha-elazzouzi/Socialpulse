-- CUBE ANALYTIQUE (Spark SQL)
-- GROUP BY CUBE calcule TOUTES les combinaisons d'agrégation des 4 dimensions (2^4 = 16 niveaux) :
--   (jour, langue, sentiment, source), (jour, langue, sentiment), ..., et le total général.
-- Quand une dimension est agrégée, sa valeur est remplacée par 'TOUS'.
-- niveau_agregation = GROUPING_ID : 0 = niveau le plus détaillé, 15 = total général.
SELECT
    COALESCE(CAST(jour AS STRING), 'TOUS')     AS jour,
    COALESCE(langue, 'TOUS')                   AS langue,
    COALESCE(sentiment, 'TOUS')                AS sentiment,
    COALESCE(source, 'TOUS')                   AS source,
    GROUPING_ID(jour, langue, sentiment, source) AS niveau_agregation,
    COUNT(*)                                   AS nb_posts,
    COUNT(DISTINCT auteur_hash)                AS nb_auteurs,
    ROUND(AVG(score_sentiment), 4)             AS score_sentiment_moyen,
    ROUND(AVG(nb_mots), 2)                     AS nb_mots_moyen
FROM faits_unifies
GROUP BY CUBE (jour, langue, sentiment, source)
