-- Base "entrepot" : couche de service (serving) et gouvernance
CREATE SCHEMA IF NOT EXISTS serving AUTHORIZATION pipeline;
CREATE SCHEMA IF NOT EXISTS gouvernance AUTHORIZATION pipeline;

SET ROLE pipeline;   -- les tables appartiennent à l'utilisateur du pipeline

-- Tables alimentées en continu par la couche vitesse (Grafana)
CREATE TABLE IF NOT EXISTS serving.tendances_temps_reel (
    hashtag text, langue text, heure timestamp,
    nb_posts bigint, nb_positifs bigint, nb_negatifs bigint, nb_neutres bigint,
    score_sentiment_moyen double precision, nb_auteurs bigint,
    maj_le timestamp DEFAULT now(),
    PRIMARY KEY (hashtag, langue, heure)
);
CREATE TABLE IF NOT EXISTS serving.activite_minute (
    minute timestamp, langue text, nb_posts bigint, somme_score double precision,
    PRIMARY KEY (minute, langue)
);
CREATE TABLE IF NOT EXISTS serving.metriques_streaming (
    horodatage timestamp DEFAULT now(), lot_id bigint, nb_recus bigint, nb_valides bigint,
    nb_rejetes bigint, latence_s double precision, duree_traitement_s double precision
);
CREATE INDEX IF NOT EXISTS idx_metriques_h ON serving.metriques_streaming (horodatage);

-- Gouvernance
CREATE TABLE IF NOT EXISTS gouvernance.catalogue_tables (
    couche text, nom text, description text, source text, proprietaire text, classification text,
    contient_pii boolean, retention text, nb_lignes bigint, nb_colonnes int, derniere_maj text);
CREATE TABLE IF NOT EXISTS gouvernance.catalogue_colonnes (
    couche text, table_nom text, colonne text, type text, sensible boolean, traitement text);
CREATE TABLE IF NOT EXISTS gouvernance.lignage (amont text, aval text);
CREATE TABLE IF NOT EXISTS gouvernance.registre_traitements (
    finalite text, base_legale text, duree_conservation text, destinataires text);
CREATE TABLE IF NOT EXISTS gouvernance.journal_effacements (
    horodatage timestamp DEFAULT now(), auteur_hash text, nb_lignes_supprimees bigint, vacuum_immediat boolean);

RESET ROLE;

-- SÉCURITÉ : rôles à moindre privilège
--   role_lecteur_bi : lecture du schéma serving uniquement (Superset, Grafana)
--   role_dpo        : lecture de la gouvernance (délégué à la protection des données)
CREATE ROLE role_lecteur_bi NOLOGIN;
CREATE ROLE role_dpo NOLOGIN;
GRANT USAGE ON SCHEMA serving TO role_lecteur_bi;
GRANT USAGE ON SCHEMA gouvernance TO role_dpo, role_lecteur_bi;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO role_lecteur_bi;
GRANT SELECT ON gouvernance.catalogue_tables, gouvernance.catalogue_colonnes, gouvernance.lignage,
      gouvernance.registre_traitements TO role_lecteur_bi;
GRANT SELECT ON ALL TABLES IN SCHEMA gouvernance TO role_dpo;
-- Les tables créées plus tard par Spark (export) héritent automatiquement du droit de lecture
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline IN SCHEMA serving GRANT SELECT ON TABLES TO role_lecteur_bi;
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline IN SCHEMA gouvernance GRANT SELECT ON TABLES TO role_dpo;

CREATE ROLE bi_lecteur LOGIN PASSWORD 'bi_lecteur_pwd' IN ROLE role_lecteur_bi;
CREATE ROLE dpo_user LOGIN PASSWORD 'dpo_pwd' IN ROLE role_dpo;
