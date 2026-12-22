-- Base "source_marketing" : application métier simulée. Debezium capte ses changements (CDC).
CREATE TABLE IF NOT EXISTS campagnes (
    id      SERIAL PRIMARY KEY,
    nom     TEXT NOT NULL,
    hashtag TEXT NOT NULL,
    langue  TEXT DEFAULT 'tous',
    actif   BOOLEAN DEFAULT TRUE,
    maj_le  TIMESTAMP DEFAULT now()
);
ALTER TABLE campagnes REPLICA IDENTITY FULL;      -- l'événement CDC contient aussi l'ancienne valeur ("before")

INSERT INTO campagnes (nom, hashtag, langue) VALUES
    ('Lancement application mobile', 'smartphone', 'fr'),
    ('Saison de ligue 1', 'ligue1', 'fr'),
    ('Semaine de la cybersécurité', 'cybersecurite', 'tous'),
    ('Festival d''été', 'festival', 'fr');

GRANT SELECT ON campagnes TO debezium;
CREATE PUBLICATION dbz_publication FOR TABLE campagnes;
