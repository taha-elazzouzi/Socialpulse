# SocialPulse — Plateforme Big Data d'analyse des réseaux sociaux

Projet *Processus Décisionnel BigData* (EMSI). Plateforme décisionnelle de bout en bout, de l'ingestion
des publications à leur restitution : **tendances et hashtags, analyse de sentiment, détection des sujets émergents**.

- **Architecture : Lambda** (couche batch + couche vitesse + couche de service), données organisées en **médaillon Bronze / Silver / Gold** sur **Delta Lake**
- **Source temps réel : Bluesky** (flux public Jetstream) avec **repli automatique sur un générateur synthétique**
- **Langue : français** (quelques posts anglais pour tester la gestion des langues)

## 1. Architecture

```mermaid
flowchart LR
  subgraph Sources
    BS[Bluesky Jetstream] --> PR[Producteur Python]
    GEN[Générateur synthétique<br/>repli] --> PR
    PG[(PostgreSQL<br/>campagnes)] -- CDC --> DBZ[Debezium / Kafka Connect]
    FH[Fichiers historiques<br/>JSON Lines]
  end
  PR --> K[(Kafka<br/>posts_raw)]
  DBZ --> K2[(Kafka<br/>src.public.campagnes)]

  subgraph Vitesse["COUCHE VITESSE (Spark Structured Streaming)"]
    K --> B1[Bronze stream]
    B1 --> S1[Silver speed<br/>+ Great Expectations]
    S1 --> G1[Gold speed<br/>faits, tendances, volumes]
  end
  subgraph Batch["COUCHE BATCH (Spark, orchestrée par Airflow)"]
    FH --> B2[Bronze batch]
    K2 --> B3[Bronze CDC]
    B2 --> S2[Silver batch<br/>+ Great Expectations]
    B3 --> S3[Silver campagnes]
    S2 --> F[Features ML]
    F --> ML[MLlib + MLflow<br/>sentiment, LDA]
    S2 --> G2[Gold batch<br/>faits, tendances, volumes]
    ML --> G2
  end
  subgraph Service["COUCHE DE SERVICE (Gold)"]
    G1 --> R[Réconciliation<br/>batch + vitesse]
    G2 --> R
    S3 --> R
    R --> C[Cube Spark SQL<br/>Émergence<br/>Campagnes]
  end
  C --> PGS[(PostgreSQL serving)]
  G1 --> PGS
  PGS --> SS[Superset<br/>dashboard métier]
  PGS --> GF[Grafana<br/>monitoring temps réel]
  AF[Airflow] -. orchestre .-> Batch
  AF -. orchestre .-> Service
```

### Pourquoi Lambda ? (justification et limites)

| Besoin du cas métier | Réponse Lambda |
|---|---|
| **Gros historique** pour entraîner le modèle de sentiment (posts annotés) et calculer les tendances longues | Couche **batch** : recalcule tout depuis Bronze (immuable) |
| **Faible latence** : voir les hashtags qui montent *maintenant* | Couche **vitesse** : micro-lots de 15 s |
| Résultat unique pour l'utilisateur | Couche de **service** : fusion dans Gold (`tendances_unifiees`) |

**Réconciliation dans Gold** (`gold/gold_service.py`, étape `reconciliation`) : le batch fait foi jusqu'à sa dernière heure traitée
(la « coupure »), la vitesse comble les heures suivantes. Sur les heures vues par les deux chemins, un contrôle compare les
volumes et écrit l'écart dans `gold/reconciliation_controle`.

**Risque traité : dupliquer la logique métier dans deux codes.** Le nettoyage, la pseudonymisation, le masquage, le
contrôle qualité, l'application du sentiment et les agrégations sont dans des fonctions **partagées**
(`commun/nettoyage.py`, `commun/sentiment.py`, `silver/qualite.py`) appelées à la fois par le batch et le streaming.

**Limites assumées** : deux chemins à maintenir et à surveiller ; cohérence de la réconciliation (données tardives) ;
consommation de ressources (batch + streaming sur une seule machine) ; l'agrégation de la vitesse est recalculée par heure
touchée (simple et idempotente, mais moins efficace qu'un vrai état de streaming).
*Alternative étudiée : Kappa* (tout est flux, rejeu depuis Kafka). Écartée car l'entraînement sur gros historique annoté est
naturellement batch et le rejeu demanderait une rétention Kafka longue.

## 2. Couverture du cahier des charges

| Exigence | Réalisation | Où |
|---|---|---|
| **Ingestion** flux + CDC | Producteur Kafka (Bluesky/synthétique) ; **Debezium** (CDC PostgreSQL → Kafka) | `ingestion/producteur.py`, `connectors/`, `sql/20_source_marketing.sql` |
| **Lakehouse** Delta, médaillon | Bronze (brut + horodatage + source) → Silver (typé, dédupliqué, pseudonymisé) → Gold (agrégats métier) | `bronze/`, `silver/`, `gold/` |
| **Qualité** Great Expectations | 10 règles à l'entrée de Silver, quarantaine des rejets avec la raison, métriques de qualité | `silver/qualite.py` |
| **Analytics** cube | `GROUP BY CUBE(jour, langue, sentiment, source)` en Spark SQL | `gold/requetes/cube_activite.sql` |
| **ML** MLlib + feature engineering | Sentiment : TF-IDF mots+bigrammes + 7 variables numériques, régression logistique vs Naive Bayes ; sujets : LDA ; score d'émergence | `ml/`, `commun/sentiment.py` |
| **MLOps** Airflow + MLflow | DAG complet, suivi des runs, registre de modèles, *quality gate* (F1 ≥ 0,70) et promotion du champion | `airflow/dags/`, `ml/evaluer_promouvoir.py` |
| **Restitution** | Dashboard métier **Superset** ; monitoring temps réel **Grafana** (débit, latence, rejets, top hashtags) | `superset/`, `monitoring/` |
| **Gouvernance** | Catalogue de métadonnées + lignage + registre RGPD, rôles PostgreSQL, pseudonymisation, masquage PII, effacement, rétention | `gouvernance/`, `sql/10_serving.sql` |

## 3. Prérequis (PC Windows 16 Go)

1. **Docker Desktop** avec WSL2.
2. **Limiter la RAM de WSL2** : copier `wslconfig.exemple` vers `C:\Users\<vous>\.wslconfig`, puis `wsl --shutdown`.
3. Au moins **40 Go d'espace disque libre** (images Docker + données).
4. Copier `.env.example` vers `.env`.

Les services sont regroupés en **profils** pour économiser la RAM :

| Profil | Services | RAM approx. |
|---|---|---|
| `core` | PostgreSQL, Kafka (KRaft), Debezium, producteur, couche vitesse | ~5 Go |
| `orchestration` | MLflow, Airflow (+ jobs Spark) | ~4 Go |
| `viz` | Superset, Grafana | ~2 Go |

Ne lancez pas tout en même temps pendant l'entraînement : démarrez `viz` seulement une fois le batch terminé.

## 4. Démarrage pas à pas (PowerShell)

```powershell
copy .env.example .env

# 1) Construire les images (première fois : 10 à 15 min)
docker compose --profile core --profile orchestration --profile viz build

# 2) Socle : Kafka, PostgreSQL, Debezium, producteur et couche vitesse
docker compose --profile core up -d
docker compose logs -f producteur speed-layer          # Ctrl+C pour quitter les logs

# 3) Historique pour la couche batch (10 jours, ~240 000 posts)
docker compose --profile outils run --rm jobs python -m socialpulse.ingestion.generateur --jours 10 --posts-par-heure 1000 --sortie /data/historique

# 4) Orchestration : MLflow + Airflow
docker compose --profile core --profile orchestration up -d
```

- **Airflow** : <http://localhost:8080> (admin / admin). Activer les DAGs `socialpulse_batch_ml` puis `socialpulse_rafraichissement`, et lancer `socialpulse_batch_ml` (▶). Durée : 10 à 20 min.
- **MLflow** : <http://localhost:5000> (runs, métriques, matrice de confusion, registre `socialpulse_sentiment`, alias `champion`).

```powershell
# 5) Restitution (une fois le DAG terminé)
docker compose --profile core --profile orchestration --profile viz up -d
docker compose --profile outils run --rm jobs python /app/superset/bootstrap_superset.py
```

- **Superset** : <http://localhost:8088> (admin / admin) — créer les graphiques (§6).
- **Grafana** : <http://localhost:3000> — dossier *SocialPulse* → *Monitoring temps réel* (rafraîchi toutes les 5 s).

### Source des données temps réel

Variable `SOURCE` dans `.env` : `auto` (défaut : Bluesky, **repli synthétique** si le flux est indisponible, puis nouvelle tentative),
`bluesky`, `synthetique` ou `mixte`. Pour une démo contrôlée, `synthetique` : toutes les 3 minutes un hashtag « explose »
pendant 2 minutes, ce qui permet de montrer la détection d'un sujet émergent. Après modification : `docker compose up -d producteur`.

### Démontrer le CDC (Debezium)

```powershell
docker compose exec postgres psql -U admin -d source_marketing -c "INSERT INTO campagnes (nom, hashtag) VALUES ('Nouvelle campagne', 'ia');"
docker compose exec postgres psql -U admin -d source_marketing -c "UPDATE campagnes SET actif = false WHERE id = 2;"
```
Puis relancer dans Airflow les tâches `bronze_cdc_debezium`, `silver_campagnes`, puis `mentions_campagnes` et `export_vers_postgres`
(ou attendre le DAG de rafraîchissement). Les événements Kafka sont visibles : `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic src.public.campagnes --from-beginning`.

## 5. Les tables du lakehouse

| Couche | Table | Contenu |
|---|---|---|
| Bronze | `posts_batch`, `posts_stream`, `cdc_campagnes` | Messages bruts + `origine`, `detail_source`, `kafka_ts`, `ingestion_ts` |
| Silver | `posts_batch`, `posts_speed` | Posts typés, dédupliqués, texte masqué, auteur pseudonymisé |
| Silver | `quarantaine` | Lignes rejetées + `raison_rejet` (règle GE violée) |
| Silver | `campagnes` | État courant des campagnes (reconstruit depuis les événements Debezium) |
| Gold | `features_sentiment` | Variables ML (feature engineering) |
| Gold | `faits_posts`, `faits_posts_speed`, `dim_temps` | Table de faits scorée (sentiment) + dimension calendrier |
| Gold | `tendances_*`, `volumes_*` | Hashtags par heure/langue : `_batch`, `_speed`, `_unifiees` (réconciliation) |
| Gold | `cube_activite` | Cube Spark SQL (16 niveaux d'agrégation) |
| Gold | `emergence` | Score d'émergence par hashtag |
| Gold | `sujets_lda`, `sujets_par_jour` | Sujets découverts et leur volume |
| Gold | `mentions_campagnes`, `qualite_donnees`, `reconciliation_controle` | Campagnes, qualité, cohérence batch/vitesse |

### Comment fonctionne la détection des sujets émergents ?

`part de voix = posts du hashtag / posts totaux` sur la même période ;
`ratio = part (3 dernières heures) / part (7 jours précédents)`.
Un hashtag est **émergent** si ratio ≥ 2 et au moins 5 posts récents. Comparer des *parts* (et non des volumes) rend
le score indépendant du débit de la source (historique lent vs flux rapide).

### Le sentiment

Pipeline MLlib : `RegexTokenizer → StopWordsRemover (en gardant les négations) → NGram(2) → HashingTF + IDF (mots et bigrammes) → VectorAssembler (+ 7 variables numériques) → classifieur`.
Les variables numériques : nombre de mots, longueur, nombre de hashtags, de `!`, de `?`, ratio de majuscules, nombre de négations.
Les deux algorithmes sont évalués sur le même jeu de test (F1, accuracy, précision, rappel, matrice de confusion). Le meilleur devient
le **champion** si F1 ≥ 0,70 ; il est copié dans `lakehouse/modeles/sentiment_champion` et lu par le batch **et** par le streaming
(rechargé toutes les 5 min). Tant qu'aucun modèle n'existe, un lexique de repli est utilisé.

## 6. Dashboard Superset (graphiques à créer)

Après le bootstrap, les *datasets* existent. Dans *Charts → + Chart*, créer (colonne `niveau_agregation` du cube : 15 = total, 7 = par jour,
13 = par sentiment, 11 = par langue, 5 = jour × sentiment, 14 = par source) :

| # | Graphique | Dataset | Réglages |
|---|---|---|---|
| 1 | Big Number « Posts analysés » | `cube_activite` | filtre `niveau_agregation = 15`, métrique `SUM(nb_posts)` |
| 2 | Big Number « Sentiment moyen » | `cube_activite` | filtre `niveau_agregation = 15`, métrique `AVG(score_sentiment_moyen)` |
| 3 | Courbe « Volume par jour » | `cube_activite` | filtre `niveau_agregation = 7`, X = `jour`, métrique `SUM(nb_posts)` |
| 4 | Camembert « Répartition du sentiment » | `cube_activite` | filtre `niveau_agregation = 13`, dimension `sentiment`, `SUM(nb_posts)` |
| 5 | Barres empilées « Sentiment par jour » | `cube_activite` | filtre `niveau_agregation = 5`, X = `jour`, série = `sentiment` |
| 6 | Barres « Top 10 hashtags » | `tendances_unifiees` | dimension `hashtag`, `SUM(nb_posts)`, limite 10 |
| 7 | Tableau « Sujets émergents » | `emergence` | filtre `statut = 'emergent'`, tri `score_emergence` décroissant |
| 8 | Barres « Sujets LDA par jour » | `sujets_par_jour` | X = `jour`, série = `libelle`, `SUM(nb_posts)` |
| 9 | Tableau « Mots-clés des sujets » | `sujets_lda` | colonnes `libelle`, `terme`, `poids` |
| 10 | Barres « Rejets qualité par règle » | `qualite_donnees` | filtre `regle != 'TOTAL'`, `SUM(nb_rejets)` par `regle` |
| 11 | Courbe « Mentions des campagnes » | `mentions_campagnes` | X = `jour`, série = `campagne`, `SUM(nb_posts)` |
| 12 | Tableau « Catalogue de données » | `catalogue_tables` | colonnes `couche`, `nom`, `classification`, `contient_pii`, `nb_lignes` |

Créer ensuite un **dashboard** « SocialPulse — Pilotage » et y glisser les graphiques. Superset se connecte avec le rôle PostgreSQL
`bi_lecteur` (lecture seule sur `serving` et le catalogue).

## 7. Gouvernance, sécurité et RGPD

| Mesure | Mise en œuvre |
|---|---|
| **Minimisation** | Seuls les champs utiles sont gardés ; le texte brut et l'identifiant d'auteur n'existent qu'en Bronze |
| **Pseudonymisation** | `auteur_hash = SHA-256(sel + auteur_id)` dès Silver (`commun/nettoyage.py`) ; sel dans `RGPD_SEL` |
| **Masquage des PII** | E-mails, téléphones, URL et @mentions remplacés par `[email]`, `[tel]`, `[url]`, `@utilisateur` |
| **Droit à l'effacement** | `docker compose --profile outils run --rm jobs python -m socialpulse.gouvernance.rgpd effacer --auteur did:plc:000123 --immediat` : `DELETE` Delta dans toutes les couches + `VACUUM` ; journal d'audit avec le hash seulement |
| **Durée de conservation** | `... rgpd retention --jours 30` (Bronze) ; PostgreSQL temps réel purgé à 48 h ; durées documentées dans le catalogue |
| **Catalogue de métadonnées** | `gouvernance/catalogue_metadonnees.yml` + introspection Delta → tables `gouvernance.*` (description, propriétaire, classification, PII, nb de lignes, dernière mise à jour) |
| **Lignage** | Table `gouvernance.lignage` (amont → aval) calculée depuis le catalogue |
| **Registre des traitements** | Table `gouvernance.registre_traitements` (finalité, base légale, conservation, destinataires) |
| **Sécurité des accès** | Rôles PostgreSQL à moindre privilège : `pipeline` (écriture), `bi_lecteur` (lecture serving), `dpo_user` (gouvernance) ; Grafana et Superset utilisent `bi_lecteur` |
| **Qualité** | Great Expectations à l'entrée de Silver, quarantaine tracée |

Pour tester l'effacement : récupérer un `auteur_id` dans un fichier de `data/historique/`, lancer la commande, puis vérifier dans la table `gouvernance.journal_effacements`.

## 8. Structure du dépôt

```
docker-compose.yml        services par profils (core / orchestration / viz / outils)
docker/                   Dockerfiles (Spark+Delta, Airflow, MLflow, Superset, producteur) et init PostgreSQL
connectors/               configuration du connecteur Debezium
sql/                      schémas PostgreSQL (serving, gouvernance, rôles, base source CDC)
airflow/dags/             socialpulse_batch_ml (chaîne complète) et socialpulse_rafraichissement (service, 10 min)
monitoring/grafana/       datasource + dashboard de monitoring temps réel
superset/                 script de configuration (base + datasets)
data/echantillon/         extrait du jeu de données ; l'historique complet est généré par le script
src/socialpulse/
  ingestion/              generateur.py (historique + flux synthétique), producteur.py (Kafka, Bluesky, repli)
  bronze/ silver/ gold/   couches du médaillon (jobs Spark)
  vitesse/                couche vitesse (Spark Structured Streaming)
  commun/                 code PARTAGÉ batch/streaming (nettoyage, sentiment, accès Delta/PostgreSQL)
  ml/                     features, entraînement, promotion MLflow, LDA
  gouvernance/            catalogue, RGPD
tests/                    tests pytest
```

## 9. Tests

```powershell
pip install -r docker/spark/requirements-spark.txt pytest
python -m pytest tests -q          # nécessite Java 17 ; les tests tournent sans Delta (voir tests/fake_lakehouse.py)
```
Ils couvrent le générateur, le masquage/pseudonymisation, Great Expectations, le pipeline de sentiment MLlib, le CDC Debezium,
la réconciliation, l'émergence et les campagnes.

## 10. Limites et pistes d'amélioration

- **Sentiment** : le modèle est entraîné sur un historique *synthétique* annoté (le flux Bluesky n'a pas d'étiquettes). Sur des posts réels la performance sera plus faible : l'amélioration naturelle est un corpus français annoté réel (ou une annotation manuelle d'un échantillon).
- Un seul nœud Kafka et Spark en mode local : pas de tolérance aux pannes ni de passage à l'échelle réel (la même logique tourne sur un cluster).
- Les agrégats de la vitesse sont recalculés pour les heures touchées : idempotent, mais plus coûteux qu'un état de streaming ; les données très tardives sont prises en compte par le même mécanisme.
- Écritures concurrentes sur `silver/quarantaine` (streaming + batch) : un conflit Delta rare est absorbé par le *retry* Airflow.
- Kafka, PostgreSQL et Grafana en clair (pas de TLS) et mots de passe de démonstration dans `docker-compose.yml` : à externaliser (secrets) hors cadre pédagogique.
- Catalogue léger (tables PostgreSQL + YAML) ; OpenMetadata ou DataHub seraient la cible en production (trop gourmands pour 16 Go ici).

## Dépannage

| Symptôme | Piste |
|---|---|
| Docker lent / machine qui rame | Vérifier `.wslconfig` ; arrêter le profil `viz` pendant l'entraînement |
| `speed-layer` redémarre en boucle | `docker compose logs speed-layer` ; vérifier que `kafka` et `postgres` sont *healthy* |
| Aucune donnée Bluesky | Normal derrière certains réseaux : le repli synthétique prend le relais (logs du producteur) |
| Tâche Airflow `evaluer_et_promouvoir_modele` en échec | Le F1 est sous le seuil (`SEUIL_F1_PROMOTION`) : comportement voulu (*quality gate*) |
| Table absente dans Superset | Lancer d'abord le DAG complet, puis relancer `bootstrap_superset.py` |
