# Consommation électrique des foyers — plateforme décisionnelle Big Data

Plateforme complète, lancée par `docker compose`, qui suit la consommation électrique de foyers londoniens
à partir de **relevés réels de compteurs intelligents** (London Smart Meters, une mesure toutes les 30 minutes).
Architecture **Lambda** : une couche temps réel (CDC Debezium → Kafka → Spark Structured Streaming) et une couche
batch (Spark orchestré par Airflow) alimentent un lakehouse **Delta Lake** en médaillon (Bronze / Silver / Gold).

## Ce que fait la plateforme

| Besoin | Réalisation |
|---|---|
| Ingestion | Debezium (CDC Postgres → Kafka) pour le flux ; fichiers CSV « export historique » pour le batch |
| Stockage | Delta Lake en médaillon, écritures idempotentes, MERGE, `replaceWhere`, VACUUM |
| Qualité | Great Expectations à l'entrée de Silver (batch et chaque micro-batch), quarantaine, porte qualité Airflow |
| Analyse | Cube Spark SQL `GROUP BY CUBE` à 5 dimensions (mois, jour, heure, tarif, segment) |
| Machine learning | Spark MLlib : prévision horaire à 7 jours (GBT) et segmentation des foyers (KMeans), suivis dans MLflow |
| Orchestration | DAG Airflow `pipeline_energie` (chaque nuit, 15 tâches) |
| Restitution | Superset (tableaux de bord métier et gouvernance), Grafana (supervision temps réel) |
| Gouvernance | catalogue de métadonnées et lignage, pseudonymisation, consentement, droit à l'effacement, rôles Postgres à privilèges minimaux |

## Architecture

```mermaid
flowchart LR
  subgraph SI["Système d'information (Postgres si_energie)"]
    SIM[simulateur<br/>télérelève 2014] --> REL[(releves)]
    CRM[(foyers<br/>identité, consentement)]
  end
  CSV[/export historique CSV<br/>2011-2013/]
  REL & CRM -- Debezium CDC --> K[Kafka]
  subgraph SPARK["Moteur Spark partagé (une JVM, pools FAIR)"]
    SPEED[chemin rapide<br/>Structured Streaming]
    BATCH[jobs batch<br/>API :8765]
  end
  K --> SPEED
  CSV --> BATCH
  AF[Airflow] -- déclenche --> BATCH
  SPEED & BATCH --> LAKE[(Delta Lake<br/>Bronze / Silver / Gold)]
  BATCH <--> ML[MLflow<br/>registre de modèles]
  SPEED --> PG[(Postgres entrepot<br/>serving, monitoring, gouvernance)]
  BATCH --> PG
  PG --> SS[Superset]
  PG --> GF[Grafana]
```

## Prérequis

- Docker Desktop (moteur WSL 2 sous Windows) avec environ **5 Go de mémoire** pour Docker (voir *Mémoire*)
  et 15 Go de disque libre.
- Python 3 sur la machine hôte (uniquement pour le script de téléchargement).

### Mémoire

Mesures sur un PC de 8 Go (VM Docker de 3,7 Go), plateforme au repos après une exécution du batch :

| Service | Mémoire | Limite |
|---|---|---|
| spark (chemin rapide + jobs batch) | 1,1 Go, jusqu'à 2,3 Go pendant le batch | 2,25 Go |
| airflow-scheduler (ordonnanceur) | 0,57 Go, + ~0,3 Go par tâche en cours | 1 Go |
| airflow-webserver (interface) | 0,4 Go | 640 Mo |
| mlflow | 0,4 Go | 512 Mo |
| superset | 0,37 Go | 768 Mo |
| kafka + connect | 0,38 Go | 512 + 700 Mo |
| grafana | 0,16 Go | 256 Mo |
| postgres | 0,08 Go | 256 Mo |

Soit ~3,5 Go au repos et ~5 Go au pic du batch (Spark à 2,3 Go + une tâche Airflow) : la VM Docker doit
disposer d'environ **5 Go** (sous Windows : `memory=5GB` dans `%UserProfile%\.wslconfig`, puis `wsl --shutdown`),
et Windows doit pouvoir les lui donner. Sur un PC de 8 Go, fermer les applications gourmandes (navigateurs,
autres applications de bureau) : sinon Windows repousse la mémoire de la VM sur le disque, Docker cesse de
répondre quelques minutes, Kafka devient injoignable et le moteur Spark redémarre (il reprend seul depuis ses
checkpoints, la tâche Airflow en cours échoue et doit être relancée). Les limites `mem_limit` évitent qu'un
service affame les autres.

## Démarrage

```bash
cp .env.example .env                       # mots de passe de TEST, a changer hors d'un poste de developpement
python scripts/telecharger_donnees.py      # environ 800 Mo, une seule fois
docker compose build                       # images Spark (Delta, Kafka, Great Expectations, MLflow) et Superset
docker compose up -d
docker compose logs -f init                # initialisation unique : extraction, Postgres, connecteur Debezium
```

Quand `init` se termine, le simulateur rejoue les relevés de 2014 (1 journée simulée par minute réelle, réglable
dans `.env`) et le chemin rapide les traite en continu. Airflow démarre une fois le moteur Spark prêt et lance
aussitôt une première exécution du DAG `pipeline_energie` (historique complet) ; ensuite la couche batch tourne
chaque nuit à 2 h, ou à la demande : Airflow → `pipeline_energie` → *Trigger DAG*. Sans Airflow, la même chaîne
se lance avec :

```bash
docker exec energie-spark python /opt/projet/scripts/lancer_job.py tout
```

## Services

| Service | Adresse | Identifiants (valeurs de test de `.env.example`) |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Superset | http://localhost:8088 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| MLflow | http://localhost:5000 | — |
| Interface Spark | http://localhost:4050 | — |
| Kafka Connect (API) | http://localhost:8084/connectors | — |
| Postgres | localhost:5433 | comptes définis dans `postgres/init/01_init.sh` |

## Démonstrations

```bash
# Droit a l'effacement : un foyer retire son consentement dans le SI -> CDC -> demande d'effacement
docker exec energie-spark python /opt/projet/scripts/retirer_consentement.py
# puis lancer le job d'effacement (ou attendre le DAG de la nuit)
docker exec energie-spark python /opt/projet/scripts/lancer_job.py rgpd_effacement

# Etat du moteur Spark (requetes de streaming, job batch en cours)
docker exec energie-spark curl -s localhost:8765/sante
```

Le simulateur injecte des erreurs réalistes (mesures négatives, pics impossibles, identifiants corrompus,
retransmissions en double) : elles sont visibles dans la quarantaine (Grafana, Superset).

## Structure du dépôt

```
docker-compose.yml        tous les services
.env.example              variables (mots de passe de test, taille du jeu de donnees, vitesse de simulation)
postgres/init/            bases, schemas, roles a privileges minimaux, publication CDC
connect/                  configuration du connecteur Debezium
docker/                   images Spark et Superset
scripts/                  initialisation, telechargement, lanceur de jobs, demonstration RGPD
simulateur/               rejeu des releves 2014 dans le SI + evenements clients
jobs/commun.py            chemins, session Spark, regles de qualite, pseudonymisation, Postgres
jobs/speed_layer.py       chemin rapide (Structured Streaming)
jobs/moteur.py            moteur Spark partage : streaming + API des jobs batch
jobs/batch/               jobs batch (un fichier par tache du DAG)
jobs/sql/cube_conso.sql   cube Spark SQL
airflow/dags/             DAG pipeline_energie
superset/                 creation des tableaux de bord par l'API Superset
grafana/                  source de donnees et tableau de bord de supervision
gouvernance/catalogue.yml catalogue de metadonnees et lignage
```

## Données

*SmartMeter Energy Consumption Data in London Households*, London Datastore (Greater London Authority,
UK Power Networks, projet Low Carbon London), licence UK Open Government Licence v2.0.
La démo en utilise `NB_FICHIERS` = 30 fichiers sur 168 (environ 1 000 foyers), échantillonnés par tarif : le jeu
range les foyers au tarif fixe (`Std`, fichiers 0 à 134) avant ceux du test de tarif dynamique (`ToU`, 135 à 167),
l'initialisation garde donc la même proportion (24 fichiers `Std` + 6 `ToU`).
Météo : [Open-Meteo](https://open-meteo.com/) (archive historique, CC BY 4.0).
Les noms, adresses et coordonnées des clients du SI sont **fictifs** (Faker, adresses `example.org`).
