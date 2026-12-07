#!/bin/bash
# Execute une seule fois, au premier demarrage du conteneur postgres (volume vide).
# Cree les bases, les roles a moindre privilege et les tables de depart.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username postgres <<SQL
-- ===================== Roles (un par service, moindre privilege) =====================
CREATE ROLE si_app       LOGIN PASSWORD '${SI_APP_PASSWORD}';            -- applicatif du SI (simulateur)
CREATE ROLE debezium     LOGIN REPLICATION PASSWORD '${DEBEZIUM_PASSWORD}'; -- CDC : lecture + replication seulement
CREATE ROLE spark_etl    LOGIN PASSWORD '${SPARK_ETL_PASSWORD}';         -- ecrit la couche de service
CREATE ROLE lecteur_bi   LOGIN PASSWORD '${LECTEUR_BI_PASSWORD}';        -- Superset / Grafana : lecture seule
CREATE ROLE airflow      LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
CREATE ROLE mlflow       LOGIN PASSWORD '${MLFLOW_DB_PASSWORD}';
CREATE ROLE superset     LOGIN PASSWORD '${SUPERSET_DB_PASSWORD}';

-- ===================== Bases =====================
CREATE DATABASE si_energie OWNER si_app;   -- systeme source (CRM + telereleve)
CREATE DATABASE entrepot   OWNER spark_etl; -- couche de service du lakehouse
CREATE DATABASE airflow    OWNER airflow;
CREATE DATABASE mlflow     OWNER mlflow;
CREATE DATABASE superset   OWNER superset;
REVOKE ALL ON DATABASE si_energie FROM PUBLIC;
REVOKE ALL ON DATABASE entrepot FROM PUBLIC;
GRANT CONNECT ON DATABASE si_energie TO debezium;
GRANT CONNECT ON DATABASE entrepot TO lecteur_bi;
SQL

# ---------- Systeme source : CRM (foyers) + telereleve (releves) ----------
psql -v ON_ERROR_STOP=1 --username postgres --dbname si_energie <<'SQL'
SET ROLE si_app;
CREATE TABLE foyers (
    lclid                varchar(9) PRIMARY KEY,   -- identifiant du compteur (deja anonymise dans le jeu reel)
    tarif                varchar(3) NOT NULL,      -- Std (fixe) ou ToU (variable selon l'heure)
    nom                  text,                     -- donnees personnelles FICTIVES (Faker)
    prenom               text,
    email                text,
    telephone            text,
    adresse              text,
    code_postal          text,
    date_debut_contrat   date,
    consentement_courbe  boolean NOT NULL DEFAULT true, -- consentement a la courbe de charge fine (pas 30 min)
    date_maj             timestamp NOT NULL DEFAULT now()
);
CREATE TABLE releves (
    id          bigserial PRIMARY KEY,
    lclid       varchar(9),          -- pas de NOT NULL : les erreurs de transmission existent
    tarif       varchar(3),
    horodatage  timestamp,           -- debut de la demi-heure mesuree
    kwh         double precision,    -- energie consommee sur la demi-heure
    recu_le     timestamp NOT NULL DEFAULT now()
);
-- L'image "avant" complete des mises a jour (utile pour voir un retrait de consentement)
ALTER TABLE foyers REPLICA IDENTITY FULL;
RESET ROLE;
-- Publication logique ecoutee par Debezium (creee ici : Debezium n'a pas le droit de la creer)
CREATE PUBLICATION dbz_publication FOR TABLE foyers, releves;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON foyers, releves TO debezium;
SQL

# ---------- Entrepot : couche de service, monitoring, gouvernance ----------
psql -v ON_ERROR_STOP=1 --username postgres --dbname entrepot <<'SQL'
SET ROLE spark_etl;
CREATE SCHEMA serving;      -- tables Gold publiees pour Superset
CREATE SCHEMA monitoring;   -- indicateurs temps reel pour Grafana
CREATE SCHEMA gouvernance;  -- catalogue de metadonnees, qualite, RGPD

CREATE TABLE monitoring.flux_microbatch (
    requete        text,
    batch_id       bigint,
    traite_le      timestamptz NOT NULL DEFAULT now(),
    nb_lignes      integer,
    nb_valides     integer,
    nb_quarantaine integer,
    nb_doublons    integer,
    nb_sans_consentement integer,
    latence_moy_s  double precision,   -- delai entre l'insertion dans le SI et le traitement Spark
    max_creneau    timestamp,          -- dernier instant simule recu
    duree_s        double precision,
    PRIMARY KEY (requete, batch_id)
);
CREATE TABLE monitoring.conso_temps_reel (
    creneau     timestamp PRIMARY KEY, -- demi-heure (temps simule)
    kwh_total   double precision,
    nb_releves  integer,
    maj_le      timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE monitoring.alertes (
    id            bigserial PRIMARY KEY,
    detectee_le   timestamptz NOT NULL DEFAULT now(),
    foyer_pseudo  text,               -- identifiant pseudonymise (pas le LCLid)
    creneau       timestamp,
    kwh           double precision,
    kwh_attendu   double precision,
    ecart_sigma   double precision
);
CREATE TABLE monitoring.evenements_cdc (
    recu_le       timestamptz NOT NULL DEFAULT now(),
    operation     text,
    foyer_pseudo  text,
    champ_modifie text,
    detail        text
);
RESET ROLE;
-- Lecture seule pour Superset / Grafana, y compris sur les tables creees plus tard par spark_etl
GRANT USAGE ON SCHEMA serving, monitoring, gouvernance TO lecteur_bi;
GRANT SELECT ON ALL TABLES IN SCHEMA serving, monitoring, gouvernance TO lecteur_bi;
ALTER DEFAULT PRIVILEGES FOR ROLE spark_etl IN SCHEMA serving, monitoring, gouvernance
    GRANT SELECT ON TABLES TO lecteur_bi;
SQL

echo "Initialisation Postgres terminee."
