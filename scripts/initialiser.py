"""Initialisation unique de la plateforme (conteneur `init`). Chaque etape est sautee si deja faite.

1. Extrait du ZIP London Smart Meters les NB_FICHIERS premiers fichiers CSV
2. Separe (Spark) l'historique (< 2014, "export" CSV du SI) du flux 2014 (rejoue par le simulateur)
3. Telecharge la meteo horaire reelle de Londres (API Open-Meteo, archive)
4. Remplit la table `foyers` du SI (identites FICTIVES generees avec Faker)
5. Enregistre le connecteur Debezium aupres de Kafka Connect
"""
import json
import os
import random
import sys
import time
import urllib.request
import zipfile

sys.path.insert(0, "/opt/projet/jobs")
import commun  # noqa: E402
from commun import log  # noqa: E402

NB_FICHIERS = int(os.environ.get("NB_FICHIERS", "30"))


# ---------------------------------------------------------------- 1. extraction
def tarif_du_fichier(z, nom):
    """Tarif du premier foyer d'un CSV (lit seulement l'en-tete et la premiere ligne)."""
    with z.open(nom) as f:
        f.readline()
        return f.readline().decode("utf-8").split(",")[1].strip()


def extraire_csv():
    """Echantillon STRATIFIE par tarif : le jeu London range tous les foyers Std (fichiers 0 a 134) avant les
    foyers ToU du test de tarif dynamique (135 a 167) ; prendre les N premiers fichiers ne donnerait que du Std.
    Chaque tarif garde sa part du jeu complet (~80 % / 20 %) ; dans chaque groupe on prend les premiers fichiers
    (identifiants proches, donc foyers recrutes a la meme periode)."""
    os.makedirs(commun.RAW_CSV, exist_ok=True)
    if not os.path.exists(commun.RAW_ZIP):
        raise SystemExit(f"ZIP introuvable : {commun.RAW_ZIP} (voir scripts/telecharger_donnees.py)")
    with zipfile.ZipFile(commun.RAW_ZIP) as z:
        tous = sorted((n for n in z.namelist() if n.endswith(".csv")),
                      key=lambda n: int(n.rsplit("_", 1)[1].split(".")[0]))
        par_tarif = {}
        for n in tous:
            par_tarif.setdefault(tarif_du_fichier(z, n), []).append(n)
        noms, repartition = [], []
        for tarif, liste in sorted(par_tarif.items()):
            part = liste[:max(1, round(NB_FICHIERS * len(liste) / len(tous)))]
            noms += part
            repartition.append(f"{len(part)} {tarif} (sur {len(liste)})")
        for n in noms:
            cible = os.path.join(commun.RAW_CSV, os.path.basename(n))
            if not os.path.exists(cible):
                with z.open(n) as src, open(cible, "wb") as dst:
                    dst.write(src.read())
    gardes = {os.path.basename(n) for n in noms}
    for ancien in os.listdir(commun.RAW_CSV):           # CSV d'un echantillon precedent
        if ancien.endswith(".csv") and ancien not in gardes:
            os.remove(os.path.join(commun.RAW_CSV, ancien))
    log(f"{len(noms)} fichiers CSV extraits dans {commun.RAW_CSV} : {', '.join(repartition)}")
    return [os.path.join(commun.RAW_CSV, os.path.basename(n)) for n in noms]


# ---------------------------------------------------------------- 2. separation historique / flux
def separer_historique_flux(fichiers):
    if os.path.exists(os.path.join(commun.STAGING_FOYERS, "_SUCCESS")):
        log("Separation historique / flux deja faite")
        return
    from pyspark.sql import functions as F
    spark = commun.spark_session("init-preparation", "768m", 8)
    brut = (spark.read.option("header", True).csv(fichiers)
            .toDF("LCLid", "stdorToU", "DateTime", "KWH"))      # colonnes d'origine, en texte
    debut_flux = commun.DEBUT_FLUX[:10]
    # Historique : les releves avant 2014, tels quels (texte brut), comme un export du SI
    # (pas de repartition : chaque fichier source donne un fichier d'export, sans brassage en memoire)
    (brut.where(F.col("DateTime") < debut_flux)
         .write.mode("overwrite").option("header", True).csv(commun.LANDING_HISTORIQUE))
    # Flux : releves de 2014 ordonnes dans le temps, pour le simulateur
    (brut.where(F.col("DateTime") >= debut_flux)
         .select(F.trim("LCLid").alias("lclid"), F.trim("stdorToU").alias("tarif"),
                 F.to_timestamp(F.substring("DateTime", 1, 19)).alias("horodatage"),
                 F.trim("KWH").alias("kwh_texte"))
         .repartition(1).sortWithinPartitions("horodatage", "lclid")
         .write.mode("overwrite").option("parquet.block.size", 8 * 1024 * 1024).parquet(commun.STAGING_FLUX))
    # Liste des foyers du sous-ensemble (premiere mesure = debut de contrat)
    (brut.groupBy(F.trim("LCLid").alias("lclid"))
         .agg(F.first(F.trim("stdorToU")).alias("tarif"),
              F.min(F.substring("DateTime", 1, 10)).alias("premier_jour"))
         .coalesce(1).write.mode("overwrite").option("header", True).csv(commun.STAGING_FOYERS))
    n_hist = spark.read.option("header", True).csv(commun.LANDING_HISTORIQUE).count()
    n_flux = spark.read.parquet(commun.STAGING_FLUX).count()
    log(f"Historique : {n_hist:,} lignes ; flux 2014 : {n_flux:,} lignes")
    spark.stop()


# ---------------------------------------------------------------- 3. meteo
def telecharger_meteo():
    """Meteo horaire reelle de Londres (Open-Meteo). Non bloquant : si l'API refuse (quota),
    la tache Airflow `meteo` reessaiera a chaque execution et le modele s'entraine sans temperature."""
    if os.path.exists(commun.METEO_JSON):
        log("Meteo deja presente")
        return True
    os.makedirs(os.path.dirname(commun.METEO_JSON), exist_ok=True)
    url = ("https://archive-api.open-meteo.com/v1/archive?latitude=51.5085&longitude=-0.1257"
           "&start_date=2011-11-01&end_date=2014-02-28&hourly=temperature_2m&timezone=UTC")
    try:
        with urllib.request.urlopen(url, timeout=120) as r:
            donnees = json.load(r)
    except Exception as e:  # noqa: BLE001
        log(f"Meteo indisponible pour l'instant ({e}) : on continue sans, nouvel essai par Airflow.")
        return False
    with open(commun.METEO_JSON, "w") as f:
        json.dump(donnees, f)
    log(f"Meteo telechargee : {len(donnees['hourly']['time']):,} heures")
    return True


# ---------------------------------------------------------------- 4. table foyers du SI
def remplir_foyers():
    import csv
    import glob
    from faker import Faker
    from psycopg2.extras import execute_values
    commun.attendre_postgres(commun.pg_si)
    with commun.pg_si() as cx, cx.cursor() as cur:
        cur.execute("SELECT count(*) FROM foyers")
        if cur.fetchone()[0] > 0:
            log("Table foyers deja remplie")
            return
        fichier = glob.glob(os.path.join(commun.STAGING_FOYERS, "*.csv"))[0]
        with open(fichier) as f:
            foyers = list(csv.DictReader(f))
        fake = Faker("en_GB")
        Faker.seed(42)
        random.seed(42)
        lignes = []
        for fo in foyers:
            lignes.append((
                fo["lclid"], fo["tarif"], fake.last_name(), fake.first_name(),
                f"{fake.user_name()}@example.org",          # domaine reserve : aucune vraie adresse
                fake.phone_number(), fake.street_address(), fake.postcode(),
                fo["premier_jour"], random.random() < 0.88,  # 88 % des foyers consentent
            ))
        execute_values(cur, """INSERT INTO foyers (lclid, tarif, nom, prenom, email, telephone, adresse,
                       code_postal, date_debut_contrat, consentement_courbe) VALUES %s""", lignes)
    log(f"{len(lignes)} foyers inseres dans le SI (identites fictives)")


# ---------------------------------------------------------------- 5. connecteur Debezium
def enregistrer_connecteur():
    with open("/opt/projet/connect/connecteur_si.json") as f:
        texte = f.read().replace("${DEBEZIUM_PASSWORD}", os.environ["DEBEZIUM_PASSWORD"])
    conf = json.loads(texte)
    url = f"http://connect:8083/connectors/{conf['name']}/config"
    for _ in range(90):  # Kafka Connect met souvent plus d'une minute a demarrer
        try:
            req = urllib.request.Request(url, data=json.dumps(conf["config"]).encode(), method="PUT",
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=10) as r:
                log(f"Connecteur Debezium enregistre (HTTP {r.status})")
                return
        except Exception as e:  # noqa: BLE001
            log(f"Kafka Connect pas encore pret ({e.__class__.__name__}), nouvel essai...")
            time.sleep(5)
    raise RuntimeError("Kafka Connect injoignable")


if __name__ == "__main__":
    fichiers = extraire_csv()
    separer_historique_flux(fichiers)
    telecharger_meteo()
    remplir_foyers()
    enregistrer_connecteur()
    log("Initialisation terminee.")
