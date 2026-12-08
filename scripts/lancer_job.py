"""Lance un ou plusieurs jobs batch sur le moteur Spark et affiche leur journal (sans passer par Airflow).

Usage :
    docker exec energie-spark python /opt/projet/scripts/lancer_job.py silver_releves
    docker exec energie-spark python /opt/projet/scripts/lancer_job.py tout      # toute la chaine, dans l'ordre
"""
import json
import sys
import time
import urllib.error
import urllib.request

MOTEUR = "http://localhost:8765"
ORDRE = ["meteo", "bronze_fichiers", "rgpd_effacement", "silver_releves", "gold_conso", "segmentation",
         "cube", "features", "entrainement", "prevision", "reconciliation", "publication", "catalogue"]


def appel(methode, chemin):
    req = urllib.request.Request(MOTEUR + chemin, method=methode)
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def lancer(nom):
    while True:
        try:
            job_id = appel("POST", f"/jobs/{nom}")["id"]
            break
        except urllib.error.HTTPError as e:
            if e.code != 409:
                raise
            time.sleep(5)  # un autre job batch est en cours
    vus = 0
    while True:
        time.sleep(3)
        ex = appel("GET", f"/jobs/{job_id}")
        for ligne in ex["journal"][vus:]:
            print(ligne, flush=True)
        vus = len(ex["journal"])
        if ex["etat"] != "en_cours":
            return ex["etat"] == "succes"


if __name__ == "__main__":
    jobs = ORDRE if sys.argv[1:] == ["tout"] else sys.argv[1:]
    for j in jobs:
        if not lancer(j):
            sys.exit(f"Echec du job {j}")
