"""DAG de la couche batch de la plateforme Energie (architecture Lambda).

Airflow orchestre, Spark calcule : chaque tache demande au moteur Spark (service "spark", API interne sur le port
8765) d'executer un job batch, suit son avancement et recopie son journal dans les logs Airflow. Le moteur Spark
est partage avec le chemin rapide (une seule JVM, ordonnanceur FAIR) : la machine n'a pas la memoire pour deux.
"""
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

MOTEUR = os.environ.get("MOTEUR_SPARK_URL", "http://spark:8765")
SEUIL_NON_CONFORMES_PCT = 1.0   # au-dela, la source est jugee en mauvaise sante : on ne publie pas


def _appel(methode, chemin):
    req = urllib.request.Request(MOTEUR + chemin, method=methode)
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def verifier_moteur():
    etat = _appel("GET", "/sante")
    print(json.dumps(etat, indent=2, ensure_ascii=False))
    actives = {q["nom"] for q in etat["streaming"] if q["active"]}
    if not {"cdc_foyers", "cdc_releves"} <= actives:
        raise AirflowException(f"chemin rapide incomplet sur le moteur Spark (requetes actives : {actives})")


def _job_en_cours(nom):
    """Identifiant de l'execution du job `nom` deja en cours sur le moteur, sinon None."""
    for job_id in _appel("GET", "/sante")["job_en_cours"]:
        if _appel("GET", f"/jobs/{job_id}")["nom"] == nom:
            return job_id
    return None


def executer_job(nom):
    """Lance le job `nom` sur le moteur Spark et attend sa fin (un seul job batch a la fois : 409 = patienter).
    Si la tache est relancee alors que SON job tourne encore (coupure d'Airflow), elle le suit au lieu de le refaire."""
    while True:
        try:
            job_id = _appel("POST", f"/jobs/{nom}")["id"]
            break
        except urllib.error.HTTPError as e:
            if e.code != 409:
                raise
            job_id = _job_en_cours(nom)
            if job_id is not None:
                print(f"le job {nom} tourne deja sur le moteur (execution {job_id}) : reprise du suivi")
                break
            print("un autre job batch est en cours sur le moteur, nouvel essai dans 10 s")
            time.sleep(10)
    vus = 0
    while True:
        time.sleep(5)
        ex = _appel("GET", f"/jobs/{job_id}")
        for ligne in ex["journal"][vus:]:
            print(ligne)
        vus = len(ex["journal"])
        if ex["etat"] != "en_cours":
            break
    if ex["etat"] != "succes":
        raise AirflowException(f"job {nom} en echec :\n{ex.get('erreur', '')}")


def controle_qualite():
    """Porte qualite : lit le dernier resultat Great Expectations du batch Silver (compte en lecture seule)."""
    import psycopg2
    with psycopg2.connect(host="postgres", dbname="entrepot", user="lecteur_bi",
                          password=os.environ["LECTEUR_BI_PASSWORD"]) as cx, cx.cursor() as cur:
        cur.execute("""SELECT run_id, expectation, colonne, coalesce(pct_non_conformes, 0)
                       FROM gouvernance.qualite_resultats
                       WHERE run_id = (SELECT run_id FROM gouvernance.qualite_resultats
                                       WHERE source = 'batch' ORDER BY controle_le DESC LIMIT 1)""")
        lignes = cur.fetchall()
    if not lignes:
        print("aucun nouveau lot controle (pas de nouvelles donnees) : rien a verifier")
        return
    pire = max(lignes, key=lambda l: l[3])
    for run_id, expectation, colonne, pct in lignes:
        print(f"{run_id} | {expectation} ({colonne}) : {pct:.4f} % non conformes")
    if pire[3] > SEUIL_NON_CONFORMES_PCT:
        raise AirflowException(f"qualite insuffisante : {pire[1]} ({pire[2]}) a {pire[3]:.2f} % de lignes non "
                               f"conformes (seuil {SEUIL_NON_CONFORMES_PCT} %) ; publication bloquee")


def tableaux_superset():
    """Cree ou met a jour la connexion, les jeux de donnees, les graphiques et les tableaux de bord Superset."""
    import runpy
    runpy.run_path("/opt/airflow/superset/initialiser_superset.py", run_name="__main__")


with DAG(
    dag_id="pipeline_energie",
    description="Couche batch : ingestion, qualite, Silver/Gold, ML, reconciliation Lambda, publication",
    schedule="0 2 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "equipe data", "retries": 1, "retry_delay": timedelta(minutes=2),
                  "execution_timeout": timedelta(hours=1)},
    tags=["energie", "lambda", "batch"],
    doc_md=__doc__,
) as dag:
    def job(nom, doc):
        return PythonOperator(task_id=nom, python_callable=executer_job, op_args=[nom], doc_md=doc)

    sante = PythonOperator(task_id="verifier_moteur_spark", python_callable=verifier_moteur)
    meteo = job("meteo", "Meteo horaire reelle (API Open-Meteo) -> Bronze -> Silver")
    bronze = job("bronze_fichiers", "Nouveaux fichiers CSV de l'export historique -> Bronze")
    rgpd = job("rgpd_effacement", "Retraits de consentement recus par CDC : effacement + VACUUM + registre")
    silver = job("silver_releves", "Bronze -> Silver : Great Expectations, quarantaine, dedoublonnage, "
                                   "pseudonymisation, separation consentants / non consentants")
    qualite = PythonOperator(task_id="controle_qualite", python_callable=controle_qualite,
                             doc_md="Bloque la suite si trop de lignes non conformes")
    gold = job("gold_conso", "Charge horaire du reseau (vue batch) et profils habituels des foyers")
    segmentation = job("segmentation", "KMeans des journees types (MLflow)")
    cube = job("cube", "Cube Spark SQL (GROUP BY CUBE)")
    features = job("features", "Variables de la prevision horaire")
    entrainement = job("entrainement", "GBT + MLflow ; champion / challenger")
    prevision = job("prevision", "Prevision des 168 prochaines heures avec le champion")
    reconciliation = job("reconciliation", "Lambda : watermark, comparaison batch / temps reel, vue de service")
    publication = job("publication", "Tables et vues de service dans Postgres (Superset, Grafana)")
    catalogue = job("catalogue", "Catalogue de metadonnees et lignage")
    superset = PythonOperator(task_id="tableaux_de_bord_superset", python_callable=tableaux_superset)

    sante >> [meteo, bronze] >> rgpd >> silver >> qualite
    qualite >> gold >> segmentation >> cube
    qualite >> features >> entrainement >> prevision
    [cube, prevision] >> reconciliation >> publication >> catalogue >> superset
