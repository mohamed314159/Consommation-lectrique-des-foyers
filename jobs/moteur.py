"""MOTEUR SPARK PARTAGE : une seule application Spark pour les deux chemins de l'architecture Lambda.

- Chemin rapide : les requetes Structured Streaming (jobs/speed_layer.py) tournent en continu (pool FAIR "speed").
- Chemin batch  : Airflow demande l'execution d'un job via une API HTTP interne (pool FAIR "batch").

Pourquoi : sur une machine a 8 Go de RAM, deux JVM Spark (streaming + batch) ne tiennent pas avec le reste de
la plateforme. Un "cluster" Spark partage par deux pools de l'ordonnanceur FAIR est aussi ce qu'on ferait
en production. L'API n'est exposee que sur le reseau Docker interne (port 8765 non publie).

API :
  POST /jobs/<nom>   -> lance un job batch (409 si un job tourne deja)   -> {"id": ...}
  GET  /jobs/<id>    -> etat du job : en_cours | succes | echec, + journal
  GET  /sante        -> etat des requetes de streaming et du job en cours
"""
import importlib
import json
import os
import threading
import time
import traceback
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import commun
import speed_layer
from commun import log

# Jobs batch autorises (nom -> module dans jobs/batch/), dans l'ordre du DAG Airflow
JOBS = ["meteo", "bronze_fichiers", "rgpd_effacement", "silver_releves", "gold_conso",
        "segmentation", "cube", "features", "entrainement", "prevision", "reconciliation",
        "publication", "catalogue"]

spark = commun.spark_session("moteur-energie", partitions=8, spark_scheduler_mode="FAIR")
executions = {}
verrou = threading.Lock()


def executer(job_id, nom):
    ex = executions[job_id]
    commun.attacher_journal(ex["journal"])
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "batch")
    spark.sparkContext.setJobGroup(job_id, f"batch {nom}")
    try:
        module = importlib.reload(importlib.import_module(f"batch.{nom}"))  # code toujours a jour
        log(f"Debut du job {nom}")
        module.run(spark)
        ex["etat"] = "succes"
        log(f"Job {nom} termine en {time.time() - ex['debut']:.0f} s")
    except Exception:  # noqa: BLE001
        ex["etat"] = "echec"
        ex["erreur"] = traceback.format_exc()
        log(f"Job {nom} en echec :\n{ex['erreur']}")
    finally:
        ex["fin"] = time.time()
        spark.catalog.clearCache()
        verrou.release()


class Api(BaseHTTPRequestHandler):
    def _repondre(self, code, corps):
        donnees = json.dumps(corps, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(donnees)))
        self.end_headers()
        try:
            self.wfile.write(donnees)
        except (BrokenPipeError, ConnectionResetError):
            pass   # client parti avant la reponse (healthcheck expire pendant un job lourd) : rien a faire

    def do_POST(self):  # noqa: N802
        nom = self.path.rstrip("/").split("/")[-1]
        if not self.path.startswith("/jobs/") or nom not in JOBS:
            return self._repondre(404, {"erreur": f"job inconnu : {nom}", "jobs": JOBS})
        if not verrou.acquire(blocking=False):
            return self._repondre(409, {"erreur": "un job batch est deja en cours"})
        job_id = f"{nom}-{uuid.uuid4().hex[:8]}"
        executions[job_id] = {"nom": nom, "etat": "en_cours", "debut": time.time(), "fin": None,
                              "journal": [], "erreur": None}
        threading.Thread(target=executer, args=(job_id, nom), daemon=True).start()
        return self._repondre(202, {"id": job_id})

    def do_GET(self):  # noqa: N802
        if self.path == "/sante":
            requetes = [{"nom": q.name, "active": q.isActive,
                         "dernier_lot": (q.lastProgress or {}).get("batchId")} for q in spark.streams.active]
            en_cours = [i for i, e in executions.items() if e["etat"] == "en_cours"]
            return self._repondre(200, {"streaming": requetes, "job_en_cours": en_cours})
        job_id = self.path.rstrip("/").split("/")[-1]
        if job_id not in executions:
            return self._repondre(404, {"erreur": "execution inconnue"})
        return self._repondre(200, executions[job_id])

    def log_message(self, *args):  # pas de journal HTTP a chaque interrogation d'Airflow
        pass


if __name__ == "__main__":
    requetes = speed_layer.demarrer(spark)
    serveur = ThreadingHTTPServer(("0.0.0.0", 8765), Api)
    threading.Thread(target=serveur.serve_forever, daemon=True).start()
    log("API batch a l'ecoute sur le port 8765 (reseau Docker interne)")
    # Si une requete de streaming s'arrete (ou si la JVM a disparu, cf. -XX:+ExitOnOutOfMemoryError), on quitte
    # le processus sans attendre les autres threads : Docker relance le conteneur et le streaming reprend
    # depuis ses checkpoints. sys.exit() ne suffit pas : il attend les threads non daemon (job batch, py4j).
    while True:
        time.sleep(30)
        try:
            arretees = [q for q in requetes if not q.isActive]
        except Exception as e:  # noqa: BLE001 - JVM injoignable
            print(f"Moteur Spark injoignable ({e.__class__.__name__}) : arret pour redemarrage", flush=True)
            os._exit(1)
        if arretees:
            for q in arretees:
                log(f"La requete {q.name} s'est arretee : {q.exception()}")
            os._exit(1)
