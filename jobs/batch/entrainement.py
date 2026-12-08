"""MLlib + MLflow : modele de prevision de la consommation horaire de chaque foyer consentant.

Jeu de test   : les 28 derniers jours (decoupage temporel, jamais aleatoire pour une serie temporelle).
Modele        : GBTRegressor (arbres de decision boostes), variables de jobs/batch/features.py.
Reference     : prevision naive "meme heure, 7 jours avant" ; le modele doit faire mieux.
Mesures       : MAE, RMSE, WAPE (somme des erreurs absolues / somme des kWh reels) par foyer et par heure,
                MAPE de la charge totale du reseau par heure (somme des foyers).
Registre      : modele "prevision_charge_horaire" ; l'alias "champion" passe au nouveau modele seulement s'il
                fait mieux que le champion actuel, reevalue sur le MEME jeu de test (champion / challenger).
"""
import time
from datetime import timedelta

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

import commun
from batch.features import VARIABLES
from commun import log

NOM_MODELE = "prevision_charge_horaire"
JOURS_TEST = 28
MAX_LIGNES_ENTRAINEMENT = 1_500_000
HYPERPARAMETRES = {"maxIter": 40, "maxDepth": 6, "stepSize": 0.1, "subsamplingRate": 0.8, "maxBins": 32}


def mesures(pred, colonne):
    """Erreurs foyer x heure et erreur de la charge totale du reseau par heure."""
    e = F.col("kwh") - F.col(colonne)
    m = pred.agg(F.avg(F.abs(e)).alias("mae"), F.sqrt(F.avg(e * e)).alias("rmse"),
                 (F.sum(F.abs(e)) / F.sum("kwh")).alias("wape")).first()
    reseau = (pred.groupBy("heure").agg(F.sum("kwh").alias("reel"), F.sum(colonne).alias("prevu"))
              .agg(F.avg(F.abs(F.col("reel") - F.col("prevu")) / F.col("reel")).alias("mape")).first())
    return {"mae": m["mae"], "rmse": m["rmse"], "wape": m["wape"], "mape_reseau": reseau["mape"]}


def evaluer_champion(client, test):
    try:
        version = client.get_model_version_by_alias(NOM_MODELE, "champion")
    except Exception:  # noqa: BLE001 - pas encore de champion
        return None, None
    modele = mlflow.spark.load_model(f"models:/{NOM_MODELE}@champion")
    return version.version, mesures(modele.transform(test).withColumnRenamed("prediction", "p"), "p")


def run(spark):
    f = spark.read.format("delta").load(commun.GOLD_FEATURES).dropna(subset=["kwh", *VARIABLES])
    fin = f.agg(F.max("heure")).first()[0]
    debut_test = fin - timedelta(days=JOURS_TEST)
    test = f.where(F.col("heure") > F.lit(debut_test)).persist()
    entrainement = f.where(F.col("heure") <= F.lit(debut_test))
    n_total = entrainement.count()
    fraction = min(1.0, MAX_LIGNES_ENTRAINEMENT / max(n_total, 1))
    entrainement = entrainement.sample(fraction=fraction, seed=42).persist()
    n_entr, n_test = entrainement.count(), test.count()
    log(f"entrainement : {n_entr:,} lignes (echantillon {fraction:.0%} de {n_total:,}), "
        f"test : {n_test:,} lignes (du {debut_test} au {fin})")

    client = MlflowClient()
    mlflow.set_experiment(NOM_MODELE)
    with mlflow.start_run(run_name=f"gbt_{fin:%Y%m%d}") as run_mlflow:
        mlflow.log_params({**HYPERPARAMETRES, "variables": ",".join(VARIABLES), "jours_test": JOURS_TEST,
                           "lignes_entrainement": n_entr, "lignes_test": n_test, "fin_donnees": str(fin)})
        t0 = time.time()
        pipeline = Pipeline(stages=[
            VectorAssembler(inputCols=VARIABLES, outputCol="variables"),
            GBTRegressor(featuresCol="variables", labelCol="kwh", seed=42, **HYPERPARAMETRES)])
        modele = pipeline.fit(entrainement)
        mlflow.log_metric("duree_entrainement_s", time.time() - t0)

        m_modele = mesures(modele.transform(test), "prediction")
        m_naif = mesures(test, "lag_7j")
        mlflow.log_metrics({**m_modele, **{f"{k}_naif": v for k, v in m_naif.items()}})
        importances = dict(zip(VARIABLES, [round(float(x), 4) for x in modele.stages[-1].featureImportances]))
        mlflow.log_dict(dict(sorted(importances.items(), key=lambda kv: -kv[1])), "importance_variables.json")
        log(f"modele : WAPE {m_modele['wape']:.1%}, MAPE reseau {m_modele['mape_reseau']:.1%} | "
            f"naif J-7 : WAPE {m_naif['wape']:.1%}, MAPE reseau {m_naif['mape_reseau']:.1%}")
        log(f"variables les plus utiles : {sorted(importances, key=importances.get, reverse=True)[:4]}")

        v_champion, m_champion = evaluer_champion(client, test)
        info = mlflow.spark.log_model(modele, artifact_path="modele", registered_model_name=NOM_MODELE,
                                      pip_requirements=["pyspark==4.0.0"])
    version = info.registered_model_version
    promu = m_champion is None or m_modele["wape"] < m_champion["wape"]
    if promu:
        client.set_registered_model_alias(NOM_MODELE, "champion", version)
        log(f"version {version} promue champion"
            + (f" (WAPE {m_modele['wape']:.1%} < {m_champion['wape']:.1%} de la v{v_champion})" if m_champion else ""))
    else:
        log(f"version {version} enregistree mais non promue : le champion v{v_champion} reste meilleur "
            f"(WAPE {m_champion['wape']:.1%})")
    client.set_model_version_tag(NOM_MODELE, version, "bat_le_naif", str(m_modele["wape"] < m_naif["wape"]))
    commun.enregistrer_metrique_modele(NOM_MODELE, version, promu,
                                       {**m_modele, **{f"{k}_naif": v for k, v in m_naif.items()}})
    log(f"execution MLflow {run_mlflow.info.run_id}")
    test.unpersist()
    entrainement.unpersist()
