"""Prevision des 7 prochains jours (168 heures) avec le modele "champion" du registre MLflow.

gold.previsions        : kWh prevus par foyer consentant et par heure
gold.previsions_reseau : charge prevue du reseau par heure = somme des foyers prevus, extrapolee au nombre total
                         de compteurs actifs (les foyers non consentants ne sont connus qu'en agregat)
La temperature des heures futures est la temperature reellement observee (archive Open-Meteo) : elle joue le
role d'une prevision meteo parfaite, ce qui rend la prevision un peu optimiste (limite documentee).
"""
from datetime import datetime, timedelta, timezone

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F

import commun
from batch.entrainement import NOM_MODELE
from batch.features import ajouter_variables, conso_horaire_foyers, dernier_jour
from commun import log

HORIZON_H = 168


def run(spark):
    fin_jour = dernier_jour(spark)
    historique = conso_horaire_foyers(spark, fin_jour - timedelta(days=35)).persist()
    t = historique.agg(F.max("heure")).first()[0]                    # derniere heure mesuree
    actifs = (historique.where(F.col("heure") > F.lit(t - timedelta(days=7)))
              .select("foyer_pseudo", "tarif").distinct())
    heures = spark.range(1, HORIZON_H + 1).select(
        F.timestamp_seconds(F.lit(t).cast("long") + F.col("id") * 3600).alias("heure"))
    futur = actifs.crossJoin(heures).withColumn("kwh", F.lit(None).cast("double"))
    grille = (ajouter_variables(spark, historique.unionByName(futur)).where(F.col("heure") > F.lit(t))
              # un trou dans l'historique d'un foyer laisse un decalage vide : on le complete
              .withColumn("lag_7j", F.coalesce("lag_7j", "moy_4sem", F.lit(0.0)))
              .withColumn("lag_14j", F.coalesce("lag_14j", "moy_4sem", F.lit(0.0)))
              .withColumn("moy_4sem", F.coalesce("moy_4sem", "lag_7j")))

    version = MlflowClient().get_model_version_by_alias(NOM_MODELE, "champion").version
    modele = mlflow.spark.load_model(f"models:/{NOM_MODELE}@champion")
    genere_le = datetime.now(timezone.utc).replace(tzinfo=None)
    previsions = (modele.transform(grille)
                  .select("foyer_pseudo", "heure",
                          F.greatest(F.col("prediction"), F.lit(0.0)).alias("kwh_prevu"),
                          ((F.col("heure").cast("long") - F.lit(t).cast("long")) / 3600).cast("int").alias("horizon_h"),
                          F.lit(f"{NOM_MODELE} v{version}").alias("modele"),
                          F.lit(genere_le).alias("genere_le")))
    previsions.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(commun.GOLD_PREVISIONS)
    p = spark.read.format("delta").load(commun.GOLD_PREVISIONS)

    # nombre de compteurs du reseau (tous foyers) sur la derniere journee connue, pour extrapoler
    agregat = spark.read.format("delta").load(commun.SILVER_AGREGAT).where(F.col("jour") == F.lit(fin_jour))
    nb_reseau = agregat.agg(F.avg("nb_compteurs")).first()[0] or 0
    reseau = (p.groupBy("heure").agg(F.sum("kwh_prevu").alias("kwh_prevu_foyers"),
                                     F.count("*").alias("nb_foyers_prevus"))
              .withColumn("nb_compteurs_reseau", F.lit(float(nb_reseau)))
              .withColumn("kwh_prevu_reseau",
                          F.col("kwh_prevu_foyers") * F.col("nb_compteurs_reseau") / F.col("nb_foyers_prevus"))
              .withColumn("modele", F.lit(f"{NOM_MODELE} v{version}")).withColumn("genere_le", F.lit(genere_le)))
    reseau.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(commun.GOLD_PREVISIONS_RESEAU)
    historique.unpersist()
    log(f"{p.count():,} previsions (foyers x heures) du {t + timedelta(hours=1)} au {t + timedelta(hours=HORIZON_H)}, "
        f"modele {NOM_MODELE} v{version}, extrapolation a {nb_reseau:.0f} compteurs")
