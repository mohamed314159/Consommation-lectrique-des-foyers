"""Gold : charge horaire du reseau (vue batch) et profil habituel de chaque foyer consentant.

gold.conso_horaire : kWh par heure pour l'ensemble du reseau, nombre de compteurs, kWh moyen par foyer
gold.profil_foyer  : pour chaque foyer consentant, moyenne et ecart-type de sa consommation par
                     (type de jour, demi-heure) sur sa derniere annee -> seuil des alertes temps reel
"""
from pyspark.sql import functions as F

import commun
from commun import log


def run(spark):
    agregat = spark.read.format("delta").load(commun.SILVER_AGREGAT)
    horaire = (agregat.groupBy(F.date_trunc("hour", "creneau").alias("heure"))
               .agg(F.sum("kwh_total").alias("kwh_total"), F.avg("nb_compteurs").alias("nb_compteurs"),
                    F.count("*").alias("nb_demi_heures"))
               .where("nb_demi_heures = 2")                       # heures completes seulement
               .withColumn("kwh_par_foyer", F.col("kwh_total") / F.col("nb_compteurs"))
               .withColumn("source", F.lit("batch")).drop("nb_demi_heures"))
    horaire.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(commun.GOLD_CONSO_HORAIRE)
    log(f"gold.conso_horaire : {horaire.count():,} heures")

    detail = spark.read.format("delta").load(commun.SILVER_RELEVES)
    dernier_jour = detail.agg(F.max("jour")).first()[0]
    profil = (detail.where(F.col("jour") > F.date_sub(F.lit(dernier_jour), 365))
              .withColumn("type_jour", F.when(F.dayofweek("creneau").isin(1, 7), "weekend").otherwise("semaine"))
              .withColumn("creneau_jour", F.hour("creneau") * 2 + (F.minute("creneau") >= 30).cast("int"))
              .groupBy("foyer_pseudo", "type_jour", "creneau_jour")
              .agg(F.avg("kwh").alias("kwh_moyen"),
                   F.coalesce(F.stddev("kwh"), F.lit(0.0)).alias("kwh_ecart_type"),
                   F.count("*").alias("nb_mesures")))
    profil.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(commun.GOLD_PROFIL)
    log(f"gold.profil_foyer : {profil.select('foyer_pseudo').distinct().count():,} foyers profiles")
