"""Meteo horaire reelle de Londres : Bronze (brut) puis Silver (temperature par heure).

Source : API d'archives Open-Meteo. Si le quota de l'API est atteint, le job ne bloque pas la chaine :
le modele de prevision s'entraine alors sans la temperature (et le note dans MLflow).
"""
import json
import os
import urllib.request

from pyspark.sql import functions as F

import commun
from commun import log

URL = ("https://archive-api.open-meteo.com/v1/archive?latitude=51.5085&longitude=-0.1257"
       "&start_date=2011-11-01&end_date=2014-02-28&hourly=temperature_2m&timezone=UTC")


def run(spark):
    if not os.path.exists(commun.METEO_JSON):
        try:
            with urllib.request.urlopen(URL, timeout=120) as r:
                donnees = json.load(r)
            os.makedirs(os.path.dirname(commun.METEO_JSON), exist_ok=True)
            with open(commun.METEO_JSON, "w") as f:
                json.dump(donnees, f)
            log("Meteo telechargee depuis Open-Meteo")
        except Exception as e:  # noqa: BLE001
            log(f"Meteo toujours indisponible ({e}) : la chaine continue sans temperature")
            return
    if commun.table_existe(spark, commun.SILVER_METEO):
        log("Meteo deja chargee dans le lakehouse")
        return
    with open(commun.METEO_JSON) as f:
        donnees = json.load(f)
    h = donnees["hourly"]
    brut = spark.createDataFrame(list(zip(h["time"], h["temperature_2m"])), "heure string, temperature double")
    (brut.withColumn("ingere_le", F.current_timestamp()).withColumn("source", F.lit("api:open-meteo"))
         .write.format("delta").mode("overwrite").save(commun.BRONZE_METEO))
    silver = (spark.read.format("delta").load(commun.BRONZE_METEO)
              .select(F.to_timestamp("heure", "yyyy-MM-dd'T'HH:mm").alias("heure"), "temperature")
              .where("heure IS NOT NULL AND temperature BETWEEN -30 AND 45")
              .dropDuplicates(["heure"]))
    silver.write.format("delta").mode("overwrite").save(commun.SILVER_METEO)
    log(f"Meteo : {silver.count():,} heures en Silver")
