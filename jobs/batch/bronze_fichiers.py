"""Bronze : charge les fichiers CSV de l'export historique du SI, sans aucune transformation.

Lecture en flux "availableNow" : le checkpoint memorise les fichiers deja lus, donc un nouveau fichier
depose dans data/landing/historique est charge au prochain passage, et les anciens ne sont jamais relus.
"""
from pyspark.sql import functions as F

import commun
from commun import log

SCHEMA_BRUT = "LCLid string, stdorToU string, DateTime string, KWH string"  # tout en texte : rien n'est perdu


def run(spark):
    flux = (spark.readStream.schema(SCHEMA_BRUT).option("header", True).csv(commun.LANDING_HISTORIQUE)
            .withColumn("source_fichier", F.col("_metadata.file_name"))
            .withColumn("ingere_le", F.current_timestamp())
            .withColumn("source", F.lit("fichier:export_historique")))
    requete = (flux.writeStream.format("delta")
               .option("checkpointLocation", f"{commun.CHECKPOINTS}/bronze_fichiers")
               .trigger(availableNow=True)
               .start(commun.BRONZE_FICHIERS))
    requete.awaitTermination()
    nouvelles = sum(p.get("numInputRows", 0) for p in requete.recentProgress)
    log(f"Bronze fichiers : {nouvelles:,} nouvelles lignes chargees")
