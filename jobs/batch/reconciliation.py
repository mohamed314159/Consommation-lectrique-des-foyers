"""Architecture Lambda : reconciliation de la couche batch (exacte) et de la couche temps reel (rapide).

1. watermark batch = derniere demi-heure couverte par silver.agregat_reseau (calcule par le batch)
2. sur les demi-heures couvertes par les deux couches, comparaison des charges -> journal de reconciliation
   (ecarts attendus : doublons arrives dans deux micro-batchs differents, effacements RGPD, retards)
3. vue de service gold.vue_conso_horaire : batch jusqu'au watermark, temps reel au-dela
4. purge des increments temps reel de plus de 7 jours avant le watermark : le batch fait foi
"""
from datetime import datetime, timedelta, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

import commun
from commun import log

JOURS_GARDES_TEMPS_REEL = 7


def horaire(df, kwh, nb, source):
    return (df.groupBy(F.date_trunc("hour", "creneau").alias("heure"))
            .agg(F.sum(kwh).alias("kwh_total"), F.avg(nb).alias("nb_compteurs"), F.count("*").alias("nb_demi_heures"))
            .withColumn("kwh_par_foyer", F.col("kwh_total") / F.col("nb_compteurs"))
            .withColumn("heure_complete", F.col("nb_demi_heures") == 2)
            .withColumn("source", F.lit(source)).drop("nb_demi_heures"))


def run(spark):
    batch = spark.read.format("delta").load(commun.SILVER_AGREGAT)
    watermark = batch.agg(F.max("creneau")).first()[0]
    commun.ecrire_watermark(spark, "lambda_batch_creneau", watermark)
    log(f"watermark batch : {watermark}")

    if commun.table_existe(spark, commun.SILVER_AGREGAT_FLUX):
        vitesse = (spark.read.format("delta").load(commun.SILVER_AGREGAT_FLUX)
                   .groupBy("creneau").agg(F.sum("kwh").alias("kwh"), F.sum("nb_compteurs").alias("nb_compteurs")))
    else:
        vitesse = spark.createDataFrame([], "creneau timestamp, kwh double, nb_compteurs long")
    vitesse = vitesse.persist()

    # --- 2. comparaison sur la periode commune
    commun_ = (batch.select("creneau", F.col("kwh_total").alias("kwh_batch"), F.col("nb_compteurs").alias("nb_batch"))
               .join(vitesse.withColumnRenamed("kwh", "kwh_tr").withColumnRenamed("nb_compteurs", "nb_tr"), "creneau"))
    e = F.abs(F.col("kwh_tr") - F.col("kwh_batch")) / F.col("kwh_batch")
    s = commun_.agg(F.count("*").alias("n"), F.min("creneau").alias("debut"), F.max("creneau").alias("fin"),
                    F.sum("kwh_batch").alias("kb"), F.sum("kwh_tr").alias("kt"),
                    F.avg(e).alias("ecart_moy"), F.max(e).alias("ecart_max"),
                    F.sum(F.col("nb_tr") - F.col("nb_batch")).alias("releves_en_trop")).first()
    ligne = {"execute_le": datetime.now(timezone.utc).replace(tzinfo=None), "watermark": watermark,
             "nb_creneaux_compares": s["n"], "debut": s["debut"], "fin": s["fin"],
             "kwh_batch": round(float(s["kb"] or 0), 1), "kwh_temps_reel": round(float(s["kt"] or 0), 1),
             "ecart_moyen_pct": round(float((s["ecart_moy"] or 0) * 100), 2),
             "ecart_max_pct": round(float((s["ecart_max"] or 0) * 100), 2),
             "releves_en_trop_temps_reel": int(s["releves_en_trop"] or 0)}
    journal = spark.createDataFrame([ligne], "execute_le timestamp, watermark timestamp, nb_creneaux_compares long, "
                                             "debut timestamp, fin timestamp, kwh_batch double, kwh_temps_reel double, "
                                             "ecart_moyen_pct double, ecart_max_pct double, releves_en_trop_temps_reel long")
    journal.write.format("delta").mode("append").save(commun.GOLD_RECONCILIATION)
    commun.ecrire_pg(journal, "monitoring.reconciliation", mode="append")
    if s["n"]:
        log(f"{s['n']:,} demi-heures couvertes par les deux couches ({s['debut']} -> {s['fin']}) : "
            f"batch {s['kb']:,.1f} kWh, temps reel {s['kt']:,.1f} kWh, ecart moyen {ligne['ecart_moyen_pct']:.2f} %, "
            f"max {ligne['ecart_max_pct']:.2f} %, releves temps reel - batch = "
            f"{ligne['releves_en_trop_temps_reel']:+,} (negatif : releves manques par le temps reel)")
    else:
        log("aucune periode commune entre batch et temps reel")

    # --- 3. vue de service : batch jusqu'au watermark, temps reel ensuite
    vue = (spark.read.format("delta").load(commun.GOLD_CONSO_HORAIRE)
           .withColumn("heure_complete", F.lit(True))
           .select("heure", "kwh_total", "nb_compteurs", "kwh_par_foyer", "heure_complete", "source")
           .unionByName(horaire(vitesse.where(F.col("creneau") > F.lit(watermark)), "kwh", "nb_compteurs",
                                "temps_reel")))
    vue.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(commun.GOLD_VUE)
    r = (spark.read.format("delta").load(commun.GOLD_VUE).groupBy("source").count().collect())
    log("gold.vue_conso_horaire : " + ", ".join(f"{x['count']:,} heures {x['source']}" for x in r))

    # --- 4. purge du temps reel deja couvert par le batch
    if commun.table_existe(spark, commun.SILVER_AGREGAT_FLUX):
        limite = watermark - timedelta(days=JOURS_GARDES_TEMPS_REEL)
        t = DeltaTable.forPath(spark, commun.SILVER_AGREGAT_FLUX)
        commun.reessayer(lambda: t.delete(F.col("creneau") < F.lit(limite)))
        h = t.history(1).first()
        n = int(h["operationMetrics"].get("numDeletedRows", 0) or 0) if h["operation"] == "DELETE" else 0
        log(f"purge temps reel avant {limite} : {n:,} increment(s) supprime(s)")
    vitesse.unpersist()
