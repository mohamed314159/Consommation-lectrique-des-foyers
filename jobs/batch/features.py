"""Gold : variables explicatives de la prevision horaire de consommation (foyers consentants).

Une ligne = un foyer x une heure. Cible : kWh consommes dans l'heure.
Variables : calendrier (heure, jour, mois, week-end, jour ferie anglais), tarif, temperature reelle,
consommation de la meme heure 7 et 14 jours avant, moyenne de la meme heure sur les 4 semaines precedentes.
Les decalages sont calcules par une fenetre "en temps" (rangeBetween sur les secondes) et non "en lignes" :
une heure manquante dans l'historique donne une valeur nulle au lieu de decaler toute la serie.
"""
from datetime import timedelta

from pyspark.sql import Window
from pyspark.sql import functions as F

import commun
from commun import log

# jours feries d'Angleterre et du pays de Galles couverts par les donnees (source : gov.uk/bank-holidays)
FERIES_UK = ["2011-12-26", "2011-12-27",
             "2012-01-02", "2012-04-06", "2012-04-09", "2012-05-07", "2012-06-04", "2012-06-05",
             "2012-08-27", "2012-12-25", "2012-12-26",
             "2013-01-01", "2013-03-29", "2013-04-01", "2013-05-06", "2013-05-27", "2013-08-26",
             "2013-12-25", "2013-12-26",
             "2014-01-01", "2014-04-18", "2014-04-21", "2014-05-05", "2014-05-26"]
VARIABLES = ["heure_jour", "jour_semaine", "mois_annee", "weekend", "ferie", "tarif_tou",
             "temperature", "lag_7j", "lag_14j", "moy_4sem"]
TEMPERATURE_DEFAUT = 11.0   # moyenne annuelle a Londres, si la meteo manque pour une heure
JOURS_CONSERVES = 365


def dernier_jour(spark):
    return spark.read.format("delta").load(commun.SILVER_RELEVES).agg(F.max("jour")).first()[0]


def conso_horaire_foyers(spark, depuis):
    """kWh par foyer consentant et par heure complete (2 demi-heures mesurees), a partir du jour `depuis`."""
    return (spark.read.format("delta").load(commun.SILVER_RELEVES)
            .where(F.col("mois") >= depuis.strftime("%Y-%m")).where(F.col("jour") >= F.lit(depuis))
            .groupBy("foyer_pseudo", "tarif", F.date_trunc("hour", "creneau").alias("heure"))
            .agg(F.sum("kwh").alias("kwh"), F.count("*").alias("n"))
            .where("n = 2").drop("n"))


def ajouter_variables(spark, horaire):
    """horaire : foyer_pseudo, tarif, heure, kwh (kwh nul pour les heures a prevoir)."""
    w = Window.partitionBy("foyer_pseudo").orderBy(F.col("heure").cast("long"))

    def il_y_a(jours):
        s = jours * 86400
        return F.max("kwh").over(w.rangeBetween(-s, -s))   # la meme heure, n jours plus tot

    lags = [il_y_a(7 * k) for k in (1, 2, 3, 4)]
    somme = sum(F.coalesce(l, F.lit(0.0)) for l in lags)
    nombre = sum(l.isNotNull().cast("int") for l in lags)
    df = (horaire
          .withColumn("lag_7j", lags[0]).withColumn("lag_14j", lags[1])
          .withColumn("moy_4sem", F.when(nombre > 0, somme / nombre))
          .withColumn("heure_jour", F.hour("heure"))
          .withColumn("jour_semaine", (F.dayofweek("heure") + 5) % 7 + 1)       # 1 = lundi
          .withColumn("mois_annee", F.month("heure"))
          .withColumn("weekend", (F.col("jour_semaine") >= 6).cast("int"))
          .withColumn("ferie", F.date_format("heure", "yyyy-MM-dd").isin(FERIES_UK).cast("int"))
          .withColumn("tarif_tou", (F.col("tarif") == "ToU").cast("int")))
    if commun.table_existe(spark, commun.SILVER_METEO):
        meteo = spark.read.format("delta").load(commun.SILVER_METEO)
        df = df.join(F.broadcast(meteo), "heure", "left")
    else:
        log("ATTENTION : pas de meteo, temperature remplacee par la moyenne annuelle")
        df = df.withColumn("temperature", F.lit(None).cast("double"))
    return df.withColumn("temperature", F.coalesce("temperature", F.lit(TEMPERATURE_DEFAUT)))


def run(spark):
    fin = dernier_jour(spark)
    # 28 jours de plus que la periode conservee, pour calculer les decalages des premieres semaines
    recent = conso_horaire_foyers(spark, fin - timedelta(days=JOURS_CONSERVES + 28))
    features = (ajouter_variables(spark, recent)
                .where(F.col("heure") >= F.lit(fin - timedelta(days=JOURS_CONSERVES)))
                .where("lag_7j IS NOT NULL AND lag_14j IS NOT NULL")
                .withColumn("mois", F.date_format("heure", "yyyy-MM"))
                .select("foyer_pseudo", "heure", "mois", "kwh", *VARIABLES))
    (features.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .partitionBy("mois").save(commun.GOLD_FEATURES))
    t = spark.read.format("delta").load(commun.GOLD_FEATURES)
    r = t.agg(F.count("*").alias("n"), F.countDistinct("foyer_pseudo").alias("f"),
              F.min("heure").alias("a"), F.max("heure").alias("b")).first()
    log(f"gold.features_prevision : {r['n']:,} lignes, {r['f']} foyers, du {r['a']} au {r['b']}")
