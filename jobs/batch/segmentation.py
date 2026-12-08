"""MLlib + MLflow : segmentation des foyers consentants selon la FORME de leur journee de consommation.

Variables : part de la consommation journaliere a chaque heure (24 valeurs, sur la derniere annee).
Modele    : KMeans, k teste de 3 a 6 (une execution MLflow imbriquee par k), k retenu = meilleure silhouette.
Usage     : cibler les offres heures creuses (foyers a fort pic du soir), analyses Superset par segment.
Seuls les foyers consentants sont segmentes : le profilage individuel exige le consentement (RGPD).
"""
from datetime import datetime, timezone

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import Window
from pyspark.sql import functions as F

import commun
from commun import log

NOM_MODELE = "segmentation_foyers"
HEURES = [f"h{h:02d}" for h in range(24)]


def nommer(centres):
    """Nomme chaque segment d'apres la forme de SA journee type (part x 24 : 1 = journee parfaitement plate)."""
    noms, pris = {}, set()
    for i, c in enumerate(centres):
        p = [float(x) * 24 for x in c]
        pic = max(range(24), key=lambda h: p[h])

        def moyenne(debut, fin):
            return sum(p[debut:fin + 1]) / (fin - debut + 1)

        nuit, matin, journee, soir = moyenne(0, 5), moyenne(6, 9), moyenne(10, 16), moyenne(17, 22)
        if nuit > 1.3:
            nom = "Consommation nocturne"      # ex. chauffage a accumulation (tarif de nuit Economy 7)
        elif soir - journee > 0.35:
            nom = "Pic du soir"
        elif matin > 1.2 and matin >= journee:
            nom = "Pic du matin"
        elif journee >= 1.05:
            nom = "Presence en journee"
        else:
            nom = "Profil plat"
        if nom in pris:
            nom = f"{nom} (pic a {pic} h)"
        pris.add(nom)
        noms[i] = nom
    return noms


def run(spark):
    detail = spark.read.format("delta").load(commun.SILVER_RELEVES)
    dernier = detail.agg(F.max("jour")).first()[0]
    annee = detail.where(F.col("jour") > F.date_sub(F.lit(dernier), 365))
    # kWh moyens par demi-heure a chaque heure de la journee, puis part de l'heure dans la journee type.
    # Tout est calcule en format long (une ligne par foyer et par heure) AVANT le pivot. Un dropna() sur
    # 24 colonnes suivi de 24 renommages fait exploser l'optimiseur de Spark (propagation de contraintes :
    # 2^24 variantes de la meme contrainte) : on pivote directement sur les etiquettes h00..h23 et on garde
    # les foyers dont les 24 heures sont connues.
    par_heure = (annee.groupBy("foyer_pseudo", F.hour("creneau").alias("h")).agg(F.avg("kwh").alias("kwh"))
                 .withColumn("etiquette", F.format_string("h%02d", "h"))
                 .withColumn("total", F.sum("kwh").over(Window.partitionBy("foyer_pseudo")))
                 .withColumn("nb_heures", F.count("*").over(Window.partitionBy("foyer_pseudo")))
                 .where("total > 0 AND nb_heures = 24")
                 .withColumn("part", F.col("kwh") / F.col("total")))
    foyers = (annee.groupBy("foyer_pseudo").agg(F.countDistinct("jour").alias("nb_jours"))
              .join(par_heure.groupBy("foyer_pseudo").agg((F.sum("kwh") * 2).alias("conso_moy_jour_kwh")),
                    "foyer_pseudo")
              .where("nb_jours >= 60").drop("nb_jours"))
    donnees = (par_heure.groupBy("foyer_pseudo").pivot("etiquette", HEURES).agg(F.first("part"))
               .join(foyers, "foyer_pseudo")
               .localCheckpoint())            # ~800 lignes : on fige le resultat et on coupe le plan
    assembleur = VectorAssembler(inputCols=HEURES, outputCol="variables")
    jeu = assembleur.transform(donnees).persist()
    n = jeu.count()
    log(f"{n} foyers consentants avec au moins 60 jours de mesures")

    mlflow.set_experiment(NOM_MODELE)
    evaluateur = ClusteringEvaluator(featuresCol="variables")
    meilleur = None
    with mlflow.start_run(run_name=f"kmeans_{datetime.now(timezone.utc):%Y%m%d_%H%M}"):
        for k in (3, 4, 5, 6):
            with mlflow.start_run(run_name=f"k={k}", nested=True):
                modele = KMeans(k=k, seed=42, maxIter=50, featuresCol="variables").fit(jeu)
                sil = evaluateur.evaluate(modele.transform(jeu))
                mlflow.log_param("k", k)
                mlflow.log_metric("silhouette", sil)
                log(f"  KMeans k={k} : silhouette {sil:.3f}")
                if meilleur is None or sil > meilleur[1]:
                    meilleur = (k, sil, modele)
        k, sil, modele = meilleur
        noms = nommer(modele.clusterCenters())
        mlflow.log_params({"k_retenu": k, "nb_foyers": n, "periode_jours": 365,
                           "variables": "part de la consommation journaliere par heure (24)"})
        mlflow.log_metric("silhouette", sil)
        mlflow.log_dict({noms[i]: [round(float(v), 4) for v in c] for i, c in enumerate(modele.clusterCenters())},
                        "centres_des_segments.json")
        info = mlflow.spark.log_model(PipelineModel(stages=[assembleur, modele]), artifact_path="modele",
                                      registered_model_name=NOM_MODELE, pip_requirements=["pyspark==4.0.0"])
    MlflowClient().set_registered_model_alias(NOM_MODELE, "champion", info.registered_model_version)
    log(f"k retenu = {k} (silhouette {sil:.3f}) ; modele {NOM_MODELE} v{info.registered_model_version} = champion")

    correspondance = spark.createDataFrame(list(noms.items()), "segment_id int, segment_nom string")
    segments = (modele.transform(jeu).withColumn("segment_id", F.col("prediction").cast("int"))
                .join(correspondance, "segment_id")
                .withColumn("part_pointe", F.col("h17") + F.col("h18") + F.col("h19") + F.col("h20"))
                .select("foyer_pseudo", "segment_id", "segment_nom", "conso_moy_jour_kwh", "part_pointe",
                        *HEURES))
    segments.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(commun.GOLD_SEGMENTS)
    profils = (segments.groupBy("segment_nom").agg(*[F.avg(h).alias(h) for h in HEURES])
               .select("segment_nom", F.explode(F.array(*[F.struct(F.lit(int(h[1:])).alias("heure"),
                                                                    F.col(h).alias("part_moyenne"))
                                                          for h in HEURES])).alias("p"))
               .select("segment_nom", "p.heure", "p.part_moyenne"))
    profils.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(commun.GOLD_PROFILS_SEGMENTS)
    commun.enregistrer_metrique_modele(NOM_MODELE, info.registered_model_version, True,
                                       {"silhouette": sil, "k": k, "nb_foyers": n})
    for r in segments.groupBy("segment_nom").count().collect():
        log(f"  segment '{r['segment_nom']}' : {r['count']} foyers")
    jeu.unpersist()
