"""RGPD : traite les retraits de consentement a la courbe de charge (captes en CDC par le chemin rapide).

Pour chaque foyer concerne :
 1. conserve ses totaux JOURNALIERS (comme l'index quotidien d'un distributeur, sans consentement requis) ;
 2. supprime son detail a la demi-heure dans Bronze, Silver et Gold, et ses alertes ;
 3. VACUUM : les fichiers Parquet qui contenaient ces lignes sont physiquement effaces ;
 4. inscrit l'operation au registre des effacements (gouvernance).
Applique aussi la duree de conservation des messages CDC bruts du fichier clients (identites) : 30 jours.
"""
import json

from delta.tables import DeltaTable
from pyspark.sql import functions as F

import commun
from commun import log

RETENTION_CDC_JOURS = 30


def supprimer(spark, chemin, condition):
    if not commun.table_existe(spark, chemin):
        return 0
    table = DeltaTable.forPath(spark, chemin)
    commun.reessayer(lambda: table.delete(condition))   # le chemin rapide ecrit peut-etre en meme temps
    metriques = table.history(1).select("operation", "operationMetrics").first()
    if metriques["operation"] != "DELETE":
        return 0
    return int(metriques["operationMetrics"].get("numDeletedRows", 0) or 0)


def vacuum(spark, chemin, heures):
    if commun.table_existe(spark, chemin):
        DeltaTable.forPath(spark, chemin).vacuum(heures)


def run(spark):
    # Duree de conservation des messages CDC bruts du CRM (ils contiennent nom, e-mail, telephone)
    n = supprimer(spark, commun.BRONZE_FOYERS,
                  F.col("ingere_le") < F.expr(f"current_timestamp() - INTERVAL {RETENTION_CDC_JOURS} DAYS"))
    log(f"Retention {RETENTION_CDC_JOURS} j des messages CDC bruts : {n} ligne(s) supprimee(s)")

    if not commun.table_existe(spark, commun.SILVER_EFFACEMENTS):
        log("Aucune demande d'effacement")
        return
    demandes = (spark.read.format("delta").load(commun.SILVER_EFFACEMENTS).where("statut = 'a_traiter'")
                .groupBy("foyer_pseudo").agg(F.min("demande_le").alias("demande_le")).collect())
    if not demandes:
        log("Aucune demande d'effacement en attente")
        return
    pseudos = [d["foyer_pseudo"] for d in demandes]
    cible = F.col("foyer_pseudo").isin(pseudos)
    log(f"{len(pseudos)} demande(s) d'effacement a traiter")

    # 1. totaux journaliers conserves
    detail = None
    for chemin in (commun.SILVER_RELEVES, commun.SILVER_RELEVES_FLUX):
        if commun.table_existe(spark, chemin):
            d = spark.read.format("delta").load(chemin).where(cible).select("foyer_pseudo", "jour", "creneau", "kwh")
            detail = d if detail is None else detail.unionByName(d)
    if detail is not None:
        jours = (detail.dropDuplicates(["foyer_pseudo", "creneau"]).groupBy("foyer_pseudo", "jour")
                 .agg(F.sum("kwh").alias("kwh_jour"), F.count("*").alias("nb_releves")))
        if commun.table_existe(spark, commun.SILVER_JOURNALIER):
            (DeltaTable.forPath(spark, commun.SILVER_JOURNALIER).alias("t")
             .merge(jours.alias("n"), "t.foyer_pseudo = n.foyer_pseudo AND t.jour = n.jour")
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        else:
            jours.write.format("delta").partitionBy("jour").save(commun.SILVER_JOURNALIER)

    # 2. suppression du detail a la demi-heure, couche par couche
    pseudo_brut_fichier = commun.col_pseudo(F.trim(F.col("LCLid")))
    pseudo_brut_flux = commun.col_pseudo(F.trim(F.get_json_object("valeur", "$.after.lclid")))
    supprimees = {
        "bronze.releves_fichiers": supprimer(spark, commun.BRONZE_FICHIERS, pseudo_brut_fichier.isin(pseudos)),
        "bronze.releves_flux": supprimer(spark, commun.BRONZE_FLUX, pseudo_brut_flux.isin(pseudos)),
        "silver.releves": supprimer(spark, commun.SILVER_RELEVES, cible),
        "silver.releves_flux": supprimer(spark, commun.SILVER_RELEVES_FLUX, cible),
        "gold.profil_foyer": supprimer(spark, commun.GOLD_PROFIL, cible),
        "gold.segments_foyers": supprimer(spark, commun.GOLD_SEGMENTS, cible),
        "gold.alertes": supprimer(spark, commun.GOLD_ALERTES, cible),
        "gold.features_prevision": supprimer(spark, commun.GOLD_FEATURES, cible),
        "gold.previsions": supprimer(spark, commun.GOLD_PREVISIONS, cible),
        # la quarantaine garde l'identifiant brut (pour corriger a la source) : effacee elle aussi
        "silver.quarantaine": supprimer(spark, commun.SILVER_QUARANTAINE,
                                        commun.col_pseudo(F.trim(F.col("lclid"))).isin(pseudos)),
    }
    for t, n in supprimees.items():
        log(f"  {t} : {n:,} ligne(s) supprimee(s)")

    # 3. effacement physique. Tables ecrites seulement par le batch : tout de suite.
    #    Tables ecrites aussi par le streaming : apres 1 h (un VACUUM immediat pourrait casser une ecriture en cours).
    for chemin in (commun.BRONZE_FICHIERS, commun.SILVER_RELEVES, commun.GOLD_PROFIL, commun.GOLD_SEGMENTS,
                   commun.BRONZE_FOYERS, commun.GOLD_FEATURES, commun.GOLD_PREVISIONS):
        vacuum(spark, chemin, 0)
    for chemin in (commun.BRONZE_FLUX, commun.SILVER_RELEVES_FLUX, commun.GOLD_ALERTES, commun.SILVER_QUARANTAINE):
        vacuum(spark, chemin, 1)

    # 4. registre des effacements + statut des demandes + alertes Grafana
    with commun.pg_entrepot() as cx, cx.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS gouvernance.registre_effacements (
            foyer_pseudo text, demande_le timestamp, traite_le timestamptz DEFAULT now(),
            lignes_supprimees jsonb, motif text)""")
        for d in demandes:
            cur.execute("""INSERT INTO gouvernance.registre_effacements (foyer_pseudo, demande_le, lignes_supprimees, motif)
                           VALUES (%s, %s, %s, 'retrait du consentement a la courbe de charge')""",
                        (d["foyer_pseudo"], d["demande_le"], json.dumps(supprimees)))
        cur.execute("DELETE FROM monitoring.alertes WHERE foyer_pseudo = ANY(%s)", (pseudos,))
    (DeltaTable.forPath(spark, commun.SILVER_EFFACEMENTS)
     .update(condition=cible & (F.col("statut") == "a_traiter"),
             set={"statut": F.lit("traite")}))
    log(f"{len(pseudos)} foyer(s) efface(s) et inscrit(s) au registre")
