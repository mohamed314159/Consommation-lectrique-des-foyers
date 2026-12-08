"""Silver (chemin batch) : Bronze -> Great Expectations -> quarantaine -> dedoublonnage -> pseudonymisation.

Incremental : seules les lignes arrivees en Bronze depuis le dernier passage (watermark sur ingere_le)
sont prises en compte ; les jours qu'elles touchent sont recalcules entierement (replaceWhere), ce qui
rend le job rejouable sans doublon. Le premier passage traite tout l'historique.

Sorties :
  silver.releves            detail a la demi-heure des foyers CONSENTANTS (partitionne par mois)
  silver.conso_journaliere  total par jour des foyers non consentants (pas de courbe fine)
  silver.agregat_reseau     charge du reseau par demi-heure, tous foyers, sans identifiant (anonyme)
  silver.quarantaine        lignes rejetees + motifs
"""
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F

import commun
from commun import log


def bronze_normalise(spark):
    """Les deux sources Bronze (fichiers historiques + flux CDC) remises au meme format."""
    parties = []
    if commun.table_existe(spark, commun.BRONZE_FICHIERS):
        parties.append(
            spark.read.format("delta").load(commun.BRONZE_FICHIERS)
            .select(F.trim("LCLid").alias("lclid"), F.trim("stdorToU").alias("tarif"),
                    F.to_timestamp(F.substring(F.trim("DateTime"), 1, 19)).alias("creneau"),
                    F.trim("KWH").cast("double").alias("kwh"),   # "Null" -> NULL -> quarantaine
                    "ingere_le", F.lit("fichiers").alias("origine")))
    if commun.table_existe(spark, commun.BRONZE_FLUX):
        env = F.from_json("valeur", "op string, after struct<lclid:string, tarif:string, horodatage:bigint, kwh:double>")
        parties.append(
            spark.read.format("delta").load(commun.BRONZE_FLUX)
            .select(env.alias("e"), "ingere_le").where("e.op IN ('c', 'r')")
            .select(F.trim("e.after.lclid").alias("lclid"), F.trim("e.after.tarif").alias("tarif"),
                    F.timestamp_millis("e.after.horodatage").alias("creneau"), F.col("e.after.kwh").alias("kwh"),
                    "ingere_le", F.lit("flux").alias("origine")))
    if not parties:
        return None
    tout = parties[0]
    for p in parties[1:]:
        tout = tout.unionByName(p)
    return tout


def ecrire(df, chemin, premier, j1, j2, partition="mois"):
    w = df.write.format("delta").mode("overwrite").partitionBy(partition)
    if premier or not commun.table_existe(df.sparkSession, chemin):
        w.save(chemin)
    else:
        w.option("replaceWhere", f"jour >= '{j1}' AND jour <= '{j2}'").save(chemin)


def ajouter_quarantaine(spark, quarantaine):
    """MERGE : n'ajoute que les lignes pas encore en quarantaine (un lot retraite ne cree pas de doublons)."""
    q = quarantaine.dropDuplicates(["source", "lclid", "creneau", "kwh"])
    if not commun.table_existe(spark, commun.SILVER_QUARANTAINE):
        q.write.format("delta").mode("append").save(commun.SILVER_QUARANTAINE)
        return
    cible = DeltaTable.forPath(spark, commun.SILVER_QUARANTAINE)
    schema = cible.toDF().schema
    for champ in schema.fields:            # colonnes propres au chemin rapide (recu_le) : nulles ici
        if champ.name not in q.columns:
            q = q.withColumn(champ.name, F.lit(None).cast(champ.dataType))
    q = q.select(*[c.name for c in schema.fields])
    commun.reessayer(lambda: cible.alias("t").merge(
        q.alias("n"), "t.source = n.source AND t.lclid <=> n.lclid AND t.creneau <=> n.creneau AND t.kwh <=> n.kwh")
        .whenNotMatchedInsertAll().execute())


def run(spark):
    if not commun.table_existe(spark, commun.SILVER_FOYERS):
        raise RuntimeError("Referentiel silver.foyers absent : le chemin rapide doit d'abord avoir traite le "
                           "chargement initial CDC des foyers (sinon aucun consentement ne serait connu).")
    tout = bronze_normalise(spark)
    if tout is None:
        log("Bronze vide : rien a faire")
        return
    w = commun.lire_watermark(spark, "silver_ingere_le")
    premier = w is None
    nouveaux = tout if premier else tout.where(F.col("ingere_le") > F.lit(w).cast("timestamp"))
    b = nouveaux.agg(F.max("ingere_le").alias("max_ing"), F.min(F.to_date("creneau")).alias("j1"),
                     F.max(F.to_date("creneau")).alias("j2"), F.count("*").alias("n")).first()
    if b["n"] == 0:
        log("Aucune nouvelle donnee en Bronze depuis le dernier passage")
        return
    j1, j2 = b["j1"], b["j2"]
    log(f"{b['n']:,} nouvelles lignes Bronze ({'premier passage' if premier else 'incremental'}), jours {j1} -> {j2}")
    lot = tout if premier else (tout.where(F.to_date("creneau").between(j1, j2))
                                .unionByName(nouveaux.where("creneau IS NULL")))
    lot = lot.withColumn("valide", F.expr(commun.expression_validite())).persist(StorageLevel.DISK_ONLY)
    run_id = f"silver_batch_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}"

    # --- Great Expectations a l'entree de Silver (resultats -> gouvernance.qualite_resultats)
    ok, details = commun.valider_great_expectations(lot.select("lclid", "tarif", "creneau", "kwh"),
                                                     "silver_batch", "batch", run_id)
    for d in details:
        if not d["succes"]:
            log(f"  GE : {d['expectation']} ({d['colonne']}) -> {d['nb_non_conformes']:,} ligne(s) non conforme(s)")

    # --- quarantaine
    quarantaine = (lot.where(~F.col("valide"))
                   .withColumn("motifs", F.expr(commun.expression_motifs_rejet()))
                   .withColumn("source", F.concat(F.lit("batch:"), "origine")).withColumn("lot", F.lit(run_id))
                   .drop("valide", "origine"))
    ajouter_quarantaine(spark, quarantaine)

    # --- dedoublonnage (retransmissions) + pseudonymisation + consentement
    consent = (spark.read.format("delta").load(commun.SILVER_FOYERS).select("foyer_pseudo", "consentement_courbe"))
    propres = (lot.where("valide").dropDuplicates(["lclid", "creneau"])
               .withColumn("foyer_pseudo", commun.col_pseudo(F.col("lclid")))
               .withColumn("jour", F.to_date("creneau")).withColumn("mois", F.date_format("creneau", "yyyy-MM"))
               .join(F.broadcast(consent), "foyer_pseudo", "left")
               .withColumn("consent", F.coalesce("consentement_courbe", F.lit(False)))
               .drop("lclid", "valide", "consentement_courbe")
               .persist(StorageLevel.DISK_ONLY))

    # 1. detail fin, foyers consentants seulement
    detail = (propres.where("consent").select("foyer_pseudo", "tarif", "creneau", "kwh", "jour", "mois", "ingere_le")
              .repartition("mois"))
    ecrire(detail, commun.SILVER_RELEVES, premier, j1, j2)

    # 2. foyers non consentants : un total par jour (jamais efface par un recalcul : MERGE)
    journalier = (propres.where("NOT consent").groupBy("foyer_pseudo", "jour")
                  .agg(F.sum("kwh").alias("kwh_jour"), F.count("*").alias("nb_releves")))
    if commun.table_existe(spark, commun.SILVER_JOURNALIER):
        (DeltaTable.forPath(spark, commun.SILVER_JOURNALIER).alias("t")
         .merge(journalier.alias("n"), "t.foyer_pseudo = n.foyer_pseudo AND t.jour = n.jour")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        journalier.write.format("delta").partitionBy("jour").save(commun.SILVER_JOURNALIER)

    # 3. charge du reseau par demi-heure (somme de tous les compteurs : donnee anonyme)
    agregat = (propres.groupBy("creneau").agg(F.sum("kwh").alias("kwh_total"), F.count("*").alias("nb_compteurs"))
               .withColumn("jour", F.to_date("creneau")).withColumn("mois", F.date_format("creneau", "yyyy-MM"))
               .repartition("mois"))
    ecrire(agregat, commun.SILVER_AGREGAT, premier, j1, j2)

    stats = propres.groupBy("consent").count().collect()
    nb_q = quarantaine.count()
    commun.ecrire_watermark(spark, "silver_ingere_le", b["max_ing"])
    log(f"Silver : {sum(s['count'] for s in stats):,} lignes propres "
        f"({', '.join(f'consent={s[0]}: {s[1]:,}' for s in stats)}), {nb_q:,} en quarantaine")
    propres.unpersist()
    lot.unpersist()
