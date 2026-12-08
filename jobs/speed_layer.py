"""CHEMIN RAPIDE (speed layer) - Spark Structured Streaming, tourne en continu.

Flux 1  Kafka si.public.releves (CDC Debezium de la table releves du SI) :
        Bronze (brut) -> Great Expectations -> Silver (detail consentant + agregat reseau anonyme)
        -> alertes de surconsommation -> indicateurs temps reel dans Postgres (Grafana)
Flux 2  Kafka si.public.foyers (CDC du fichier clients) :
        Bronze (brut) -> Silver foyers (sans identite) -> demandes d'effacement (retrait de consentement)
"""
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

import commun
from commun import log

KAFKA = "kafka:9092"
spark = None  # fournie par le moteur Spark partage (jobs/moteur.py)

# ---------------------------------------------------------------- schemas des messages Debezium
RELEVE = T.StructType([
    T.StructField("id", T.LongType()), T.StructField("lclid", T.StringType()),
    T.StructField("tarif", T.StringType()), T.StructField("horodatage", T.LongType()),
    T.StructField("kwh", T.DoubleType()), T.StructField("recu_le", T.LongType())])
FOYER = T.StructType([
    T.StructField("lclid", T.StringType()), T.StructField("tarif", T.StringType()),
    T.StructField("nom", T.StringType()), T.StructField("prenom", T.StringType()),
    T.StructField("email", T.StringType()), T.StructField("telephone", T.StringType()),
    T.StructField("adresse", T.StringType()), T.StructField("code_postal", T.StringType()),
    T.StructField("date_debut_contrat", T.IntegerType()),
    T.StructField("consentement_courbe", T.BooleanType()), T.StructField("date_maj", T.LongType())])


def enveloppe(schema):
    return T.StructType([T.StructField("before", schema), T.StructField("after", schema),
                         T.StructField("op", T.StringType()), T.StructField("ts_ms", T.LongType())])


def lire_kafka(topic):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", 60000)
            .load())


def vers_bronze(df, source):
    """Bronze : message tel que recu (cle, valeur JSON brute, position Kafka) + ingestion + source."""
    return df.select(F.col("key").cast("string").alias("cle"), F.col("value").cast("string").alias("valeur"),
                     "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"),
                     F.current_timestamp().alias("ingere_le"), F.lit(source).alias("source"))


def ajouter_delta(df, chemin, app, batch_id, partition=None):
    """Ajout idempotent : si Spark rejoue le meme lot apres une panne, Delta ignore la 2e ecriture."""
    w = (df.write.format("delta").mode("append")
         .option("txnAppId", app).option("txnVersion", batch_id).option("mergeSchema", "true"))
    if partition:
        w = w.partitionBy(partition)
    w.save(chemin)


# ============================================================================ flux 1 : releves
def traiter_releves(lot, batch_id):
    t0 = time.time()
    lot.persist()
    if lot.isEmpty():
        lot.unpersist()
        return
    bronze = vers_bronze(lot, "debezium:si.public.releves")
    ajouter_delta(bronze, commun.BRONZE_FLUX, "bronze_releves", batch_id)

    env = F.from_json(F.col("value").cast("string"), enveloppe(RELEVE))
    lus = (lot.select(env.alias("e"), F.current_timestamp().alias("ingere_le"))
              .where("e.op IN ('c', 'r')")
              .select(F.trim("e.after.lclid").alias("lclid"), F.trim("e.after.tarif").alias("tarif"),
                      F.timestamp_millis("e.after.horodatage").alias("creneau"),
                      F.col("e.after.kwh").alias("kwh"),
                      F.timestamp_millis("e.after.recu_le").alias("recu_le"), "ingere_le")
              .withColumn("valide", F.expr(commun.expression_validite()))
              .persist())
    nb = lus.count()

    # --- Great Expectations a l'entree de Silver + quarantaine des lignes non conformes
    commun.valider_great_expectations(lus.drop("valide"), f"flux_lot_{batch_id}", "flux", run_id=batch_id)
    quarantaine = (lus.where(~F.col("valide"))
                   .withColumn("motifs", F.expr(commun.expression_motifs_rejet()))
                   .withColumn("source", F.lit("flux")).withColumn("lot", F.lit(str(batch_id)))
                   .drop("valide"))
    nb_quarantaine = quarantaine.count()
    if nb_quarantaine:
        ajouter_delta(quarantaine, commun.SILVER_QUARANTAINE, "quarantaine_flux", batch_id)

    # --- dedoublonnage dans le lot, pseudonymisation, consentement
    valides = lus.where("valide").dropDuplicates(["lclid", "creneau"])
    nb_doublons = lus.where("valide").count() - valides.count()
    valides = (valides.withColumn("foyer_pseudo", commun.col_pseudo(F.col("lclid"))).drop("lclid", "valide")
               .withColumn("jour", F.to_date("creneau")))
    if commun.table_existe(spark, commun.SILVER_FOYERS):
        consent = spark.read.format("delta").load(commun.SILVER_FOYERS).select("foyer_pseudo", "consentement_courbe")
    else:
        consent = spark.createDataFrame([], "foyer_pseudo string, consentement_courbe boolean")
    # Par defaut (foyer inconnu) : PAS de detail conserve (protection des donnees des la conception)
    valides = (valides.join(consent, "foyer_pseudo", "left")
               .withColumn("consent", F.coalesce("consentement_courbe", F.lit(False))).drop("consentement_courbe"))

    detail = valides.where("consent").drop("consent")
    if commun.table_existe(spark, commun.SILVER_RELEVES_FLUX):
        bornes = detail.agg(F.min("jour"), F.max("jour")).first()
        if bornes[0] is not None:
            existants = (spark.read.format("delta").load(commun.SILVER_RELEVES_FLUX)
                         .where(F.col("jour").between(bornes[0], bornes[1])).select("foyer_pseudo", "creneau"))
            detail = detail.join(existants, ["foyer_pseudo", "creneau"], "left_anti")
    detail = detail.persist()
    detail.count()          # materialise le cache AVANT toute ecriture (l'anti-jointure depend de la table cible)

    # --- charge du reseau (anonyme) : nouvelles mesures consentantes + mesures non consentantes
    sans_consent = valides.where(~F.col("consent")).drop("consent")
    nb_sans_consent = sans_consent.count()
    increments = (detail.select("creneau", "kwh").unionByName(sans_consent.select("creneau", "kwh"))
                  .groupBy("creneau").agg(F.sum("kwh").alias("kwh"), F.count("*").alias("nb_compteurs"))
                  .withColumn("lot", F.lit(batch_id)).withColumn("traite_le", F.current_timestamp()))
    # Ordre des ecritures : increments PUIS detail. Si Spark rejoue le lot apres une panne entre les deux, l'ecriture
    # des increments deja faite est ignoree (meme txnVersion) et le detail, pas encore ecrit, est recalcule a
    # l'identique. Dans l'ordre inverse, l'anti-jointure retirerait les lignes du lot : increments perdus.
    ajouter_delta(increments, commun.SILVER_AGREGAT_FLUX, "silver_agregat_flux", batch_id)

    # --- alertes de surconsommation (profil habituel calcule par le batch)
    alertes = []
    if commun.table_existe(spark, commun.GOLD_PROFIL):
        profil = spark.read.format("delta").load(commun.GOLD_PROFIL)
        cand = (detail.withColumn("type_jour", F.when(F.dayofweek("creneau").isin(1, 7), "weekend").otherwise("semaine"))
                .withColumn("creneau_jour", F.hour("creneau") * 2 + (F.minute("creneau") >= 30).cast("int"))
                .join(profil, ["foyer_pseudo", "type_jour", "creneau_jour"])
                .where("kwh > kwh_moyen + 4 * kwh_ecart_type AND kwh > 1.0")
                .select("foyer_pseudo", "creneau", "kwh", F.col("kwh_moyen").alias("kwh_attendu"),
                        ((F.col("kwh") - F.col("kwh_moyen")) / F.greatest(F.col("kwh_ecart_type"), F.lit(0.01)))
                        .alias("ecart_sigma")))
        alertes = cand.collect()
        if alertes:
            ajouter_delta(cand.withColumn("detectee_le", F.current_timestamp()), commun.GOLD_ALERTES,
                          "gold_alertes", batch_id)
    ajouter_delta(detail, commun.SILVER_RELEVES_FLUX, "silver_releves_flux", batch_id, partition="jour")

    # --- Postgres : indicateurs temps reel pour Grafana
    creneaux = [r["creneau"] for r in increments.select("creneau").distinct().collect()]
    totaux = []
    if creneaux:
        totaux = (spark.read.format("delta").load(commun.SILVER_AGREGAT_FLUX)
                  .where(F.col("creneau").isin(creneaux))
                  .groupBy("creneau").agg(F.sum("kwh").alias("kwh"), F.sum("nb_compteurs").alias("nb"))
                  .collect())
    latence = lus.agg(F.avg(F.col("ingere_le").cast("double") - F.col("recu_le").cast("double"))).first()[0]
    max_creneau = lus.agg(F.max("creneau")).first()[0]
    with commun.pg_entrepot() as cx, cx.cursor() as cur:
        for r in totaux:
            cur.execute("""INSERT INTO monitoring.conso_temps_reel (creneau, kwh_total, nb_releves, maj_le)
                           VALUES (%s, %s, %s, now())
                           ON CONFLICT (creneau) DO UPDATE SET kwh_total = EXCLUDED.kwh_total,
                               nb_releves = EXCLUDED.nb_releves, maj_le = now()""",
                        (r["creneau"], r["kwh"], r["nb"]))
        for a in alertes:
            cur.execute("""INSERT INTO monitoring.alertes (foyer_pseudo, creneau, kwh, kwh_attendu, ecart_sigma)
                           VALUES (%s, %s, %s, %s, %s)""",
                        (a["foyer_pseudo"], a["creneau"], a["kwh"], a["kwh_attendu"], a["ecart_sigma"]))
        cur.execute("""INSERT INTO monitoring.flux_microbatch (requete, batch_id, nb_lignes, nb_valides, nb_quarantaine,
                           nb_doublons, nb_sans_consentement, latence_moy_s, max_creneau, duree_s)
                       VALUES ('releves', %s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING""",
                    (batch_id, nb, nb - nb_quarantaine, nb_quarantaine, nb_doublons, nb_sans_consent,
                     latence, max_creneau, time.time() - t0))
    log(f"releves lot {batch_id} : {nb} lignes, {nb_quarantaine} en quarantaine, {nb_doublons} doublons, "
        f"{nb_sans_consent} sans consentement, {len(alertes)} alertes, {time.time() - t0:.1f} s")
    for df in (detail, lus, lot):
        df.unpersist()


# ============================================================================ flux 2 : foyers (CDC du CRM)
CHAMPS = ["tarif", "nom", "prenom", "email", "telephone", "adresse", "code_postal", "consentement_courbe"]


def traiter_foyers(lot, batch_id):
    lot.persist()
    if lot.isEmpty():
        lot.unpersist()
        return
    ajouter_delta(vers_bronze(lot, "debezium:si.public.foyers"), commun.BRONZE_FOYERS, "bronze_foyers", batch_id)
    ev = (lot.select(F.from_json(F.col("value").cast("string"), enveloppe(FOYER)).alias("e"))
             .where("e.after IS NOT NULL").select("e.*"))
    # Silver : seulement ce qui est necessaire a l'analyse (minimisation) - aucune identite
    dernier = Window.partitionBy("after.lclid").orderBy(F.col("ts_ms").desc())
    foyers = (ev.withColumn("rang", F.row_number().over(dernier)).where("rang = 1")
              .select(commun.col_pseudo(F.col("after.lclid")).alias("foyer_pseudo"),
                      F.col("after.tarif").alias("tarif"),
                      F.col("after.consentement_courbe").alias("consentement_courbe"),
                      F.expr("date_add(DATE'1970-01-01', after.date_debut_contrat)").alias("date_debut_contrat"),
                      F.timestamp_millis("after.date_maj").alias("date_maj"),
                      F.current_timestamp().alias("maj_cdc_le")))
    if commun.table_existe(spark, commun.SILVER_FOYERS):
        (DeltaTable.forPath(spark, commun.SILVER_FOYERS).alias("t")
         .merge(foyers.alias("n"), "t.foyer_pseudo = n.foyer_pseudo")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        foyers.write.format("delta").save(commun.SILVER_FOYERS)

    # Retrait de consentement -> demande d'effacement (traitee par le job batch rgpd_effacement)
    retraits = (ev.where("op = 'u' AND before.consentement_courbe = true AND after.consentement_courbe = false")
                .select(commun.col_pseudo(F.col("after.lclid")).alias("foyer_pseudo"),
                        F.timestamp_millis("ts_ms").alias("demande_le"), F.lit("a_traiter").alias("statut")))
    if not retraits.isEmpty():
        ajouter_delta(retraits, commun.SILVER_EFFACEMENTS, "silver_effacements", batch_id)

    # Journal des evenements CDC (noms des champs modifies seulement, jamais les valeurs personnelles)
    lignes = ev.select("op", "before", "after").collect()
    with commun.pg_entrepot() as cx, cx.cursor() as cur:
        snapshot = [l for l in lignes if l["op"] == "r"]
        if snapshot:
            cur.execute("""INSERT INTO monitoring.evenements_cdc (operation, foyer_pseudo, champ_modifie, detail)
                           VALUES ('snapshot', NULL, NULL, %s)""", (f"chargement initial : {len(snapshot)} foyers",))
        for l in lignes:
            if l["op"] not in ("c", "u", "d"):
                continue
            av, ap = l["before"], l["after"]
            champs = [c for c in CHAMPS if av is None or av[c] != ap[c]]
            detail = "retrait du consentement" if (av and av["consentement_courbe"] and not ap["consentement_courbe"]) else ""
            cur.execute("""INSERT INTO monitoring.evenements_cdc (operation, foyer_pseudo, champ_modifie, detail)
                           VALUES (%s, %s, %s, %s)""",
                        ({"c": "creation", "u": "mise a jour", "d": "suppression"}[l["op"]],
                         commun.pseudo_py(ap["lclid"]), ",".join(champs), detail))
    log(f"foyers lot {batch_id} : {len(lignes)} evenements CDC, {retraits.count()} retrait(s) de consentement")
    lot.unpersist()


# ============================================================================ demarrage
def demarrer(session):
    """Lance les 2 requetes de streaming dans la session du moteur partage (pool FAIR 'speed')."""
    global spark
    spark = session
    commun.attendre_postgres()
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "speed")
    q_foyers = (lire_kafka("si.public.foyers").writeStream.foreachBatch(traiter_foyers)
                .option("checkpointLocation", f"{commun.CHECKPOINTS}/speed_foyers")
                .trigger(processingTime="10 seconds").queryName("cdc_foyers").start())
    q_releves = (lire_kafka("si.public.releves").writeStream.foreachBatch(traiter_releves)
                 .option("checkpointLocation", f"{commun.CHECKPOINTS}/speed_releves")
                 .trigger(processingTime="15 seconds").queryName("cdc_releves").start())
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", None)
    log("Chemin rapide demarre : requetes cdc_foyers et cdc_releves")
    return [q_foyers, q_releves]
