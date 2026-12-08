"""Couche de service : publication des tables Gold dans Postgres (base entrepot, schema serving).

Superset (analyse) et Grafana (supervision) lisent ces tables avec le compte lecteur_bi (lecture seule).
Seules des donnees AGREGEES sont publiees : aucune courbe individuelle, aucune liste de foyers (RGPD).
Les vues v_conso_lambda et v_reel_vs_prevu fusionnent A LA LECTURE la vue batch (jusqu'au watermark) et la
table temps reel alimentee en continu par le chemin rapide : c'est la couche de service de l'architecture Lambda.
"""
from datetime import datetime, timezone

from pyspark.sql import functions as F

import commun
from commun import log

VUE_LAMBDA = """
CREATE OR REPLACE VIEW serving.v_conso_lambda AS
WITH wm AS (SELECT max(watermark) AS w FROM serving.etat_plateforme)
SELECT b.heure, b.kwh_total, b.nb_compteurs, b.kwh_par_foyer, 'batch'::text AS source
FROM serving.conso_horaire_batch b, wm
WHERE b.heure <= wm.w
UNION ALL
SELECT date_trunc('hour', t.creneau) AS heure, sum(t.kwh_total), avg(t.nb_releves),
       sum(t.kwh_total) / nullif(avg(t.nb_releves), 0), 'temps_reel'::text
FROM monitoring.conso_temps_reel t, wm
WHERE t.creneau > wm.w
GROUP BY 1
HAVING count(*) = 2;                       -- heures completes seulement (2 demi-heures recues)
"""

VUE_PREVU = """
CREATE OR REPLACE VIEW serving.v_reel_vs_prevu AS
SELECT p.heure, p.kwh_prevu_reseau AS kwh_prevu, l.kwh_total AS kwh_reel, l.source,
       100 * (l.kwh_total - p.kwh_prevu_reseau) / nullif(p.kwh_prevu_reseau, 0) AS ecart_pct,
       p.modele, p.genere_le
FROM serving.previsions_reseau p
LEFT JOIN serving.v_conso_lambda l USING (heure);
"""


def publier(df, table):
    commun.ecrire_pg(df, table)
    log(f"  {table} : {df.count():,} ligne(s)")


def run(spark):
    def lire(chemin):
        return spark.read.format("delta").load(chemin)

    def existe(chemin):
        return commun.table_existe(spark, chemin)

    log("publication vers Postgres (base entrepot, schema serving)")
    publier(lire(commun.GOLD_CONSO_HORAIRE).select("heure", "kwh_total", "nb_compteurs", "kwh_par_foyer"),
            "serving.conso_horaire_batch")
    if existe(commun.GOLD_CUBE):
        publier(lire(commun.GOLD_CUBE), "serving.cube_conso")
    if existe(commun.GOLD_SEGMENTS):
        foyers = lire(commun.SILVER_FOYERS).select("foyer_pseudo", "tarif")
        publier(lire(commun.GOLD_SEGMENTS).join(foyers, "foyer_pseudo", "left")
                .groupBy("segment_nom", "tarif")
                .agg(F.count("*").alias("nb_foyers"), F.avg("conso_moy_jour_kwh").alias("conso_moy_jour_kwh"),
                     (F.avg("part_pointe") * 100).alias("part_pointe_17h_21h_pct")),
                "serving.segments")
        publier(lire(commun.GOLD_PROFILS_SEGMENTS), "serving.profils_segments")
    if existe(commun.GOLD_PREVISIONS_RESEAU):
        publier(lire(commun.GOLD_PREVISIONS_RESEAU), "serving.previsions_reseau")

    # consommation journaliere du reseau et temperature moyenne du jour
    jour = (lire(commun.SILVER_AGREGAT)
            .groupBy("jour").agg(F.sum("kwh_total").alias("kwh_total"),
                                 F.sum(F.col("kwh_total") / F.col("nb_compteurs")).alias("kwh_moyen_foyer"),
                                 F.avg("nb_compteurs").alias("nb_compteurs")))
    if existe(commun.SILVER_METEO):
        meteo = (lire(commun.SILVER_METEO).groupBy(F.to_date("heure").alias("jour"))
                 .agg(F.avg("temperature").alias("temperature_moy")))
        jour = jour.join(meteo, "jour", "left")
    publier(jour.withColumn("type_jour", F.when(F.dayofweek("jour").isin(1, 7), "week-end").otherwise("semaine")),
            "serving.conso_journaliere_meteo")

    # qualite : lignes mises en quarantaine par motif et par mois
    if existe(commun.SILVER_QUARANTAINE):
        q = (lire(commun.SILVER_QUARANTAINE)
             .withColumn("motif", F.explode(F.split("motifs", ",")))
             .groupBy("source", "motif", F.date_format("creneau", "yyyy-MM").alias("mois"))
             .agg(F.count("*").alias("nb_lignes")))
        publier(q, "serving.qualite_quarantaine")

    # etat de la plateforme (une ligne) : watermark Lambda, foyers, consentements, effacements
    f = lire(commun.SILVER_FOYERS).agg(F.count("*").alias("n"),
                                        F.sum(F.col("consentement_courbe").cast("int")).alias("c")).first()
    effaces = (lire(commun.SILVER_EFFACEMENTS).where("statut = 'traite'").count()
               if existe(commun.SILVER_EFFACEMENTS) else 0)
    watermark = lire(commun.SILVER_AGREGAT).agg(F.max("creneau")).first()[0]
    etat = spark.createDataFrame(
        [(watermark, datetime.now(timezone.utc).replace(tzinfo=None), int(f["n"]), int(f["c"] or 0), effaces)],
        "watermark timestamp, publie_le timestamp, nb_foyers long, nb_foyers_consentants long, nb_effacements long")
    publier(etat, "serving.etat_plateforme")

    with commun.pg_entrepot() as cx, cx.cursor() as cur:
        cur.execute(VUE_LAMBDA)
        if existe(commun.GOLD_PREVISIONS_RESEAU):
            cur.execute(VUE_PREVU)
    log("vues Lambda serving.v_conso_lambda et serving.v_reel_vs_prevu a jour")
