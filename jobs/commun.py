"""Module commun a tous les jobs Spark du projet (batch et streaming).

Contient : la session Spark + Delta Lake, les chemins du lakehouse (medaillon),
les regles de qualite (source unique pour Great Expectations ET la quarantaine),
la pseudonymisation RGPD et les acces a Postgres.
"""
import os
import threading
import time
from datetime import datetime, timezone

# ============================================================================
# Chemins du lakehouse (volume Docker "lake") et des donnees d'entree
# ============================================================================
LAKE = "/lake"
DATA = "/data"

# Zones d'entree (fichiers)
RAW_ZIP = f"{DATA}/raw/Partitioned_LCL_Data.zip"
RAW_CSV = f"{DATA}/raw/lcl"                          # CSV extraits du ZIP
LANDING_HISTORIQUE = f"{DATA}/landing/historique"    # "export historique" du SI (< 2014)
STAGING_FLUX = f"{DATA}/staging/flux"                # releves 2014 rejoues par le simulateur
STAGING_FOYERS = f"{DATA}/staging/foyers"            # liste des foyers du sous-ensemble
METEO_JSON = f"{DATA}/meteo/londres_horaire.json"    # meteo horaire reelle (Open-Meteo)

# Bronze : donnees brutes telles que recues + horodatage d'ingestion + source
BRONZE_FICHIERS = f"{LAKE}/bronze/releves_fichiers"
BRONZE_FLUX = f"{LAKE}/bronze/releves_flux"
BRONZE_FOYERS = f"{LAKE}/bronze/foyers_cdc"
BRONZE_METEO = f"{LAKE}/bronze/meteo"

# Silver : nettoye, type, dedoublonne, conforme (RGPD)
SILVER_RELEVES = f"{LAKE}/silver/releves"                   # detail 30 min, foyers consentants (batch)
SILVER_RELEVES_FLUX = f"{LAKE}/silver/releves_flux"         # idem, chemin rapide
SILVER_JOURNALIER = f"{LAKE}/silver/conso_journaliere"      # foyers non consentants : total par jour
SILVER_AGREGAT = f"{LAKE}/silver/agregat_reseau"            # charge du reseau par demi-heure (anonyme)
SILVER_AGREGAT_FLUX = f"{LAKE}/silver/agregat_reseau_flux"  # increments du chemin rapide
SILVER_FOYERS = f"{LAKE}/silver/foyers"                     # referentiel foyers, sans identite
SILVER_QUARANTAINE = f"{LAKE}/silver/quarantaine"           # lignes rejetees par la qualite
SILVER_EFFACEMENTS = f"{LAKE}/silver/demandes_effacement"   # retraits de consentement (CDC)
SILVER_METEO = f"{LAKE}/silver/meteo_horaire"

# Gold : tables metier (cube, features ML, indicateurs, vue reconciliee)
GOLD_CONSO_HORAIRE = f"{LAKE}/gold/conso_horaire"       # vue batch
GOLD_VUE = f"{LAKE}/gold/vue_conso_horaire"             # vue de service reconciliee (Lambda)
GOLD_RECONCILIATION = f"{LAKE}/gold/journal_reconciliation"
GOLD_CUBE = f"{LAKE}/gold/cube_conso"
GOLD_PROFIL = f"{LAKE}/gold/profil_foyer"
GOLD_SEGMENTS = f"{LAKE}/gold/segments_foyers"
GOLD_PROFILS_SEGMENTS = f"{LAKE}/gold/profils_segments"
GOLD_FEATURES = f"{LAKE}/gold/features_prevision"
GOLD_PREVISIONS = f"{LAKE}/gold/previsions"                 # par foyer consentant et par heure
GOLD_PREVISIONS_RESEAU = f"{LAKE}/gold/previsions_reseau"   # charge prevue du reseau par heure
GOLD_ALERTES = f"{LAKE}/gold/alertes"

META_WATERMARKS = f"{LAKE}/meta/watermarks"
CHECKPOINTS = f"{LAKE}/_checkpoints"

# Le flux temps reel commence ici : avant = historique (fichiers), apres = rejoue en direct
DEBUT_FLUX = "2014-01-01 00:00:00"

# ============================================================================
# Session Spark
# ============================================================================
def spark_session(nom, memoire_driver="1g", partitions=16, **options):
    from pyspark.sql import SparkSession
    builder = SparkSession.builder
    for cle, valeur in options.items():
        builder = builder.config(cle.replace("_", "."), valeur)
    spark = (
        builder.appName(nom)
        .config("spark.driver.memory", memoire_driver)  # pris en compte si lance via `python`
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.sql.adaptive.enabled", "true")
        # Donnees reelles imparfaites ("Null" en texte...) : une conversion impossible donne NULL (envoye en
        # quarantaine par les regles de qualite) au lieu d'arreter le job (mode ANSI, actif par defaut en Spark 4)
        .config("spark.sql.ansi.enabled", "false")
        # Effacement RGPD : autorise VACUUM immediat (sinon 7 jours de retention imposes)
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        # Memoire limitee (1 Go de tas partage entre streaming et batch) : les ecrivains Parquet gardent chacun un
        # "row group" en memoire avant de l'ecrire. 32 Mo au lieu de 128 Mo, et 30 % du tas au plus pour l'ensemble.
        .config("spark.hadoop.parquet.block.size", str(32 * 1024 * 1024))
        .config("spark.hadoop.parquet.memory.pool.ratio", "0.3")
        # Moteur qui tourne des jours : l'interface Spark garde par defaut 1 000 requetes SQL (avec leurs plans
        # Delta, tres longs), 1 000 jobs et 100 000 taches en memoire. Chaque micro-batch et chaque controle
        # Great Expectations en ajoute : on ne garde que l'historique recent.
        .config("spark.sql.ui.retainedExecutions", "50")
        .config("spark.sql.maxPlanStringLength", "20000")
        .config("spark.ui.retainedJobs", "100")
        .config("spark.ui.retainedStages", "100")
        .config("spark.ui.retainedTasks", "5000")
        .config("spark.ui.dagGraph.retainedRootRDDs", "100")
        .config("spark.sql.streaming.ui.retainedQueries", "10")
        .config("spark.sql.streaming.ui.retainedProgressUpdates", "50")
        .config("spark.sql.streaming.numRecentProgressUpdates", "20")
        .config("spark.cleaner.periodicGC.interval", "5min")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def reessayer(operation, essais=6, pause_s=5):
    """Rejoue une operation Delta en conflit avec une ecriture concurrente.

    Delta utilise un controle de concurrence optimiste : un MERGE ou un DELETE du batch sur une table ou le
    chemin rapide ajoute des lignes au meme moment peut etre refuse (ConcurrentAppendException). On rejoue.
    """
    for i in range(1, essais + 1):
        try:
            return operation()
        except Exception as e:  # noqa: BLE001
            if "concurrent" not in (type(e).__name__ + str(e)[:500]).lower() or i == essais:
                raise
            log(f"  conflit avec une ecriture concurrente du chemin rapide, nouvel essai ({i}/{essais - 1})")
            time.sleep(pause_s)


def table_existe(spark, chemin):
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, chemin)


_local = threading.local()  # journal propre au job batch qui s'execute dans ce thread


def log(msg):
    ligne = f"[{datetime.now(timezone.utc):%H:%M:%S}] {msg}"
    print(ligne, flush=True)
    journal = getattr(_local, "journal", None)
    if journal is not None:
        journal.append(ligne)


def attacher_journal(liste):
    """Les appels a log() de ce thread seront aussi ajoutes a `liste` (lue par Airflow)."""
    _local.journal = liste


# ============================================================================
# RGPD : pseudonymisation (empreinte SHA-256 salee, non reversible sans le sel)
# ============================================================================
SEL = os.environ.get("PSEUDO_SEL", "sel_par_defaut")


def col_pseudo(colonne):
    """Expression Spark : identifiant de compteur -> pseudonyme 'F' + 15 caracteres hexadecimaux."""
    from pyspark.sql import functions as F
    return F.concat(F.lit("F"), F.substring(F.sha2(F.concat(F.lit(SEL), colonne), 256), 1, 15))


def pseudo_py(lclid):
    import hashlib
    return "F" + hashlib.sha256((SEL + lclid).encode()).hexdigest()[:15]


# ============================================================================
# Qualite : regles des releves a l'entree de Silver
# Chaque regle = (nom, condition SQL de validite d'une ligne, expectation Great Expectations)
# ============================================================================
KWH_MAX = 10.0  # plus de 10 kWh en 30 min (20 kW en continu) est physiquement improbable pour un foyer


def regles_releves():
    import great_expectations as gx
    E = gx.expectations
    return [
        ("compteur_renseigne", "lclid IS NOT NULL",
         E.ExpectColumnValuesToNotBeNull(column="lclid")),
        ("format_compteur", "lclid RLIKE '^MAC[0-9]{6}$'",
         E.ExpectColumnValuesToMatchRegex(column="lclid", regex=r"^MAC[0-9]{6}$")),
        ("horodatage_renseigne", "creneau IS NOT NULL",
         E.ExpectColumnValuesToNotBeNull(column="creneau")),
        ("periode_du_projet", "creneau >= '2011-11-01' AND creneau < '2014-03-01'",
         E.ExpectColumnValuesToBeBetween(column="creneau", min_value=datetime(2011, 11, 1),
                                         max_value=datetime(2014, 3, 1))),
        ("mesure_renseignee", "kwh IS NOT NULL",
         E.ExpectColumnValuesToNotBeNull(column="kwh")),
        ("mesure_plausible", f"kwh >= 0 AND kwh <= {KWH_MAX}",
         E.ExpectColumnValuesToBeBetween(column="kwh", min_value=0, max_value=KWH_MAX)),
        ("tarif_connu", "tarif IN ('Std', 'ToU')",
         E.ExpectColumnValuesToBeInSet(column="tarif", value_set=["Std", "ToU"])),
    ]


def expression_validite():
    """Condition SQL vraie si la ligne respecte toutes les regles (NULL compte comme faux)."""
    return " AND ".join(f"coalesce(({cond}), false)" for _, cond, _ in regles_releves())


def expression_motifs_rejet():
    """Expression SQL : liste des regles non respectees, separees par des virgules."""
    parties = [f"CASE WHEN NOT coalesce(({cond}), false) THEN '{nom}' END" for nom, cond, _ in regles_releves()]
    return f"concat_ws(',', {', '.join(parties)})"


def valider_great_expectations(df, nom_lot, source, run_id=None):
    """Valide un DataFrame Spark avec Great Expectations ; enregistre le resume dans Postgres.

    Renvoie (succes_global, liste de dicts par expectation).
    """
    import great_expectations as gx
    contexte = gx.get_context(mode="ephemeral")
    try:  # pas de barres de progression dans les journaux des jobs
        from great_expectations.data_context.types.base import ProgressBarsConfig
        contexte.variables.progress_bars = ProgressBarsConfig(globally=False)
    except Exception:  # noqa: BLE001
        pass
    ds = contexte.data_sources.add_spark(name="spark")
    actif = ds.add_dataframe_asset(name=nom_lot)
    lot = actif.add_batch_definition_whole_dataframe("lot")
    suite = contexte.suites.add(gx.ExpectationSuite(name="releves_entree_silver"))
    for _, _, exp in regles_releves():
        suite.add_expectation(exp)
    validation = contexte.validation_definitions.add(
        gx.ValidationDefinition(name=f"validation_{nom_lot}", data=lot, suite=suite))
    resultat = validation.run(batch_parameters={"dataframe": df})
    lignes = []
    for r in resultat.results:
        cfg = r.expectation_config
        res = r.result or {}
        lignes.append({
            "expectation": cfg.type,
            "colonne": cfg.kwargs.get("column"),
            "succes": bool(r.success),
            "nb_lignes": res.get("element_count"),
            "nb_non_conformes": res.get("unexpected_count"),
            "pct_non_conformes": res.get("unexpected_percent"),
        })
    enregistrer_qualite(source, run_id or nom_lot, bool(resultat.success), lignes)
    return bool(resultat.success), lignes


# ============================================================================
# Postgres (base "entrepot" : couche de service, monitoring, gouvernance)
# ============================================================================
PG_HOTE = "postgres"
JDBC_ENTREPOT = f"jdbc:postgresql://{PG_HOTE}:5432/entrepot"


def props_jdbc():
    return {"user": "spark_etl", "password": os.environ["SPARK_ETL_PASSWORD"],
            "driver": "org.postgresql.Driver"}


def pg_entrepot():
    import psycopg2
    return psycopg2.connect(host=PG_HOTE, dbname="entrepot", user="spark_etl",
                            password=os.environ["SPARK_ETL_PASSWORD"])


def pg_si():
    import psycopg2
    return psycopg2.connect(host=PG_HOTE, dbname="si_energie", user="si_app",
                            password=os.environ["SI_APP_PASSWORD"])


def attendre_postgres(fonction=pg_entrepot, essais=60):
    for i in range(essais):
        try:
            fonction().close()
            return
        except Exception as e:  # noqa: BLE001
            log(f"Postgres pas encore pret ({e.__class__.__name__}), nouvel essai...")
            time.sleep(3)
    raise RuntimeError("Postgres injoignable")


def enregistrer_qualite(source, run_id, succes, lignes):
    with pg_entrepot() as cx, cx.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS gouvernance.qualite_resultats (
            source text, run_id text, controle_le timestamptz DEFAULT now(), succes_global boolean,
            expectation text, colonne text, succes boolean, nb_lignes bigint,
            nb_non_conformes bigint, pct_non_conformes double precision)""")
        for l in lignes:
            cur.execute("""INSERT INTO gouvernance.qualite_resultats
                (source, run_id, succes_global, expectation, colonne, succes, nb_lignes, nb_non_conformes, pct_non_conformes)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (source, str(run_id), succes, l["expectation"], l["colonne"], l["succes"],
                         l["nb_lignes"], l["nb_non_conformes"], l["pct_non_conformes"]))


def enregistrer_metrique_modele(modele, version, champion, metriques):
    """Historique des entrainements (copie de MLflow lisible par Grafana / Superset)."""
    with pg_entrepot() as cx, cx.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS gouvernance.modeles_historique (
            modele text, version text, entraine_le timestamptz DEFAULT now(), champion boolean,
            metrique text, valeur double precision)""")
        for nom, valeur in metriques.items():
            cur.execute("""INSERT INTO gouvernance.modeles_historique (modele, version, champion, metrique, valeur)
                VALUES (%s,%s,%s,%s,%s)""", (modele, str(version), champion, nom, float(valeur)))


def ecrire_pg(df, table, mode="overwrite"):
    """Publie un DataFrame Spark dans Postgres (truncate : garde la table et ses droits)."""
    (df.write.mode(mode).option("truncate", "true")
       .jdbc(JDBC_ENTREPOT, table, properties=props_jdbc()))


# ============================================================================
# Watermarks (ou en est le traitement batch) : table Delta cle/valeur
# ============================================================================
def lire_watermark(spark, cle, defaut=None):
    if not table_existe(spark, META_WATERMARKS):
        return defaut
    r = spark.read.format("delta").load(META_WATERMARKS).where(f"cle = '{cle}'").collect()
    return r[0]["valeur"] if r else defaut


def ecrire_watermark(spark, cle, valeur):
    from delta.tables import DeltaTable
    nouveau = spark.createDataFrame([(cle, str(valeur), datetime.now(timezone.utc).replace(tzinfo=None))],
                                    "cle string, valeur string, maj_le timestamp")
    if not table_existe(spark, META_WATERMARKS):
        nouveau.write.format("delta").save(META_WATERMARKS)
        return
    (DeltaTable.forPath(spark, META_WATERMARKS).alias("t")
     .merge(nouveau.alias("n"), "t.cle = n.cle")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
