"""Gold : cube analytique Spark SQL (requete dans jobs/sql/cube_conso.sql), publie ensuite pour Superset."""
from pyspark.sql import functions as F

import commun
from commun import log


def run(spark):
    spark.read.format("delta").load(commun.SILVER_RELEVES).createOrReplaceTempView("silver_releves")
    if commun.table_existe(spark, commun.GOLD_SEGMENTS):
        spark.read.format("delta").load(commun.GOLD_SEGMENTS).createOrReplaceTempView("gold_segments")
    else:
        spark.createDataFrame([], "foyer_pseudo string, segment_nom string").createOrReplaceTempView("gold_segments")
    with open("/opt/projet/jobs/sql/cube_conso.sql") as f:
        requete = f.read()
    cube = spark.sql(requete)
    cube.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(commun.GOLD_CUBE)
    n = spark.read.format("delta").load(commun.GOLD_CUBE)
    log(f"gold.cube_conso : {n.count():,} cellules, "
        f"{n.select('niveau').distinct().count()} niveaux d'agregation (2^5 = 32 attendus)")
    total = n.where(F.col("niveau") == 31).first()
    log(f"  total general : {total['kwh_total']:,.0f} kWh sur {total['nb_releves']:,} releves")
