# Image Spark du projet : part de l'image Spark 4.0.0 du cours et ajoute
#  - les bibliotheques Java : Delta Lake 4.0.0, connecteur Kafka de Spark, pilote Postgres
#  - les bibliotheques Python : Great Expectations, MLflow, psycopg2, Faker
# Elle sert a 4 conteneurs : spark-streaming, spark-batch, simulateur, mlflow.
FROM quay.io/jupyter/pyspark-notebook:spark-4.0.0

USER root
# Bibliotheques Java copiees dans le classpath de Spark (pas de telechargement au demarrage)
RUN python - <<'EOF'
import urllib.request
base = "https://repo1.maven.org/maven2/"
jars = [
    "io/delta/delta-spark_2.13/4.0.0/delta-spark_2.13-4.0.0.jar",
    "io/delta/delta-storage/4.0.0/delta-storage-4.0.0.jar",
    "org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.0/spark-sql-kafka-0-10_2.13-4.0.0.jar",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.0/spark-token-provider-kafka-0-10_2.13-4.0.0.jar",
    "org/apache/kafka/kafka-clients/3.9.0/kafka-clients-3.9.0.jar",
    "org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar",
    "org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar",
]
for j in jars:
    dest = "/usr/local/spark/jars/" + j.rsplit("/", 1)[1]
    urllib.request.urlretrieve(base + j, dest)
    print("ajoute :", dest)
EOF
RUN mkdir -p /lake /opt/projet && chown -R ${NB_UID}:${NB_GID} /lake /opt/projet

USER ${NB_UID}
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && pip install --no-cache-dir --no-deps delta-spark==4.0.0

# pyspark (fourni par Spark lui-meme) et le code du projet importables partout
ENV PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.9-src.zip:/opt/projet \
    PYSPARK_PYTHON=python \
    TZ=UTC
WORKDIR /opt/projet
