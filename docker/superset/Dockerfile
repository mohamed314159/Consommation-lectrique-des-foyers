# Superset 4.1.2 + pilote Postgres (absent de l'image officielle)
FROM apache/superset:4.1.2
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
COPY superset_config.py /app/pythonpath/superset_config.py
USER superset
