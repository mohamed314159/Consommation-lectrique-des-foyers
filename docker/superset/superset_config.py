# Configuration Superset du projet (lue au demarrage via /app/pythonpath)
import os

# Base interne de Superset (utilisateurs, graphiques, dashboards)
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@postgres:5432/superset"
)
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Interface en francais
BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Francais"}, "en": {"flag": "us", "name": "English"}}

# Deploiement local : pas d'en-tetes HTTPS stricts
TALISMAN_ENABLED = False
FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True}
ROW_LIMIT = 50000
