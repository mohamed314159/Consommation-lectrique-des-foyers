"""Telecharge le jeu de donnees reel (environ 800 Mo) avant le premier lancement de la plateforme.

    python scripts/telecharger_donnees.py

Source : "SmartMeter Energy Consumption Data in London Households", London Datastore (Greater London Authority,
UK Power Networks, projet Low Carbon London), licence UK Open Government Licence v2.0.
https://data.london.gov.uk/dataset/smartmeter-energy-use-data-in-london-households
Le fichier contient 168 CSV ; le service d'initialisation n'en extrait que NB_FICHIERS (fichier .env).
La meteo (API Open-Meteo) est telechargee par la plateforme elle-meme (service init, puis job batch meteo).
"""
import os
import sys
import urllib.request
import zipfile

URL = ("https://data.london.gov.uk/download/vqm0d/04feba67-f1a3-4563-98d0-f3071e3d56d1/"
       "Partitioned%20LCL%20Data.zip")
RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CIBLE = os.path.join(RACINE, "data", "raw", "Partitioned_LCL_Data.zip")


def progression(blocs, taille_bloc, total):
    fait = blocs * taille_bloc
    if total > 0:
        sys.stdout.write(f"\r  {fait / 1e6:,.0f} / {total / 1e6:,.0f} Mo ({min(fait / total, 1):.0%})")
        sys.stdout.flush()


def main():
    if os.path.exists(CIBLE) and zipfile.is_zipfile(CIBLE):
        print(f"Deja present : {CIBLE}")
        return
    os.makedirs(os.path.dirname(CIBLE), exist_ok=True)
    temporaire = CIBLE + ".partiel"
    print(f"Telechargement de {URL}\n  vers {CIBLE}")
    urllib.request.urlretrieve(URL, temporaire, progression)
    print()
    with zipfile.ZipFile(temporaire) as z:
        csv = [n for n in z.namelist() if n.lower().endswith(".csv")]
        if z.testzip() is not None or not csv:
            raise SystemExit("Archive corrompue ou vide : relancer le script")
    os.replace(temporaire, CIBLE)
    print(f"OK : {len(csv)} fichiers CSV dans l'archive")


if __name__ == "__main__":
    main()
