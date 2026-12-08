"""Catalogue de metadonnees de la plateforme.

Description METIER (gouvernance/catalogue.yml : couche, source, frequence, sensibilite RGPD, retention, lignage)
+ metadonnees TECHNIQUES lues dans chaque table Delta (schema reel, partitions, lignes, taille, version)
-> Postgres, base entrepot : gouvernance.catalogue_tables, gouvernance.catalogue_colonnes, gouvernance.lignage.
Le journal signale les colonnes presentes dans les donnees mais non documentees.
"""
import re

import yaml
from delta.tables import DeltaTable

import commun
from commun import log

CATALOGUE_YML = "/opt/projet/gouvernance/catalogue.yml"

DDL = """
CREATE TABLE IF NOT EXISTS gouvernance.catalogue_tables (
    nom text PRIMARY KEY, couche text, chemin text, description text, source text, mise_a_jour text,
    sensibilite text, retention text, proprietaire text, existe boolean, nb_lignes bigint, taille_mo double precision,
    nb_fichiers bigint, version_delta bigint, derniere_modification timestamp, colonnes_partition text,
    catalogue_le timestamptz DEFAULT now());
CREATE TABLE IF NOT EXISTS gouvernance.catalogue_colonnes (
    table_nom text, colonne text, type text, description text, donnee_personnelle boolean, partition boolean,
    documentee boolean, PRIMARY KEY (table_nom, colonne));
CREATE TABLE IF NOT EXISTS gouvernance.lignage (source text, cible text, traitement text);
TRUNCATE gouvernance.catalogue_tables, gouvernance.catalogue_colonnes, gouvernance.lignage;
"""


def run(spark):
    with open(CATALOGUE_YML, encoding="utf-8") as f:
        cat = yaml.safe_load(f)
    dico = cat["colonnes"]
    motifs = [(re.compile(m["motif"]), m) for m in cat.get("motifs_colonnes", [])]

    def decrire(colonne):
        if colonne in dico:
            return dico[colonne]
        return next((m for regle, m in motifs if regle.match(colonne)), None)
    tables, colonnes, non_documentees = [], [], []
    for t in cat["tables"]:
        fiche = {**{k: t.get(k) for k in ("nom", "couche", "chemin", "description", "source", "mise_a_jour",
                                           "sensibilite", "retention")},
                 "proprietaire": cat.get("proprietaire"), "existe": False, "nb_lignes": None, "taille_mo": None,
                 "nb_fichiers": None, "version_delta": None, "derniere_modification": None, "colonnes_partition": None}
        if commun.table_existe(spark, t["chemin"]):
            table = DeltaTable.forPath(spark, t["chemin"])
            d = table.detail().first()
            df = spark.read.format("delta").load(t["chemin"])
            fiche.update(existe=True, nb_lignes=df.count(), taille_mo=round(d["sizeInBytes"] / 1e6, 2),
                         nb_fichiers=d["numFiles"], version_delta=table.history(1).first()["version"],
                         derniere_modification=d["lastModified"], colonnes_partition=",".join(d["partitionColumns"]))
            for champ in df.schema.fields:
                info = decrire(champ.name)
                if info is None:
                    non_documentees.append(f"{t['nom']}.{champ.name}")
                colonnes.append((t["nom"], champ.name, champ.dataType.simpleString(),
                                 (info or {}).get("description"), bool((info or {}).get("personnelle", False)),
                                 champ.name in d["partitionColumns"], info is not None))
        tables.append(fiche)

    with commun.pg_entrepot() as cx, cx.cursor() as cur:
        cur.execute(DDL)
        champs = list(tables[0].keys())
        for fiche in tables:
            cur.execute(f"INSERT INTO gouvernance.catalogue_tables ({', '.join(champs)}) "
                        f"VALUES ({', '.join(['%s'] * len(champs))})", [fiche[c] for c in champs])
        cur.executemany("INSERT INTO gouvernance.catalogue_colonnes VALUES (%s,%s,%s,%s,%s,%s,%s)", colonnes)
        cur.executemany("INSERT INTO gouvernance.lignage VALUES (%s,%s,%s)",
                        [(l["source"], l["cible"], l["traitement"]) for l in cat["lignage"]])

    presentes = [t for t in tables if t["existe"]]
    log(f"catalogue : {len(presentes)}/{len(tables)} tables presentes, {len(colonnes)} colonnes, "
        f"{len(cat['lignage'])} liens de lignage, "
        f"{sum(c[4] for c in colonnes)} colonnes de donnees personnelles")
    absentes = [t["nom"] for t in tables if not t["existe"]]
    if absentes:
        log(f"  tables pas encore creees : {', '.join(absentes)}")
    if non_documentees:
        log(f"  colonnes non documentees : {', '.join(non_documentees)}")
