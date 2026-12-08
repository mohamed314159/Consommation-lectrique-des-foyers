"""Cree ou met a jour, par l'API REST de Superset, la connexion a l'entrepot, les jeux de donnees, les graphiques
et les deux tableaux de bord de la plateforme Energie. Idempotent : chaque objet est retrouve par son nom.

Lance par la derniere tache du DAG Airflow (ou a la main : python superset/initialiser_superset.py).
Superset lit l'entrepot avec le compte lecteur_bi : lecture seule, schemas serving / gouvernance / monitoring.
"""
import json
import os
import time

import requests

SUPERSET = os.environ.get("SUPERSET_URL", "http://superset:8088")
UTILISATEUR, MOT_DE_PASSE = "admin", os.environ["SUPERSET_ADMIN_PASSWORD"]
NOM_BASE = "Entrepot energie (lecture seule)"
URI_BASE = f"postgresql+psycopg2://lecteur_bi:{os.environ['LECTEUR_BI_PASSWORD']}@postgres:5432/entrepot"


# ------------------------------------------------------------------ client de l'API
class Superset:
    def __init__(self):
        self.s = requests.Session()
        for essai in range(30):                       # Superset met une a deux minutes a demarrer
            try:
                r = self.s.post(f"{SUPERSET}/api/v1/security/login", timeout=30,
                                json={"username": UTILISATEUR, "password": MOT_DE_PASSE, "provider": "db",
                                      "refresh": True})
                if r.ok:
                    break
            except requests.ConnectionError:
                pass
            print("Superset pas encore pret, nouvel essai dans 10 s")
            time.sleep(10)
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        jeton = self.s.get(f"{SUPERSET}/api/v1/security/csrf_token/", timeout=30).json()["result"]
        self.s.headers.update({"X-CSRFToken": jeton, "Referer": SUPERSET})

    def appel(self, methode, chemin, **kw):
        r = self.s.request(methode, f"{SUPERSET}/api/v1/{chemin}", timeout=60, **kw)
        if not r.ok:
            raise RuntimeError(f"{methode} {chemin} -> {r.status_code} {r.text[:500]}")
        return r.json()

    def chercher(self, ressource, colonne, valeur, **autres):
        filtres = [{"col": colonne, "opr": "eq", "value": valeur}]
        filtres += [{"col": c, "opr": "eq", "value": v} for c, v in autres.items()]
        q = json.dumps({"filters": filtres, "page_size": 100})
        res = self.appel("GET", f"{ressource}/", params={"q": q})["result"]
        return res[0]["id"] if res else None

    def creer_ou_maj(self, ressource, colonne, valeur, corps, **autres):
        ident = self.chercher(ressource, colonne, valeur, **autres)
        if ident is None:
            return self.appel("POST", f"{ressource}/", json=corps)["id"]
        self.appel("PUT", f"{ressource}/{ident}", json=corps)
        return ident


# ------------------------------------------------------------------ aides de construction
def m(sql, nom):
    """Mesure ad hoc en SQL."""
    return {"expressionType": "SQL", "sqlExpression": sql, "label": nom}


def filtre(sql):
    return [{"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}]


CUBE_TOUS = "mois = 'Tous' AND jour_semaine = 'Tous' AND heure = 'Tous' AND tarif = 'Tous' AND segment = 'Tous'"


def mise_en_page(titre, graphiques):
    """position_json : les graphiques par rangees (largeurs sur 12 colonnes)."""
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": titre}}}
    rangee, largeur_rangee, n = None, 12, 0
    for g in graphiques:
        if largeur_rangee + g["largeur"] > 12:
            n += 1
            rangee = f"ROW-{n}"
            pos["GRID_ID"]["children"].append(rangee)
            pos[rangee] = {"type": "ROW", "id": rangee, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                           "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            largeur_rangee = 0
        cle = f"CHART-{g['id']}"
        pos[rangee]["children"].append(cle)
        pos[cle] = {"type": "CHART", "id": cle, "children": [], "parents": ["ROOT_ID", "GRID_ID", rangee],
                    "meta": {"chartId": g["id"], "width": g["largeur"], "height": g.get("hauteur", 50),
                             "sliceName": g["nom"]}}
        largeur_rangee += g["largeur"]
    return pos


# ------------------------------------------------------------------ contenu
JEUX = [("serving", "cube_conso"), ("serving", "conso_journaliere_meteo"), ("serving", "segments"),
        ("serving", "profils_segments"), ("serving", "v_reel_vs_prevu"), ("serving", "v_conso_lambda"),
        ("serving", "qualite_quarantaine"), ("serving", "etat_plateforme"),
        ("gouvernance", "catalogue_tables"), ("gouvernance", "catalogue_colonnes"), ("gouvernance", "lignage"),
        ("gouvernance", "registre_effacements"), ("gouvernance", "modeles_historique"),
        ("gouvernance", "qualite_resultats"), ("monitoring", "reconciliation")]


def graphiques_metier(ds):
    return [
        {"nom": "Consommation totale analysee (kWh)", "largeur": 3, "hauteur": 30, "jeu": "cube_conso",
         "params": {"viz_type": "big_number_total", "metric": m("SUM(kwh_total)", "kWh"),
                    "adhoc_filters": filtre(CUBE_TOUS), "subheader": "foyers consentants, detail demi-horaire",
                    "y_axis_format": "SMART_NUMBER"}},
        {"nom": "Foyers suivis", "largeur": 3, "hauteur": 30, "jeu": "etat_plateforme",
         "params": {"viz_type": "big_number_total", "metric": m("MAX(nb_foyers)", "foyers"),
                    "subheader": "dont consentants : voir segments", "y_axis_format": "SMART_NUMBER"}},
        {"nom": "Foyers consentants (analyse fine autorisee)", "largeur": 3, "hauteur": 30, "jeu": "etat_plateforme",
         "params": {"viz_type": "big_number_total", "metric": m("MAX(nb_foyers_consentants)", "foyers"),
                    "y_axis_format": "SMART_NUMBER"}},
        {"nom": "Effacements RGPD traites", "largeur": 3, "hauteur": 30, "jeu": "etat_plateforme",
         "params": {"viz_type": "big_number_total", "metric": m("MAX(nb_effacements)", "effacements"),
                    "y_axis_format": "SMART_NUMBER"}},
        {"nom": "Consommation moyenne d'un foyer par jour et temperature", "largeur": 12,
         "jeu": "conso_journaliere_meteo",
         "params": {"viz_type": "echarts_timeseries_line", "x_axis": "jour", "time_grain_sqla": "P1D",
                    "metrics": [m("AVG(kwh_moyen_foyer)", "kWh par foyer et par jour"),
                                m("AVG(temperature_moy)", "Temperature moyenne (C)")],
                    "groupby": [], "time_range": "No filter", "row_limit": 10000, "show_legend": True,
                    "rich_tooltip": True}},
        {"nom": "Profil horaire moyen d'un foyer selon le tarif", "largeur": 6, "jeu": "cube_conso",
         "params": {"viz_type": "echarts_timeseries_bar", "x_axis": "heure", "groupby": ["tarif"],
                    "metrics": [m("SUM(kwh_moyen_foyer_heure)", "kWh par foyer et par heure")],
                    "adhoc_filters": filtre("mois = 'Tous' AND jour_semaine = 'Tous' AND segment = 'Tous' "
                                            "AND heure <> 'Tous' AND tarif <> 'Tous'"),
                    "x_axis_sort_asc": True, "row_limit": 1000, "show_legend": True}},
        {"nom": "Cube : kWh moyen par foyer et par heure, segment x jour", "largeur": 6, "jeu": "cube_conso",
         "params": {"viz_type": "pivot_table_v2", "groupbyRows": ["segment"], "groupbyColumns": ["jour_semaine"],
                    "metrics": [m("SUM(kwh_moyen_foyer_heure)", "kWh/foyer/heure")], "aggregateFunction": "Sum",
                    "adhoc_filters": filtre("mois = 'Tous' AND heure = 'Tous' AND tarif = 'Tous'"),
                    "valueFormat": ",.3f", "row_limit": 1000}},
        {"nom": "Consommation par mois et par tarif (kWh)", "largeur": 6, "jeu": "cube_conso",
         "params": {"viz_type": "echarts_timeseries_bar", "x_axis": "mois", "groupby": ["tarif"],
                    "metrics": [m("SUM(kwh_total)", "kWh")],
                    "adhoc_filters": filtre("jour_semaine = 'Tous' AND heure = 'Tous' AND segment = 'Tous' "
                                            "AND mois <> 'Tous' AND tarif <> 'Tous'"),
                    "x_axis_sort_asc": True, "stack": True, "row_limit": 1000, "show_legend": True}},
        {"nom": "Foyers par segment de consommation", "largeur": 6, "jeu": "segments",
         "params": {"viz_type": "pie", "groupby": ["segment_nom"], "metric": m("SUM(nb_foyers)", "foyers"),
                    "show_labels": True, "label_type": "key_percent", "row_limit": 100}},
        {"nom": "Journee type de chaque segment (part de la consommation par heure)", "largeur": 6,
         "jeu": "profils_segments",
         "params": {"viz_type": "echarts_timeseries_line", "x_axis": "heure", "groupby": ["segment_nom"],
                    "metrics": [m("AVG(part_moyenne) * 100", "% de la journee")], "x_axis_sort_asc": True,
                    "row_limit": 1000, "show_legend": True}},
        {"nom": "Segments : consommation et part de la pointe 17 h - 21 h", "largeur": 6, "jeu": "segments",
         "params": {"viz_type": "table", "query_mode": "aggregate", "groupby": ["segment_nom", "tarif"],
                    "metrics": [m("SUM(nb_foyers)", "foyers"), m("AVG(conso_moy_jour_kwh)", "kWh par jour"),
                                m("AVG(part_pointe_17h_21h_pct)", "% en pointe")], "row_limit": 100}},
        {"nom": "Charge du reseau : reel et prevision du modele (kWh par heure)", "largeur": 12,
         "jeu": "v_reel_vs_prevu",
         "params": {"viz_type": "echarts_timeseries_line", "x_axis": "heure", "time_grain_sqla": "PT1H",
                    "metrics": [m("SUM(kwh_prevu)", "prevu"), m("SUM(kwh_reel)", "reel")], "groupby": [],
                    "time_range": "No filter", "row_limit": 10000, "show_legend": True, "rich_tooltip": True}},
    ]


def graphiques_gouvernance(ds):
    return [
        {"nom": "Catalogue des tables du lakehouse", "largeur": 12, "jeu": "catalogue_tables",
         "params": {"viz_type": "table", "query_mode": "raw",
                    "all_columns": ["nom", "couche", "sensibilite", "description", "nb_lignes", "taille_mo",
                                    "version_delta", "derniere_modification", "retention"], "row_limit": 200}},
        {"nom": "Colonnes contenant des donnees personnelles", "largeur": 6, "jeu": "catalogue_colonnes",
         "params": {"viz_type": "table", "query_mode": "raw",
                    "all_columns": ["table_nom", "colonne", "type", "description"],
                    "adhoc_filters": filtre("donnee_personnelle"), "row_limit": 200}},
        {"nom": "Lignage des donnees", "largeur": 6, "jeu": "lignage",
         "params": {"viz_type": "table", "query_mode": "raw", "all_columns": ["source", "cible", "traitement"],
                    "row_limit": 200}},
        # barres cote a cote, pas empilees : "flux" (chemin rapide) et "batch:flux" (retraitement batch du meme
        # flux) sont deux vues Lambda des memes releves, leur somme n'aurait pas de sens
        {"nom": "Lignes mises en quarantaine par regle et par couche", "largeur": 6, "jeu": "qualite_quarantaine",
         "params": {"viz_type": "echarts_timeseries_bar", "x_axis": "motif", "groupby": ["source"],
                    "metrics": [m("SUM(nb_lignes)", "lignes")], "stack": False, "row_limit": 1000,
                    "show_legend": True}},
        {"nom": "Controles Great Expectations (derniers resultats)", "largeur": 6, "jeu": "qualite_resultats",
         "params": {"viz_type": "table", "query_mode": "aggregate", "groupby": ["source", "expectation", "colonne"],
                    "metrics": [m("SUM(nb_non_conformes)", "non conformes"), m("MAX(controle_le)", "dernier controle")],
                    "row_limit": 200}},
        {"nom": "Registre des effacements RGPD", "largeur": 6, "jeu": "registre_effacements",
         "params": {"viz_type": "table", "query_mode": "raw",
                    "all_columns": ["foyer_pseudo", "demande_le", "traite_le", "motif"], "row_limit": 500}},
        {"nom": "Historique des modeles MLflow", "largeur": 6, "jeu": "modeles_historique",
         "params": {"viz_type": "table", "query_mode": "raw",
                    "all_columns": ["modele", "version", "entraine_le", "champion", "metrique", "valeur"],
                    "row_limit": 500}},
        {"nom": "Reconciliation Lambda : batch contre temps reel", "largeur": 12, "jeu": "reconciliation",
         "params": {"viz_type": "table", "query_mode": "raw",
                    "all_columns": ["execute_le", "watermark", "nb_creneaux_compares", "kwh_batch", "kwh_temps_reel",
                                    "ecart_moyen_pct", "ecart_max_pct", "releves_en_trop_temps_reel"],
                    "row_limit": 200}},
    ]


TABLEAUX = [("Consommation electrique des foyers", "conso-foyers", graphiques_metier),
            ("Gouvernance et qualite des donnees", "gouvernance-donnees", graphiques_gouvernance)]


def main():
    api = Superset()
    base = api.creer_ou_maj("database", "database_name", NOM_BASE,
                            {"database_name": NOM_BASE, "sqlalchemy_uri": URI_BASE, "expose_in_sqllab": True,
                             "allow_dml": False})
    print(f"connexion '{NOM_BASE}' : id {base}")
    ds = {}
    for schema, table in JEUX:
        ident = api.chercher("dataset", "table_name", table, schema=schema)
        if ident is None:
            ident = api.appel("POST", "dataset/", json={"database": base, "schema": schema, "table_name": table})["id"]
        else:
            api.appel("PUT", f"dataset/{ident}/refresh")          # colonnes a jour
        ds[table] = ident
    print(f"{len(ds)} jeux de donnees")

    for titre, slug, construire in TABLEAUX:
        tableau = api.creer_ou_maj("dashboard", "slug", slug,
                                   {"dashboard_title": titre, "slug": slug, "published": True})
        graphiques = construire(ds)
        for g in graphiques:
            jeu = ds[g["jeu"]]
            params = {**g["params"], "datasource": f"{jeu}__table"}
            g["id"] = api.creer_ou_maj("chart", "slice_name", g["nom"],
                                       {"slice_name": g["nom"], "viz_type": params["viz_type"],
                                        "datasource_id": jeu, "datasource_type": "table",
                                        "params": json.dumps(params), "dashboards": [tableau]})
        api.appel("PUT", f"dashboard/{tableau}",
                  json={"position_json": json.dumps(mise_en_page(titre, graphiques)),
                        "json_metadata": json.dumps({"refresh_frequency": 300, "color_scheme": "supersetColors"})})
        print(f"tableau de bord '{titre}' : {len(graphiques)} graphiques -> {SUPERSET}/superset/dashboard/{slug}/")


if __name__ == "__main__":
    main()
