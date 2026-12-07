"""Simulateur du systeme de telereleve : rejoue les VRAIS releves de 2014 comme s'ils arrivaient en direct.

- Horloge simulee : part du 01/01/2014 et avance de JOURS_PAR_MINUTE jours par minute reelle.
- Toutes les 2 s : insere dans la table `releves` du SI les releves dont l'heure est atteinte
  (Debezium capte ces INSERT et les publie dans Kafka : topic si.public.releves).
- Injecte un petit taux d'erreurs (TAUX_ERREURS) pour montrer la quarantaine Great Expectations.
- Une fois par jour simule : evenements CRM (changement de telephone, retrait de consentement) -> CDC.
- Reprend la ou il s'etait arrete apres un redemarrage.
"""
import glob
import os
import random
import sys
import time
from collections import deque
from datetime import timedelta

import pyarrow.parquet as pq
from psycopg2.extras import execute_values

sys.path.insert(0, "/opt/projet/jobs")
import commun  # noqa: E402
from commun import log  # noqa: E402

JOURS_PAR_MINUTE = float(os.environ.get("JOURS_PAR_MINUTE", "1"))
TAUX_ERREURS = float(os.environ.get("TAUX_ERREURS", "0.002"))
TICK_S = 2.0
PAS_SIMULE = timedelta(minutes=TICK_S * JOURS_PAR_MINUTE * 1440 / 60)

random.seed(7)


def lignes_flux(reprise):
    """Generateur des releves 2014 (ordonnes dans le temps), en sautant ceux deja inseres."""
    fichier = glob.glob(os.path.join(commun.STAGING_FLUX, "*.parquet"))[0]
    for lot in pq.ParquetFile(fichier).iter_batches(batch_size=20000):
        d = lot.to_pydict()
        for lclid, tarif, horo, kwh in zip(d["lclid"], d["tarif"], d["horodatage"], d["kwh_texte"]):
            if reprise is not None and horo <= reprise:
                continue
            valeur = None if kwh in (None, "", "Null") else float(kwh)
            yield [lclid, tarif, horo, valeur]


def injecter_erreur(ligne, sortie):
    """Simule les defauts reels d'une chaine de telereleve (rare)."""
    l = list(ligne)
    type_err = random.choice(["negatif", "compteur_corrompu", "pic_impossible", "doublon"])
    if type_err == "negatif":
        l[3] = -abs(l[3] or 0.4)
    elif type_err == "compteur_corrompu":
        l[0] = l[0][:5]
    elif type_err == "pic_impossible":
        l[3] = 99.9
    else:
        sortie.append(list(ligne))  # retransmission : la meme mesure arrive deux fois
    sortie.append(l)


def evenements_crm(cur, jour):
    """Une fois par jour simule : petites modifications du fichier clients (captees par Debezium)."""
    if random.random() < 0.30:
        cur.execute("""UPDATE foyers SET telephone = %s, date_maj = now()
                       WHERE lclid = (SELECT lclid FROM foyers ORDER BY random() LIMIT 1) RETURNING lclid""",
                    (f"07{random.randint(100000000, 999999999)}",))
        log(f"[{jour}] CRM : changement de telephone pour {cur.fetchone()[0]}")
    if random.random() < 0.35:
        cur.execute("""UPDATE foyers SET consentement_courbe = false, date_maj = now()
                       WHERE lclid = (SELECT lclid FROM foyers WHERE consentement_courbe
                                      ORDER BY random() LIMIT 1) RETURNING lclid""")
        r = cur.fetchone()
        if r:
            log(f"[{jour}] CRM : retrait du consentement (courbe de charge) pour {r[0]}")


def main():
    commun.attendre_postgres(commun.pg_si)
    cx = commun.pg_si()
    cx.autocommit = False
    cur = cx.cursor()
    cur.execute("SELECT max(horodatage) FROM releves WHERE lclid ~ '^MAC[0-9]{6}$'")
    reprise = cur.fetchone()[0]
    source = lignes_flux(reprise)
    tampon = deque()
    premiere = next(source, None)
    if premiere is None:
        log("Rejeu deja termine : rien a envoyer.")
        while True:
            time.sleep(3600)
    tampon.append(premiere)
    horloge = premiere[2].replace(minute=0, second=0, microsecond=0)
    jour_courant = horloge.date()
    log(f"Debut du rejeu a {horloge} ({'reprise' if reprise else 'premier lancement'}) ; "
        f"{JOURS_PAR_MINUTE} jour(s) simule(s) par minute, erreurs injectees : {TAUX_ERREURS:.1%}")
    total = 0
    fini = False
    while not fini:
        debut = time.time()
        horloge += PAS_SIMULE
        a_inserer = []
        while True:
            if not tampon:
                suivante = next(source, None)
                if suivante is None:
                    fini = True
                    break
                tampon.append(suivante)
            if tampon[0][2] >= horloge:
                break
            ligne = tampon.popleft()
            if random.random() < TAUX_ERREURS:
                injecter_erreur(ligne, a_inserer)
            else:
                a_inserer.append(ligne)
        if a_inserer:
            execute_values(cur, "INSERT INTO releves (lclid, tarif, horodatage, kwh) VALUES %s",
                           a_inserer, page_size=5000)
        if horloge.date() != jour_courant:
            jour_courant = horloge.date()
            evenements_crm(cur, jour_courant)
        cx.commit()
        total += len(a_inserer)
        if a_inserer and int(time.time()) % 20 < TICK_S:
            log(f"Horloge simulee {horloge:%Y-%m-%d %H:%M} | {len(a_inserer)} releves envoyes | total {total:,}")
        time.sleep(max(0.0, TICK_S - (time.time() - debut)))
    log(f"Rejeu termine : {total:,} releves envoyes. Le simulateur reste en attente.")
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
