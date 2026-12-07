"""Demo RGPD : retire le consentement d'un foyer dans le SI (l'evenement part en CDC via Debezium).

Usage (depuis le dossier du projet) :
    docker exec energie-spark-batch python /opt/projet/scripts/retirer_consentement.py            # foyer au hasard
    docker exec energie-spark-batch python /opt/projet/scripts/retirer_consentement.py MAC000123  # foyer choisi
"""
import sys

sys.path.insert(0, "/opt/projet/jobs")
import commun  # noqa: E402

with commun.pg_si() as cx, cx.cursor() as cur:
    if len(sys.argv) > 1:
        cur.execute("UPDATE foyers SET consentement_courbe = false, date_maj = now() WHERE lclid = %s RETURNING lclid",
                    (sys.argv[1],))
    else:
        cur.execute("""UPDATE foyers SET consentement_courbe = false, date_maj = now()
                       WHERE lclid = (SELECT lclid FROM foyers WHERE consentement_courbe ORDER BY random() LIMIT 1)
                       RETURNING lclid""")
    r = cur.fetchone()
    if r:
        print(f"Consentement retire pour {r[0]} (pseudonyme dans le lakehouse : {commun.pseudo_py(r[0])})")
    else:
        print("Aucun foyer modifie")
