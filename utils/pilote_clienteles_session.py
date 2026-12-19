# Script qui lance l'extraction, le chargement et la transformation
# des fichiers Synchro académique (étudiants) et Synchro RH (personnel) d'une session
# dans l'entrepôt de données.
# Les fichiers doivent avoir la forme aaaa-mm-jj-synchro-ac.txt.gz et aaaa-mm-jj-synchro-rh.txt.gz.
# Un fichier des étudiants et un fichier du personnel de la même date forment un instantané.
# Le premier instantané de juin (session de mai à août), de novembre (session de septembre à décembre)
# ou de mars (session de janvier à avril) sert aussi à alimenter la table de clientèle de la session
# et les statistiques par discipline (option --session de transformation/clienteles.py).
# À lancer depuis la racine du dépôt.
from datetime import date
import argparse
import os
import re
import subprocess
import sys
import logging
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs


def parse_arguments():
    parser = argparse.ArgumentParser(description="Script qui pilote l'extraction, le chargement et la transformation des fichiers des étudiants et du personnel d'une session dans l'entrepôt")
    parser.add_argument('--session', required=True, help='Session à charger sous la forme aaaa-mm, avec le mois de début: 01 (janvier à avril), 05 (mai à août) ou 09 (septembre à décembre). Exemple: 2023-05')
    parser.add_argument('--dossier_ac', required=True, help='Chemin du dossier qui contient les fichiers aaaa-mm-jj-synchro-ac.txt.gz (étudiants)')
    parser.add_argument('--dossier_rh', required=True, help='Chemin du dossier qui contient les fichiers aaaa-mm-jj-synchro-rh.txt.gz (personnel)')
    parser.add_argument('--dossier_temp', required=True, help='Chemin du dossier temporaire pour la sortie des fichiers CSV')
    parser.add_argument('--tolerance_jours', type=int, default=0, help="Écart maximal en jours entre la date d'un fichier des étudiants et celle d'un fichier du personnel pour les apparier (0 par défaut: même date). La date de l'instantané est celle du fichier des étudiants")
    parser.add_argument('--simuler', action='store_true', help='Si présent, affiche les fichiers qui seraient traités, sans rien exécuter')
    parser.add_argument('--ignorer_non_apparies', action='store_true', help="Si présent, les dates qui n'ont pas à la fois un fichier des étudiants et un fichier du personnel sont ignorées au lieu d'arrêter le script")
    return parser.parse_args()


def bornes_session(session):
    # Retourne (début, fin) de la session, la fin n'étant pas incluse, ou None si le format est invalide
    resultat = re.fullmatch(r"(\d{4})-(01|05|09)", session)
    if resultat is None:
        return None
    annee = int(resultat.group(1))
    mois = int(resultat.group(2))
    debut = date(annee, mois, 1)
    fin = date(annee + 1, 1, 1) if mois == 9 else date(annee, mois + 4, 1)
    return debut, fin


# Pour chaque session (identifiée par son mois de début), le mois dont le premier instantané
# alimente la table de clientèle: mars (janvier à avril), juin (mai à août), novembre (septembre à décembre)
MOIS_CLIENTELE = {1: 3, 5: 6, 9: 11}
NOMS_MOIS = {3: "mars", 6: "juin", 11: "novembre"}


def trouver_fichiers(dossier, code, debut, fin):
    # Retourne un dictionnaire {date: nom du fichier} des fichiers aaaa-mm-jj-synchro-<code>.txt.gz de la période
    motif_fichier = re.compile(r"^(\d{4})-(\d{2})-(\d{2})-synchro-" + code + r"\.txt\.gz$")
    fichiers = {}
    for nom_fichier in os.listdir(dossier):
        resultat = motif_fichier.match(nom_fichier)
        if resultat is None:
            continue
        try:
            jour = date(int(resultat.group(1)), int(resultat.group(2)), int(resultat.group(3)))
        except ValueError:
            logger.warning("Fichier ignoré, date invalide: " + nom_fichier)
            continue
        if debut <= jour < fin:
            fichiers[jour] = nom_fichier
    return fichiers


def info(message):
    logger.info(message)
    print(message)


def erreur(message):
    logger.error(message)
    print("ERREUR: " + message, file=sys.stderr)


def lancer(script, arguments):
    return subprocess.run([sys.executable, script] + arguments, capture_output=True, text=True)


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("utils/pilote_clienteles_session.py")

# Les arguments en ligne de commande
args = parse_arguments()

# Les scripts s'appuient sur le dossier courant pour trouver _config.ini et commun
if not (os.path.isfile("_config.ini") and os.path.isdir("commun")):
    erreur("Ce script doit être lancé depuis la racine du dépôt (là où se trouvent _config.ini et le dossier commun)")
    sys.exit(1)

bornes = bornes_session(args.session)
if bornes is None:
    erreur("Session invalide: " + args.session + " (format attendu aaaa-mm avec le mois 01, 05 ou 09, par exemple 2023-05)")
    sys.exit(1)
debut_session, fin_session = bornes

# On s'assure qu'on peut lire et écrire dans les dossiers, sinon on quitte
dossier_ac = os.path.abspath(args.dossier_ac)
if not (os.path.isdir(dossier_ac) and os.access(dossier_ac, os.R_OK)):
    erreur("Impossible de lire le dossier " + dossier_ac)
    sys.exit(1)
dossier_rh = os.path.abspath(args.dossier_rh)
if not (os.path.isdir(dossier_rh) and os.access(dossier_rh, os.R_OK)):
    erreur("Impossible de lire le dossier " + dossier_rh)
    sys.exit(1)
dossier_sortie = os.path.abspath(args.dossier_temp)
if not (os.path.isdir(dossier_sortie) and os.access(dossier_sortie, os.W_OK)):
    erreur("Impossible d'écrire dans le dossier " + dossier_sortie)
    sys.exit(1)

# On cherche les fichiers de la session
fichiers_ac = trouver_fichiers(dossier_ac, "ac", debut_session, fin_session)
fichiers_rh = trouver_fichiers(dossier_rh, "rh", debut_session, fin_session)

# Les étudiants et le personnel sont traités ensemble: on les apparie par date
# (une paire par fichier, les écarts les plus petits d'abord, dans la tolérance permise)
candidats = sorted(
    (abs((ja - jr).days), ja, jr)
    for ja in fichiers_ac for jr in fichiers_rh
    if abs((ja - jr).days) <= args.tolerance_jours
)
paires = {}
rh_utilises = set()
for ecart, ja, jr in candidats:
    if ja in paires or jr in rh_utilises:
        continue
    paires[ja] = jr
    rh_utilises.add(jr)
dates_communes = sorted(paires)
dates_ac_seulement = sorted(set(fichiers_ac) - set(paires))
dates_rh_seulement = sorted(set(fichiers_rh) - rh_utilises)

if len(dates_ac_seulement) > 0 or len(dates_rh_seulement) > 0:
    for jour in dates_ac_seulement:
        message = "Date sans fichier du personnel (rh): " + jour.isoformat()
        logger.warning(message)
        print(message, file=sys.stderr)
    for jour in dates_rh_seulement:
        message = "Date sans fichier des étudiants (ac): " + jour.isoformat()
        logger.warning(message)
        print(message, file=sys.stderr)
    if not args.ignorer_non_apparies:
        erreur("Des dates n'ont pas à la fois un fichier des étudiants et un fichier du personnel. Rien n'a été exécuté. Utilisez --ignorer_non_apparies pour ne traiter que les dates complètes.")
        sys.exit(1)

if len(dates_communes) == 0:
    erreur("Aucune date avec à la fois un fichier ac et un fichier rh pour la session " + args.session + " (du " + debut_session.isoformat() + " au " + fin_session.isoformat() + " exclu)")
    sys.exit(1)

# Le premier instantané du mois de clientèle alimente aussi la table de clientèle de la session
mois_clientele = MOIS_CLIENTELE[debut_session.month]
jour_clientele = next((jour for jour in dates_communes if jour.month == mois_clientele), None)
if jour_clientele is None:
    message = "Aucun instantané en " + NOMS_MOIS[mois_clientele] + " pour la session " + args.session + ": la table de clientèle et les statistiques par discipline ne seront pas alimentées pour cette session"
    logger.warning(message)
    print("AVERTISSEMENT: " + message, file=sys.stderr)

info("Session " + args.session + ": " + str(len(dates_communes)) + " instantané(s) à traiter")
for jour in dates_communes:
    suite = "  (clientèle de la session)" if jour == jour_clientele else ""
    info("  " + jour.isoformat() + "  " + fichiers_ac[jour] + "  " + fichiers_rh[paires[jour]] + suite)

if args.simuler:
    info("Simulation seulement, rien n'a été exécuté")
    sys.exit(0)

for jour in dates_communes:
    journee = jour.isoformat()
    chemin_ac = os.path.join(dossier_ac, fichiers_ac[jour])
    chemin_rh = os.path.join(dossier_rh, fichiers_rh[paires[jour]])
    fichier_csv_ac = os.path.join(dossier_sortie, f"synchro_ac-{journee}.csv")
    fichier_csv_rh = os.path.join(dossier_sortie, f"synchro_rh-{journee}.csv")
    info("Traitement de l'instantané du " + journee)

    # Les chargements remplacent chacun leur table temporaire, et la transformation
    # des clientèles traite ensuite les étudiants et le personnel ensemble
    etapes = [
        ("l'extraction des données de Synchro académique", "extraction/etudiants.py", ["--fichier_entree", chemin_ac, "--fichier_sortie", fichier_csv_ac]),
        ("l'extraction des données de Synchro RH", "extraction/personnel.py", ["--fichier_entree", chemin_rh, "--fichier_sortie", fichier_csv_rh]),
        ("le chargement des données de Synchro académique", "chargement/etudiants.py", ["--jour", journee, "--fichier", fichier_csv_ac]),
        ("le chargement des données de Synchro RH", "chargement/personnel.py", ["--jour", journee, "--fichier", fichier_csv_rh]),
        ("la transformation des données de clientèles", "transformation/clienteles.py", ["--session", journee] if jour == jour_clientele else []),
    ]
    for description, script, arguments in etapes:
        resultat = lancer(script, arguments)
        if (resultat.returncode > 0):
            erreur("Erreur dans " + description + " du " + journee + " (" + script + ", voir le journal, et le courriel s'il y a lieu, pour le détail) : " + resultat.stderr)
            sys.exit(1)

    # Les fichiers CSV contiennent des données personnelles en clair: on les supprime quand tout a réussi
    # (en cas d'erreur, on les conserve pour pouvoir investiguer)
    os.remove(fichier_csv_ac)
    os.remove(fichier_csv_rh)

info("Session " + args.session + " terminée: " + str(len(dates_communes)) + " instantané(s) traité(s)")
