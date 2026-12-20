# Script qui charge et transforme, pour une session, les activités déjà extraites:
# réservations de salles, événements, inscriptions et sessions d'ordinateurs.
# Les fichiers attendus dans le dossier temporaire, pour la session aaaa-mm, sont:
#   reservations-aaaa-mm.csv, aaaa-mm_evenements.csv, aaaa-mm_inscriptions.csv, ordinateurs-aaaa-mm.csv
# Les clientèles de la session (utils/pilote_clienteles_session.py) doivent être chargées avant,
# car les transformations y associent les usagers et leurs disciplines.
# Les fichiers CSV contiennent des données personnelles: ils sont supprimés quand tout a réussi.
# À lancer depuis la racine du dépôt.
import argparse
import os
import re
import subprocess
import sys
import logging
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs


def parse_arguments():
    parser = argparse.ArgumentParser(description="Charge et transforme les activités extraites d'une session (réservations, événements, inscriptions, ordinateurs)")
    parser.add_argument('--session', required=True, help='Session sous la forme aaaa-mm, avec le mois de début: 01, 05 ou 09. Exemple: 2022-05')
    parser.add_argument('--dossier_temp', required=True, help='Dossier qui contient les fichiers CSV extraits')
    parser.add_argument('--garder_fichiers', action='store_true', help='Si présent, les fichiers CSV ne sont pas supprimés après le succès')
    parser.add_argument('--simuler', action='store_true', help="Si présent, affiche les fichiers et les étapes, sans rien exécuter")
    return parser.parse_args()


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
logger = logging.getLogger("utils/pilote_activites_session.py")

# Les arguments en ligne de commande
args = parse_arguments()

if not (os.path.isfile("_config.ini") and os.path.isdir("commun")):
    erreur("Ce script doit être lancé depuis la racine du dépôt (là où se trouvent _config.ini et le dossier commun)")
    sys.exit(1)

if re.fullmatch(r"\d{4}-(01|05|09)", args.session) is None:
    erreur("Session invalide: " + args.session + " (format attendu aaaa-mm avec le mois 01, 05 ou 09, par exemple 2022-05)")
    sys.exit(1)

dossier = os.path.abspath(args.dossier_temp)
if not os.path.isdir(dossier):
    erreur("Dossier introuvable: " + dossier)
    sys.exit(1)

session = args.session
f_reservations = os.path.join(dossier, f"reservations-{session}.csv")
f_evenements = os.path.join(dossier, f"{session}_evenements.csv")
f_inscriptions = os.path.join(dossier, f"{session}_inscriptions.csv")
f_ordinateurs = os.path.join(dossier, f"ordinateurs-{session}.csv")
fichiers = [f_reservations, f_evenements, f_inscriptions, f_ordinateurs]

# On vérifie que tous les fichiers existent avant de commencer
manquants = [f for f in fichiers if not os.path.isfile(f)]
if len(manquants) > 0:
    for f in manquants:
        erreur("Fichier introuvable: " + f)
    sys.exit(1)

# L'ordre compte: les événements et les inscriptions sont chargés avant d'être transformés
# (le nombre de participants vient des inscriptions), les événements sont transformés avant les inscriptions
etapes = [
    ("le chargement des réservations", "chargement/reservations.py", ["--fichier", f_reservations]),
    ("la transformation des réservations", "transformation/reservations.py", []),
    ("le chargement des événements", "chargement/evenements.py", ["--fichier", f_evenements]),
    ("le chargement des inscriptions", "chargement/inscriptions.py", ["--fichier", f_inscriptions]),
    ("la transformation des événements", "transformation/evenements.py", []),
    ("la transformation des inscriptions", "transformation/inscriptions.py", []),
    ("le chargement des sessions d'ordinateurs", "chargement/ordinateurs.py", ["--fichier", f_ordinateurs]),
    ("la transformation des sessions d'ordinateurs", "transformation/ordinateurs.py", []),
]

info("Session " + session + ": " + str(len(etapes)) + " étapes")
for description, script, arguments in etapes:
    info("  " + script + " " + " ".join(arguments))

if args.simuler:
    info("Simulation seulement, rien n'a été exécuté")
    sys.exit(0)

for description, script, arguments in etapes:
    info("Étape: " + description)
    resultat = lancer(script, arguments)
    if resultat.returncode > 0:
        erreur("Erreur dans " + description + " de la session " + session + " (" + script + ", voir le journal, et le courriel s'il y a lieu, pour le détail) : " + resultat.stderr)
        print("Les fichiers CSV ont été conservés. Après correction, la session peut être relancée en entier sans risque.", file=sys.stderr)
        sys.exit(1)

# Les fichiers CSV contiennent des données personnelles en clair: on les supprime quand tout a réussi
if args.garder_fichiers:
    info("Fichiers CSV conservés (--garder_fichiers)")
else:
    for f in fichiers:
        os.remove(f)
    info("Fichiers CSV supprimés")

info("Activités de la session " + session + " terminées")
