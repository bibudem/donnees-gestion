import csv
import logging
import argparse
import sys
import os
import re
from datetime import datetime
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs

def parse_arguments():
    parser = argparse.ArgumentParser(description='Script pour lire le fichier des emprunts et produire un fichier CSV prêt à charger dans l\'entrepôt')
    parser.add_argument('--fichier_entree', required=True, help='Chemin du fichier des emprunts (délimité par des tabulations)')
    parser.add_argument('--fichier_sortie', required=True, help='Chemin du fichier CSV de sortie')
    return parser.parse_args()


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("extraction/emprunts.py")

# Les arguments en ligne de commande
args = parse_arguments()

# Le nom de la colonne de date dans l'export, et celui qu'on lui donne dans le fichier de sortie
colonne_date_entree = "Date/heure de l'évènement"
colonne_date_sortie = "date"

# Le format de date attendu en sortie: aaaa-mm-jj HH:MM:SS
format_iso = re.compile(r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$')

def convertir_date(texte):
    # Retourne la date au format aaaa-mm-jj HH:MM:SS, ou None si ce n'est pas une date
    texte = (texte or "").strip()
    if format_iso.match(texte):
        return texte
    try:
        return datetime.strptime(texte, '%d/%m/%Y %H:%M:%S').strftime('%Y-%m-%d %H:%M:%S')
    except ValueError:
        return None

logger.info(f"Début de l'extraction des emprunts depuis le fichier {args.fichier_entree}")

nb_lignes = 0
nb_dates_invalides = 0

# On lit le fichier délimité par des tabulations
with open(args.fichier_entree, 'r', encoding='utf8') as fichier_entree, open(args.fichier_sortie, 'w', encoding='utf8', newline='') as fichier_sortie:
    lecteur = csv.DictReader(fichier_entree, delimiter='\t')

    # On renomme la colonne de date
    entetes = [colonne_date_sortie if colonne == colonne_date_entree else colonne for colonne in lecteur.fieldnames]

    ecrivain = csv.DictWriter(fichier_sortie, fieldnames=entetes, delimiter='\t')
    ecrivain.writeheader()

    for ligne in lecteur:
        # On convertit la date (None si elle est invalide: la ligne sera supprimée à la transformation)
        date = convertir_date(ligne.pop(colonne_date_entree, None))
        if date is None:
            nb_dates_invalides += 1
        ligne[colonne_date_sortie] = date
        ecrivain.writerow(ligne)
        nb_lignes += 1

logger.info(f"{nb_lignes} lignes écrites dans {args.fichier_sortie} ({nb_dates_invalides} avec une date invalide)")
