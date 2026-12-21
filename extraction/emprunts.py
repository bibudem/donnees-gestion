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

# Les colonnes de l'export à conserver, avec le nom qu'on leur donne en sortie (dans l'ordre de la table _tmp_emprunts).
# Les autres colonnes de l'export (par exemple institution_pret) sont ignorées.
colonne_date_entree = "Date/heure de l'évènement"
colonnes = [
    ("cb_document", "cb_document"),
    ("Cote du document", "cote"),
    ("bibliotheque_pret", "bibliotheque_pret"),
    ("cb_usager", "cb_usager"),
    (colonne_date_entree, "date"),
    ("bibliotheque_document", "bibliotheque_document"),
    ("institution_doc", "institution_doc"),
    ("institution_usager", "institution_usager"),
]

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

    # On s'assure que toutes les colonnes nécessaires sont dans l'export
    manquantes = [entree for entree, sortie in colonnes if entree not in (lecteur.fieldnames or [])]
    if len(manquantes) > 0:
        message = f"Colonnes absentes du fichier {args.fichier_entree}: {manquantes}. Colonnes trouvées: {lecteur.fieldnames}"
        logger.error(message)
        print(message, file=sys.stderr)
        sys.exit(1)

    ecrivain = csv.DictWriter(fichier_sortie, fieldnames=[sortie for entree, sortie in colonnes], delimiter='\t')
    ecrivain.writeheader()

    for ligne in lecteur:
        sortie = {nom_sortie: (ligne.get(nom_entree) or '') for nom_entree, nom_sortie in colonnes}
        # On convertit la date (None si elle est invalide: la ligne sera supprimée à la transformation)
        sortie["date"] = convertir_date(ligne.get(colonne_date_entree))
        if sortie["date"] is None:
            nb_dates_invalides += 1
        ecrivain.writerow(sortie)
        nb_lignes += 1

logger.info(f"{nb_lignes} lignes écrites dans {args.fichier_sortie} ({nb_dates_invalides} avec une date invalide)")
