import csv
import logging
import argparse
import sys
import os
from datetime import datetime
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs

def parse_arguments():
    parser = argparse.ArgumentParser(description='Script pour lire l\'export manuel des clavardages (LibChat) et produire un fichier CSV prêt à charger dans l\'entrepôt')
    parser.add_argument('--fichier_entree', required=True, help='Chemin du fichier CSV exporté (transcriptions)')
    parser.add_argument('--fichier_sortie', required=True, help='Chemin du fichier CSV de sortie')
    return parser.parse_args()

# Les colonnes de l'export qu'on conserve
COL_ID = "Chat ID"
COL_HORODATAGE = "Timestamp"
COL_DUREE = "Duration (seconds)"
COL_TAGS = "Tags"

# Configuration du journal
initialisation_logs()
logger = logging.getLogger("extraction/clavardage.py")

# Les arguments en ligne de commande
args = parse_arguments()

logger.info(f"Début de l'extraction des clavardages depuis {args.fichier_entree}")

# Les transcriptions peuvent être longues
csv.field_size_limit(2**31 - 1)

lignes = {}
try:
    with open(args.fichier_entree, mode='r', encoding='utf-8-sig', newline='') as fichier:
        lecteur = csv.DictReader(fichier)

        manquantes = [c for c in (COL_ID, COL_HORODATAGE, COL_DUREE, COL_TAGS) if c not in (lecteur.fieldnames or [])]
        if manquantes:
            logger.error(f"Colonnes absentes du fichier: {', '.join(manquantes)}")
            sys.exit(1)

        for enregistrement in lecteur:
            numero = lecteur.line_num
            try:
                chat_id = int(enregistrement[COL_ID].strip())
                journee = datetime.strptime(enregistrement[COL_HORODATAGE].strip(), "%Y-%m-%d %H:%M:%S").date().isoformat()
                duree = int(enregistrement[COL_DUREE].strip())
            except (ValueError, AttributeError) as e:
                logger.error(f"Ligne invalide (fin à la ligne {numero} du fichier): {e} - Chat ID: {enregistrement.get(COL_ID)}")
                sys.exit(1)

            # Les sujets sont séparés par des virgules: on normalise les espaces
            sujets = ", ".join(s.strip() for s in (enregistrement[COL_TAGS] or "").split(",") if s.strip())

            if chat_id in lignes:
                logger.warning(f"Chat ID en double dans le fichier, la dernière ligne est conservée: {chat_id}")
            lignes[chat_id] = (chat_id, journee, duree, sujets)
except OSError as e:
    logger.error(f"Impossible de lire le fichier: {e}")
    sys.exit(1)

with open(args.fichier_sortie, mode='w', newline='', encoding='utf-8') as sortie:
    ecrivain = csv.writer(sortie)
    ecrivain.writerow(["chat_id", "journee", "duree", "sujets"])
    for chat_id in sorted(lignes):
        ecrivain.writerow(lignes[chat_id])

logger.info(f"Fin de l'extraction des clavardages: {len(lignes)} clavardage(s) écrits dans {args.fichier_sortie}")
