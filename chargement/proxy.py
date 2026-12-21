import logging
import argparse
import sys
import os
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs
from db import se_connecter_a_la_base_de_donnees, fermer_connexion, executer_requete, copy_from_csv

def parse_arguments():
    parser = argparse.ArgumentParser(description='Script pour charger les données du proxy dans l\'entrepôt')
    parser.add_argument('--fichier', required=True, help='Chemin du fichier CSV à charger')
    return parser.parse_args()


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("chargement/proxy.py")

# Les arguments en ligne de commande
args = parse_arguments()

# Chemin du fichier CSV à charger
chemin_fichier_csv = args.fichier

# Nom de la table dans la base de données
nom_table = "_tmp_proxy"

logger.info(f"Début du chargement du proxy depuis le fichier {chemin_fichier_csv}")

connexion = None
try:

    # Connexion à la base de données
    connexion = se_connecter_a_la_base_de_donnees(logger)

    # On supprime les données temporaires
    requete = f"DELETE FROM {nom_table}"
    executer_requete(connexion, requete, logger)

    # Ensuite on charge les données
    requete = f"""
        INSERT INTO {nom_table}
        (identifiant, minute, domaine)
        VALUES %s
    """
    copy_from_csv(connexion, requete, chemin_fichier_csv, logger, "\t")

finally:
    # On ferme la connexion
    if connexion is not None:
        fermer_connexion(connexion, logger)
