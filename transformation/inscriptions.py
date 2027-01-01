import configparser
import logging
import psycopg2
import argparse
import sys
import os
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs
from db import se_connecter_a_la_base_de_donnees, fermer_connexion, executer_requete, prefixe_sha256, suffixe_sha256, cursor2csv, executer_requete_select
from courriel import envoyer_courriel

def parse_arguments():
    parser = argparse.ArgumentParser(description='Script pour effectuer les validations et transformations sur les inscriptions')
    return parser.parse_args()


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("transformation/inscriptions.py")

# Les arguments en ligne de commande
args = parse_arguments()

# Le préfixe et le suffixe pour les sha256
prefixe = prefixe_sha256()
suffixe = suffixe_sha256()

try:

    # Connexion à la base de données
    connexion = se_connecter_a_la_base_de_donnees(logger)

    # Travail sur la table temporaire des inscriptions
    logger.info(f"Début de la transformation des données sur les inscriptions")

    # On ne conserve que les inscriptions des événements retenus
    # (la transformation des événements a retiré les événements de test)
    requete = """
        DELETE FROM _tmp_inscriptions
        WHERE event_id NOT IN (SELECT id FROM _tmp_evenements)
    """
    executer_requete(connexion, requete, logger)

    # On copie les informations de _tmp_inscriptions vers inscriptions
    requete = """
        INSERT INTO inscriptions (id, courriel, evenement_id)
        SELECT e.booking_id, e.email, e.event_id
        FROM _tmp_inscriptions e
        ON CONFLICT (id, evenement_id)
        DO UPDATE SET
            courriel = EXCLUDED.courriel,
            usager = NULL,
            discipline = NULL,
            bibliotheque = NULL,
            session = NULL,
            journee = NULL;
    """
    executer_requete(connexion, requete, logger)

    # La journée et la session d'une inscription sont celles de l'événement
    # (la transformation des événements a déjà calculé la session)
    requete = """
        UPDATE inscriptions i
        SET journee = e.journee, session = e.session
        FROM evenements e
        WHERE i.evenement_id = e.id
        AND i.journee IS NULL;
    """
    executer_requete(connexion, requete, logger)

    # On ajoute l'usager, la discipline et la bibliothèque de la discipline si on les a
    requete = """
        UPDATE inscriptions i
        SET usager = c.usager, discipline = c.discipline, bibliotheque = c.bibliotheque
        FROM _clientele_cumul c
        WHERE i.courriel = c.courriel
        AND i.usager IS NULL;
    """
    executer_requete(connexion, requete, logger)

    # Si on ne les a pas, on insère une discipline et une bibliothèque inconnues
    requete = "UPDATE inscriptions SET discipline = 'Inconnue' WHERE usager IS NULL AND discipline IS NULL"
    executer_requete(connexion, requete, logger)
    requete = "UPDATE inscriptions SET bibliotheque = 'Inconnue' WHERE bibliotheque IS NULL"
    executer_requete(connexion, requete, logger)

finally:
    # On ferme la connexion
    fermer_connexion(connexion, logger)
