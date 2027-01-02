import configparser
import logging
import psycopg2
import argparse
import sys
import os
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs
from db import se_connecter_a_la_base_de_donnees, fermer_connexion, executer_requete

def parse_arguments():
    parser = argparse.ArgumentParser(description='Script pour fusionner les demandes de référence, de soutien à la recherche et de clavardage dans l\'entrepôt')
    return parser.parse_args()


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("transformation/demandes.py")

# Les arguments en ligne de commande
args = parse_arguments()

try:

    # Connexion à la base de données
    connexion = se_connecter_a_la_base_de_donnees(logger)

    logger.info(f"Début de la transformation des données de demandes de référence, de soutien à la recherche et de clavardage")

    # Les demandes de référence: on remplace les modalités vides par NULL
    requete = "UPDATE _tmp_reference SET modalite = NULL WHERE modalite = ''"
    executer_requete(connexion, requete, logger)

    # Les demandes de référence: un type d'intervention non saisi devient "Non précisé"
    requete = "UPDATE _tmp_reference SET type_intervention = 'Non précisé' WHERE type_intervention IS NULL OR type_intervention = ''"
    executer_requete(connexion, requete, logger)

    # Les demandes de soutien à la recherche: on harmonise la modalité avec celle de la référence
    requete = "UPDATE _tmp_soutien_recherche SET modalite_reception = 'Non virtuel' WHERE modalite_reception = 'Non-virtuel'"
    executer_requete(connexion, requete, logger)

    # Les demandes de soutien à la recherche: les valeurs "Autre (préciser dans le champ Note interne)",
    # avec ou sans espace superflue, deviennent toutes "Autre"
    for colonne in ("type_service", "statut_demandeur", "faculte_demandeur"):
        requete = f"UPDATE _tmp_soutien_recherche SET {colonne} = 'Autre' WHERE {colonne} LIKE 'Autre (%'"
        executer_requete(connexion, requete, logger)

    # On copie les demandes de référence dans la table finale
    # (les champs propres au soutien à la recherche restent vides)
    requete = """
        INSERT INTO demandes
        (source, id, journee, unite, type_intervention, modalite)
        SELECT
            'reference',
            transaction_id,
            CAST(created AS DATE),
            unites,
            type_intervention,
            modalite
        FROM _tmp_reference
        ON CONFLICT (source, id)
        DO UPDATE SET
            journee = EXCLUDED.journee,
            unite = EXCLUDED.unite,
            type_intervention = EXCLUDED.type_intervention,
            modalite = EXCLUDED.modalite,
            niveau_service = NULL,
            type_service = NULL,
            statut_demandeur = NULL,
            faculte_demandeur = NULL,
            demande_iag = NULL,
            collaborateurs_internes = NULL,
            session = NULL;
    """
    executer_requete(connexion, requete, logger)

    # On copie les demandes de soutien à la recherche dans la table finale
    # Le type d'intervention est une constante
    requete = """
        INSERT INTO demandes
        (source, id, journee, unite, type_intervention, modalite, niveau_service, type_service,
         statut_demandeur, faculte_demandeur, demande_iag, collaborateurs_internes)
        SELECT
            'soutien-recherche',
            transaction_id,
            CAST(created AS DATE),
            unite_repondeur,
            'Soutien à la recherche',
            modalite_reception,
            niveau_service,
            type_service,
            statut_demandeur,
            faculte_demandeur,
            demande_iag,
            collaborateurs_internes
        FROM _tmp_soutien_recherche
        ON CONFLICT (source, id)
        DO UPDATE SET
            journee = EXCLUDED.journee,
            unite = EXCLUDED.unite,
            type_intervention = EXCLUDED.type_intervention,
            modalite = EXCLUDED.modalite,
            niveau_service = EXCLUDED.niveau_service,
            type_service = EXCLUDED.type_service,
            statut_demandeur = EXCLUDED.statut_demandeur,
            faculte_demandeur = EXCLUDED.faculte_demandeur,
            demande_iag = EXCLUDED.demande_iag,
            collaborateurs_internes = EXCLUDED.collaborateurs_internes,
            session = NULL;
    """
    executer_requete(connexion, requete, logger)

    # Les clavardages: les sujets vides deviennent NULL
    requete = "UPDATE _tmp_clavardage SET sujets = NULL WHERE sujets = ''"
    executer_requete(connexion, requete, logger)

    # On copie les clavardages dans la table finale
    # Le type d'intervention et la modalité sont des constantes (un clavardage est toujours virtuel),
    # les champs qui n'existent pas pour les clavardages restent vides
    requete = """
        INSERT INTO demandes
        (source, id, journee, type_intervention, modalite, duree)
        SELECT
            'clavardage',
            chat_id,
            journee,
            'Clavardage',
            'Virtuel',
            duree
        FROM _tmp_clavardage
        ON CONFLICT (source, id)
        DO UPDATE SET
            journee = EXCLUDED.journee,
            type_intervention = EXCLUDED.type_intervention,
            modalite = EXCLUDED.modalite,
            duree = EXCLUDED.duree,
            session = NULL;
    """
    executer_requete(connexion, requete, logger)

    # On va inscrire la donnée de session depuis la date
    requete = """
        UPDATE demandes
        SET session = 
            CASE
                WHEN EXTRACT(MONTH FROM journee) >= 9 THEN MAKE_DATE(EXTRACT(YEAR FROM journee)::INTEGER, 9, 1)
                WHEN EXTRACT(MONTH FROM journee) >= 5 THEN MAKE_DATE(EXTRACT(YEAR FROM journee)::INTEGER, 5, 1)
                ELSE MAKE_DATE(EXTRACT(YEAR FROM journee)::INTEGER, 1, 1)
            END
        WHERE session IS NULL;
    """
    executer_requete(connexion, requete, logger)

    # La clé qui relie demandes et demandes_sujets (source et id ensemble)
    requete = "UPDATE demandes SET cle_demande = source || '-' || id WHERE cle_demande IS NULL"
    executer_requete(connexion, requete, logger)

    # Les sujets des clavardages: une ligne par clavardage et par sujet (les sujets sont séparés par des virgules).
    # On remplace les sujets des clavardages présents dans la table temporaire.
    # Les étiquettes techniques du système source ne décrivent pas le contenu: on ne les conserve pas.
    # Un clavardage sans sujet (ou seulement des étiquettes techniques) reçoit le sujet « Non précisé ».
    etiquettes_techniques = "('closed_by_merge', 'Product:Web')"
    requete = """
        DELETE FROM demandes_sujets
        WHERE cle_demande IN (SELECT 'clavardage-' || chat_id FROM _tmp_clavardage)
    """
    executer_requete(connexion, requete, logger)

    requete = f"""
        INSERT INTO demandes_sujets (cle_demande, sujet, journee, session)
        SELECT d.cle_demande, s.sujet, d.journee, d.session
        FROM demandes d
        JOIN (
            SELECT chat_id, trim(t) AS sujet
            FROM _tmp_clavardage, regexp_split_to_table(COALESCE(sujets, ''), ',') AS t
            WHERE trim(t) <> '' AND trim(t) NOT IN {etiquettes_techniques}
            UNION
            SELECT chat_id, 'Non précisé'
            FROM _tmp_clavardage c
            WHERE NOT EXISTS (
                SELECT 1 FROM regexp_split_to_table(COALESCE(c.sujets, ''), ',') AS t
                WHERE trim(t) <> '' AND trim(t) NOT IN {etiquettes_techniques}
            )
        ) s ON d.source = 'clavardage' AND d.id = s.chat_id
    """
    executer_requete(connexion, requete, logger)

finally:
    # On ferme la connexion
    fermer_connexion(connexion, logger)
