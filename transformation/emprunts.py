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
    parser = argparse.ArgumentParser(description='Script pour effectuer les validations et transformations sur les emprunts de documents dans l\'entrepôt')
    return parser.parse_args()


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("transformation/emprunts.py")

# Les arguments en ligne de commande
args = parse_arguments()

# Le préfixe et le suffixe pour les sha256
prefixe = prefixe_sha256()
suffixe = suffixe_sha256()

try:

    # Connexion à la base de données
    connexion = se_connecter_a_la_base_de_donnees(logger)

    # Travail sur la table temporaire des emprunts
    nom_table = "_tmp_emprunts"
    logger.info(f"Début de la transformation des données d'emprunts de documents")

    # On vérifie si certaines dates ne correspondent pas au format aaaa-mm-jj HH:MM:SS
    # (malgré le script d'extraction); on prévient par courriel et on ignore ces lignes
    requete = f"""
        SELECT cb_document, bibliotheque_pret, date
        FROM {nom_table}
        WHERE date IS NOT NULL AND date <> '' AND NOT (date ~ '^\\d{{4}}-\\d{{2}}-\\d{{2}} \\d{{2}}:\\d{{2}}:\\d{{2}}$')
    """
    with connexion.cursor() as cursor:
        executer_requete_select(cursor, requete, logger)
        resultats = cursor.fetchall()
        if (cursor.rowcount > 0):
            noms_colonnes = [desc[0] for desc in cursor.description]
            res = cursor2csv(resultats, noms_colonnes)
            intro = """
La vérification des emprunts a identifié des dates incorrectes. Ces emprunts ne sont pas conservés.

Vous devez vérifier les données ci-dessous.


"""
            envoyer_courriel("Entrepôt de données - Dates incorrectes pour les emprunts", intro + res, logger)

    # On supprime les lignes sans date ou avec une date incorrecte
    requete = f"DELETE FROM {nom_table} WHERE date IS NULL OR NOT (date ~ '^\\d{{4}}-\\d{{2}}-\\d{{2}} \\d{{2}}:\\d{{2}}:\\d{{2}}$')"
    executer_requete(connexion, requete, logger)

    # On supprime les emprunts des usagers d'autres institutions
    requete = f"""
        DELETE FROM {nom_table}
        WHERE COALESCE(institution_usager, '') <> ''
        AND institution_usager NOT LIKE '%Université de Montréal%'
    """
    executer_requete(connexion, requete, logger)

    # Les documents d'autres institutions sont comptés, mais on ne veut pas savoir d'où ils viennent:
    # on remplace le lieu d'emprunt par un seul terme
    requete = f"""
        UPDATE {nom_table}
        SET bibliotheque_pret = 'Bibliothèque extérieure'
        WHERE COALESCE(institution_doc, '') <> ''
        AND institution_doc NOT LIKE '%Université de Montréal%'
    """
    executer_requete(connexion, requete, logger)

    # On vérifie si on a les bons noms de bibliothèque
    requete = f"SELECT t.bibliotheque_pret FROM {nom_table} t WHERE t.bibliotheque_pret NOT IN (SELECT s.rejeter FROM _synonymes s WHERE s.domaine = 'Emprunts') GROUP BY t.bibliotheque_pret"
    with connexion.cursor() as cursor:
        executer_requete_select(cursor, requete, logger)
        resultats = cursor.fetchall()
        if (cursor.rowcount > 0):
            # On doit maintenant les retourner en courriel
            noms_colonnes = [desc[0] for desc in cursor.description]
            res = cursor2csv(resultats, noms_colonnes)
            intro = """
La vérification des bibliothèques d'emprunt de documents a identifié de nouvelles bibliothèques non prises en charge.

Vous devez vérifier la table _synonymes pour ajouter les noms ci-dessous.


"""
            envoyer_courriel("Entrepôt de données - Nouvelles bibliothèques pour les emprunts", intro + res, logger)
            sys.exit(1)

    # On corrige les noms de bibliothèque
    requete = f"""
        UPDATE {nom_table} t
        SET bibliotheque_pret = s.accepter
        FROM _synonymes s
        WHERE t.bibliotheque_pret = s.rejeter
        AND s.domaine = 'Emprunts'
    """
    executer_requete(connexion, requete, logger)

    # On remplace les emprunts des journées présentes dans les données temporaires,
    # pour pouvoir relancer le traitement d'une période sans créer de doublons
    requete = f"""
        DELETE FROM emprunts
        WHERE journee IN (SELECT DISTINCT CAST(date AS DATE) FROM {nom_table})
    """
    executer_requete(connexion, requete, logger)

    # On va copier les données temporaires dans la table finale.
    # Si on ne trouve pas l'usager dans la clientèle, on insère une discipline inconnue.
    requete = f"""
        INSERT INTO emprunts
        (usager, courriel, discipline, bibliotheque, journee, lieu)
        SELECT
            c.usager,
            c.courriel,
            COALESCE(c.discipline, 'Inconnue'),
            c.bibliotheque,
            CAST(t.date AS DATE),
            t.bibliotheque_pret
        FROM {nom_table} t
        LEFT JOIN _clientele_cumul c ON c.codebarres = sha256(concat('{prefixe}', t.cb_usager, '{suffixe}')::bytea)::varchar
    """
    executer_requete(connexion, requete, logger)

    # On va inscrire la donnée de session depuis la date
    requete = """
        UPDATE emprunts
        SET session = 
            CASE
                WHEN EXTRACT(MONTH FROM journee) >= 9 THEN MAKE_DATE(EXTRACT(YEAR FROM journee)::INTEGER, 9, 1)
                WHEN EXTRACT(MONTH FROM journee) >= 5 THEN MAKE_DATE(EXTRACT(YEAR FROM journee)::INTEGER, 5, 1)
                ELSE MAKE_DATE(EXTRACT(YEAR FROM journee)::INTEGER, 1, 1)
            END
        WHERE session IS NULL;
    """
    executer_requete(connexion, requete, logger)

    # On supprime les données temporaires (elles contiennent des codes à barres)
    requete = f"DELETE FROM {nom_table}"
    executer_requete(connexion, requete, logger)

finally:
    # On ferme la connexion
    fermer_connexion(connexion, logger)
