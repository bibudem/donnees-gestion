import logging
import argparse
import sys
import os
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs
from db import se_connecter_a_la_base_de_donnees, fermer_connexion, executer_requete, prefixe_sha256, suffixe_sha256, executer_requete_select

def parse_arguments():
    parser = argparse.ArgumentParser(description="Script pour transformer les données du proxy: associer les identifiants aux usagers puis compter, par usager et par journée, les minutes et les domaines distincts")
    return parser.parse_args()


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("transformation/proxy.py")

# Les arguments en ligne de commande
args = parse_arguments()

# Le préfixe et le suffixe pour les sha256
prefixe = prefixe_sha256()
suffixe = suffixe_sha256()

connexion = None
try:

    # Connexion à la base de données
    connexion = se_connecter_a_la_base_de_donnees(logger)

    # Travail sur la table temporaire du proxy
    nom_table = "_tmp_proxy"
    logger.info("Début de la transformation des données du proxy")

    # On supprime les lignes dont la minute n'est pas au format aaaa-mm-jj HH:MM (malgré le script d'extraction)
    requete = f"DELETE FROM {nom_table} WHERE minute IS NULL OR NOT (minute ~ '^\\d{{4}}-\\d{{2}}-\\d{{2}} \\d{{2}}:\\d{{2}}$')"
    executer_requete(connexion, requete, logger)

    # (convert_to plutôt que ::bytea: certains identifiants contiennent une barre oblique inverse, que ::bytea interpréterait comme un échappement)
    # Les identifiants du proxy sont des noms d'utilisateur (login) ou des courriels (s'ils contiennent @).
    # On les associe à la clientèle par leur sha256: les courriels avec le courriel, les autres avec le login.
    # L'agrégation se fait après l'association: une personne qui apparaît avec son login et avec son courriel
    # est comptée une seule fois (minutes et domaines distincts sur l'ensemble de ses identifiants).
    ctes = f"""
        identifiants AS (
            SELECT identifiant, sha256(convert_to(concat('{prefixe}', identifiant, '{suffixe}'), 'UTF8'))::varchar AS h
            FROM (SELECT DISTINCT identifiant FROM {nom_table}) d
        ),
        resolu AS (
            SELECT t.identifiant, c.usager, c.courriel, c.discipline, c.bibliotheque, t.minute, t.domaine
            FROM {nom_table} t
            JOIN identifiants i ON i.identifiant = t.identifiant
            JOIN _clientele_cumul c ON c.courriel = i.h
            WHERE POSITION('@' IN t.identifiant) > 0
            UNION ALL
            SELECT t.identifiant, c.usager, c.courriel, c.discipline, c.bibliotheque, t.minute, t.domaine
            FROM {nom_table} t
            JOIN identifiants i ON i.identifiant = t.identifiant
            JOIN _clientele_cumul c ON c.usager = i.h
            WHERE POSITION('@' IN t.identifiant) = 0
        )
    """

    # On garde dans le journal la part des identifiants qu'on a pu associer à un usager
    # (les autres, comme le personnel ou les personnes externes, ne sont pas conservés)
    requete = f"""
        WITH {ctes}
        SELECT
            (SELECT COUNT(*) FROM identifiants),
            (SELECT COUNT(DISTINCT identifiant) FROM resolu)
    """
    with connexion.cursor() as cursor:
        executer_requete_select(cursor, requete, logger)
        total, associes = cursor.fetchone()
        if total > 0:
            logger.info(f"Proxy: {associes} identifiants sur {total} associés à un usager ({round(100.0 * associes / total, 1)} %)")
        else:
            logger.warning("Proxy: aucune donnée à transformer")

    # On remplace les données des journées présentes dans les données temporaires,
    # pour pouvoir relancer le traitement d'une période sans créer de doublons
    requete = f"""
        DELETE FROM proxy
        WHERE journee IN (SELECT DISTINCT CAST(LEFT(minute, 10) AS DATE) FROM {nom_table})
    """
    executer_requete(connexion, requete, logger)

    # On compte, par usager et par journée, les minutes et les domaines distincts.
    # Si l'usager n'a pas de discipline, on inscrit une discipline inconnue.
    # La session est la date de début: 1er janvier (mois 1 à 4), 1er mai (5 à 8) ou 1er septembre (9 à 12).
    requete = f"""
        INSERT INTO proxy
        (usager, courriel, discipline, bibliotheque, session, journee, nb_minutes, nb_domaines)
        WITH {ctes}
        SELECT
            usager,
            courriel,
            COALESCE(discipline, 'Inconnue'),
            COALESCE(bibliotheque, 'Inconnue'),
            CASE
                WHEN EXTRACT(MONTH FROM journee) >= 9 THEN MAKE_DATE(EXTRACT(YEAR FROM journee)::INTEGER, 9, 1)
                WHEN EXTRACT(MONTH FROM journee) >= 5 THEN MAKE_DATE(EXTRACT(YEAR FROM journee)::INTEGER, 5, 1)
                ELSE MAKE_DATE(EXTRACT(YEAR FROM journee)::INTEGER, 1, 1)
            END,
            journee,
            nb_minutes,
            nb_domaines
        FROM (
            SELECT
                usager, courriel, discipline, bibliotheque,
                CAST(LEFT(minute, 10) AS DATE) AS journee,
                COUNT(DISTINCT minute) AS nb_minutes,
                COUNT(DISTINCT domaine) AS nb_domaines
            FROM resolu
            GROUP BY usager, courriel, discipline, bibliotheque, CAST(LEFT(minute, 10) AS DATE)
        ) agg
    """
    executer_requete(connexion, requete, logger)

    # On supprime les données temporaires (elles contiennent des identifiants d'usagers)
    requete = f"DELETE FROM {nom_table}"
    executer_requete(connexion, requete, logger)

finally:
    # On ferme la connexion
    if connexion is not None:
        fermer_connexion(connexion, logger)
