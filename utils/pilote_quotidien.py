# Script qui lance l'extraction, le chargement et la transformation
# des données quotidiennes dans l'entrepôt de données
from datetime import datetime, timedelta
import argparse
import os
import glob
import sys
import subprocess
import configparser
import logging
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs


# Les fonctions utilisées dans le script
def parse_arguments():
    parser = argparse.ArgumentParser(description="Script qui pilote l'extraction, le chargement et la transformation des données quotidiennes dans l\'entrepôt")
    parser.add_argument('--dossier_temp', required=True, help='Chemin du dossier temporaire pour la sortie des fichiers')
    parser.add_argument('--jours_demandes', type=int, default=30, help='Nombre de jours (jusqu\'à la veille) repris à chaque exécution pour la référence et le soutien à la recherche (1 à 31, 30 par défaut)')
    return parser.parse_args()

# Configuration du journal
initialisation_logs()
logger = logging.getLogger("utils/pilote_quotidien.py")
logger.info("Début de l'exécution du script quotidien")

# Les arguments et le fichier de config
args = parse_arguments()
config = configparser.ConfigParser()
config.read('_config.ini')

# On s'assure qu'on peut écrire dans le dossier de sortie, sinon on quitte
dossier_sortie = os.path.abspath(args.dossier_temp)
if not (os.path.exists(dossier_sortie) and os.path.isdir(dossier_sortie) and os.access(dossier_sortie, os.W_OK)):
    logger.error("Impossible d'écrire dans le dossier " + dossier_sortie)
    sys.exit(1)

journee_actuelle = datetime.now().strftime("%Y-%m-%d")

####################
# Fichiers Synchro #
####################

# On vérifie d'abord si on a les fichiers Synchro de la veille
chemin_fichier_synchro_ac = config['quotidien']['synchro_ac']
chemin_fichier_synchro_rh = config['quotidien']['synchro_rh']

# On va s'assurer qu'on a les fichiers
if (os.path.isfile(chemin_fichier_synchro_ac) and os.path.isfile(chemin_fichier_synchro_rh)):
    # On a les fichiers, on vérifie leur date
    jour_synchro_ac = datetime.fromtimestamp(os.path.getmtime(chemin_fichier_synchro_ac)).date().strftime("%Y-%m-%d")
    jour_synchro_rh = datetime.fromtimestamp(os.path.getmtime(chemin_fichier_synchro_rh)).date().strftime("%Y-%m-%d")
    if (jour_synchro_rh == jour_synchro_ac and jour_synchro_ac == journee_actuelle):
        # On a les bonnes dates de fichier, on peut procéder
        # Extraction des fichiers, d'abord les étudiants
        journee_extraction = (datetime.strptime(journee_actuelle, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
        fichier_csv_ac = f"{dossier_sortie}{os.path.sep}synchro_ac-{journee_extraction}.csv"
        script = "extraction/etudiants.py"
        resultat = subprocess.run(["python", script, "--fichier_entree", chemin_fichier_synchro_ac, "--fichier_sortie", fichier_csv_ac], capture_output=True, text=True)
        if (resultat.returncode > 0):
            # On traite l'erreur mais on ne poursuit pas ce traitement
            logger.error("Erreur dans l'extraction des données de Synchro académique : " + resultat.stderr)
        else:
            # On poursuit avec le fichier du personnel
            fichier_csv_rh = f"{dossier_sortie}{os.path.sep}synchro_rh-{journee_extraction}.csv"
            script = "extraction/personnel.py"
            resultat = subprocess.run(["python", script, "--fichier_entree", chemin_fichier_synchro_rh, "--fichier_sortie", fichier_csv_rh], capture_output=True, text=True)
            if (resultat.returncode > 0):
                # On traite l'erreur mais on ne poursuit pas ce traitement
                logger.error("Erreur dans l'extraction des données de Synchro RH : " + resultat.stderr)
            else:
                # On poursuit avec le chargement des étudiants
                journee_chargement = (datetime.strptime(journee_actuelle, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
                script = "chargement/etudiants.py"
                resultat = subprocess.run(["python", script, "--jour", journee_chargement, "--fichier", fichier_csv_ac], capture_output=True, text=True)
                if (resultat.returncode > 0):
                    # On traite l'erreur mais on ne poursuit pas ce traitement
                    logger.error("Erreur dans le chargement des données de Synchro académique : " + resultat.stderr)
                else:
                    # On poursuit avec le chargement du personnel
                    script = "chargement/personnel.py"
                    resultat = subprocess.run(["python", script, "--jour", journee_chargement, "--fichier", fichier_csv_rh], capture_output=True, text=True)
                    if (resultat.returncode > 0):
                        # On traite l'erreur mais on ne poursuit pas ce traitement
                        logger.error("Erreur dans le chargement des données de Synchro RH : " + resultat.stderr)
                    else:
                        # On poursuit avec la transformation, étudiants et personnel
                        script = "transformation/clienteles.py"
                        resultat = subprocess.run(["python", script], capture_output=True, text=True)
                        if (resultat.returncode > 0):
                            # On traite l'erreur mais on ne poursuit pas ce traitement
                            logger.error("Erreur dans la transformation des données de clientèles : " + resultat.stderr)
    else:
        logger.error("Erreur de date dans les fichiers Synchro: " + jour_synchro_ac + ", " + jour_synchro_rh + " mais " + journee_actuelle + " attendu")
else:
    # Les fichiers Synchro ne sont pas accessibles 
    logger.error("Impossible de lire les fichiers Synchro " + chemin_fichier_synchro_rh + " ou " + chemin_fichier_synchro_ac)

##########################
# Réservations de salles #
##########################
# Principe: on extrait, charge et transforme les données de la veille

# Extraction des données
journee_extraction = (datetime.strptime(journee_actuelle, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
fichier_csv = f"{dossier_sortie}{os.path.sep}reservations-{journee_extraction}.csv"
script = "extraction/salles-reservations.py"
resultat = subprocess.run(["python", script, "--date_debut", journee_extraction, "--date_fin", journee_extraction, "--fichier_sortie", fichier_csv], capture_output=True, text=True)
if (resultat.returncode > 0):
    # On traite l'erreur mais on ne poursuit pas ce traitement
    logger.error("Erreur dans l'extraction des données des réservations de salles : " + resultat.stderr)
else:
    # On poursuit avec le chargement
    script = "chargement/reservations.py"
    resultat = subprocess.run(["python", script, "--fichier", fichier_csv], capture_output=True, text=True)
    if (resultat.returncode > 0):
        # On traite l'erreur mais on ne poursuit pas ce traitement
        logger.error("Erreur dans le chargement des données des réservations de salles : " + resultat.stderr)
    else:
        # On poursuit avec la transformation
        script = "transformation/reservations.py"
        resultat = subprocess.run(["python", script], capture_output=True, text=True)
        if (resultat.returncode > 0):
            # On traite l'erreur
            logger.error("Erreur dans la transformation des données des réservations de salle : " + resultat.stderr)


##############################
# Événements et inscriptions #
##############################
# Principe: on extrait, charge et transforme les données de la veille

# Extraction des données
journee_extraction = (datetime.strptime(journee_actuelle, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
fichier_csv = f"{dossier_sortie}{os.path.sep}evenements-{journee_extraction}"
script = "extraction/evenements_inscriptions.py"
resultat = subprocess.run(["python", script, "--date_debut", journee_extraction, "--date_fin", journee_extraction, "--fichier_sortie", fichier_csv], capture_output=True, text=True)
if (resultat.returncode > 0):
    # On traite l'erreur mais on ne poursuit pas ce traitement
    logger.error("Erreur dans l'extraction des données des événements et inscriptions : " + resultat.stderr)
else:
    # On charge d'abord les événements et les inscriptions: la transformation
    # des événements lit les inscriptions pour calculer le nombre de participants
    script = "chargement/evenements.py"
    resultat_evenements = subprocess.run(["python", script, "--fichier", fichier_csv + "_evenements.csv"], capture_output=True, text=True)
    if (resultat_evenements.returncode > 0):
        logger.error("Erreur dans le chargement des données des événements : " + resultat_evenements.stderr)

    script = "chargement/inscriptions.py"
    resultat_inscriptions = subprocess.run(["python", script, "--fichier", fichier_csv + "_inscriptions.csv"], capture_output=True, text=True)
    if (resultat_inscriptions.returncode > 0):
        logger.error("Erreur dans le chargement des données des inscriptions : " + resultat_inscriptions.stderr)

    # Les transformations ne sont lancées que si les deux chargements ont réussi
    if (resultat_evenements.returncode == 0 and resultat_inscriptions.returncode == 0):
        # D'abord les événements (qui retire les événements de test), puis les inscriptions
        script = "transformation/evenements.py"
        resultat = subprocess.run(["python", script], capture_output=True, text=True)
        if (resultat.returncode > 0):
            # On traite l'erreur mais on ne poursuit pas ce traitement
            logger.error("Erreur dans la transformation des données des événements : " + resultat.stderr)
        else:
            script = "transformation/inscriptions.py"
            resultat = subprocess.run(["python", script], capture_output=True, text=True)
            if (resultat.returncode > 0):
                logger.error("Erreur dans la transformation des inscriptions : " + resultat.stderr)

###############################
# Fréquentation et occupation #
###############################
# Principe: on extrait, charge et transforme les données de la veille

# Extraction des données
journee_extraction = (datetime.strptime(journee_actuelle, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
fichier_csv = f"{dossier_sortie}{os.path.sep}comptepersonnes-{journee_extraction}"
script = "extraction/frequentation.py"
resultat = subprocess.run(["python", script, "--date_debut", journee_extraction, "--date_fin", journee_extraction, "--fichier_sortie", fichier_csv], capture_output=True, text=True)
if (resultat.returncode > 0):
    # On traite l'erreur mais on ne poursuit pas ce traitement
    logger.error("Erreur dans l'extraction des données de fréquentation : " + resultat.stderr)
else:
    # On poursuit avec le chargement
    script = "chargement/frequentation.py"
    resultat = subprocess.run(["python", script, "--fichier_freq", fichier_csv + "_frequentation.csv", "--fichier_occ", fichier_csv + "_occupation.csv"], capture_output=True, text=True)
    if (resultat.returncode > 0):
        # On traite l'erreur mais on ne poursuit pas ce traitement
        logger.error("Erreur dans le chargement des données de fréquentation : " + resultat.stderr)
    else:
        # On poursuit avec la transformation
        script = "transformation/frequentation_occupation.py"
        resultat = subprocess.run(["python", script], capture_output=True, text=True)
        if (resultat.returncode > 0):
            # On traite l'erreur
            logger.error("Erreur dans la transformation des données de fréquentation : " + resultat.stderr)


########################################
# Sessions sur les ordinateurs publics #
########################################
# Principe: on extrait, charge et transforme les données de la veille

# Extraction des données
journee_extraction = (datetime.strptime(journee_actuelle, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
fichier_csv = f"{dossier_sortie}{os.path.sep}ordinateurs-{journee_extraction}.csv"
script = "extraction/ordinateurs.py"
resultat = subprocess.run(["python", script, "--date_debut", journee_extraction, "--date_fin", journee_extraction, "--fichier_sortie", fichier_csv], capture_output=True, text=True)
if (resultat.returncode > 0):
    # On traite l'erreur mais on ne poursuit pas ce traitement
    logger.error("Erreur dans l'extraction des données des ordinateurs publics : " + resultat.stderr)
else:
    # On poursuit avec le chargement
    script = "chargement/ordinateurs.py"
    resultat = subprocess.run(["python", script, "--fichier", fichier_csv], capture_output=True, text=True)
    if (resultat.returncode > 0):
        # On traite l'erreur mais on ne poursuit pas ce traitement
        logger.error("Erreur dans le chargement des données des ordinateurs publics : " + resultat.stderr)
    else:
        # On poursuit avec la transformation
        script = "transformation/ordinateurs.py"
        resultat = subprocess.run(["python", script], capture_output=True, text=True)
        if (resultat.returncode > 0):
            # On traite l'erreur
            logger.error("Erreur dans la transformation des données des ordinateurs publics : " + resultat.stderr)

#####################################################
# Demandes de référence et de soutien à la recherche #
#####################################################
# Principe: ces transactions sont saisies à la main dans le système source, parfois plusieurs jours après
# la demande réelle, et elles peuvent être corrigées après coup. On ne peut donc pas se limiter à la veille:
# à chaque exécution, on reprend les N derniers jours (30 par défaut, jusqu'à la veille).
# Sans risque de doublon: la transformation met à jour une demande déjà connue (clé source + id) au lieu de l'ajouter.
# L'API n'accepte qu'un mois à la fois: N est limité à 31 jours.
# Les clavardages ne sont pas traités ici (export manuel).

jours_demandes = max(1, min(args.jours_demandes, 31))
fin_demandes = (datetime.strptime(journee_actuelle, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
debut_demandes = (datetime.strptime(fin_demandes, "%Y-%m-%d") - timedelta(days=jours_demandes - 1)).strftime("%Y-%m-%d")
demandes_chargees = []
fichiers_demandes = []
for source, section in (("reference", "reference"), ("soutien-recherche", "soutien-recherche")):
    if not (config.has_section(section) and config[section].get('url')):
        logger.info(f"L'accès à l'API {section} n'est pas configuré: cette source de demandes n'est pas traitée")
        continue
    fichier_csv = f"{dossier_sortie}{os.path.sep}{source}-{debut_demandes}_{fin_demandes}.csv"
    fichiers_demandes.append(fichier_csv)
    script = f"extraction/{source}.py"
    resultat = subprocess.run(["python", script, "--date_debut", debut_demandes, "--date_fin", fin_demandes, "--fichier_sortie", fichier_csv], capture_output=True, text=True)
    if (resultat.returncode > 0):
        # On traite l'erreur mais on ne poursuit pas cette source
        logger.error(f"Erreur dans l'extraction des demandes ({source}) : " + resultat.stderr)
        continue
    script = f"chargement/{source}.py"
    resultat = subprocess.run(["python", script, "--fichier", fichier_csv], capture_output=True, text=True)
    if (resultat.returncode > 0):
        logger.error(f"Erreur dans le chargement des demandes ({source}) : " + resultat.stderr)
    else:
        demandes_chargees.append(source)

# Une seule transformation pour les deux sources (si une source a échoué, ses anciennes données temporaires
# sont simplement remises à jour telles quelles: sans effet)
if demandes_chargees:
    script = "transformation/demandes.py"
    resultat = subprocess.run(["python", script], capture_output=True, text=True)
    if (resultat.returncode > 0):
        logger.error("Erreur dans la transformation des données de demandes : " + resultat.stderr)
    else:
        logger.info(f"Demandes ({', '.join(demandes_chargees)}) du {debut_demandes} au {fin_demandes} mises à jour")
        # Ces fichiers ne contiennent pas de données personnelles: on les supprime pour ne pas les accumuler
        for fichier in fichiers_demandes:
            if os.path.exists(fichier):
                os.remove(fichier)

#######################
# Fichiers d'emprunts #
#######################
# Principe: le système d'emprunts dépose chaque jour un fichier emprunts.aaaa-mm-jj-HH-MM-SS.txt
# (aaaa-mm-jj = jour de l'export) qui contient les emprunts de la journée précédente.
# On traite le fichier de la veille, comme pour les autres sources.

# Le dossier est facultatif: s'il n'est pas configuré, on ne fait rien
dossier_emprunts = config.get('quotidien', 'emprunts', fallback='')

if dossier_emprunts and os.path.isdir(dossier_emprunts):
    journee_precedente = (datetime.strptime(journee_actuelle, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
    fichiers = sorted(glob.glob(os.path.join(dossier_emprunts, f"emprunts.{journee_precedente}-*.txt")))

    if fichiers:
        # S'il y en a plus d'un (reprise de l'export), on prend le plus récent
        fichier_emprunts = fichiers[-1]
        fichier_csv_emprunts = f"{dossier_sortie}{os.path.sep}emprunts-{journee_precedente}.csv"
        script = "extraction/emprunts.py"
        resultat = subprocess.run(["python", script, "--fichier_entree", fichier_emprunts, "--fichier_sortie", fichier_csv_emprunts], capture_output=True, text=True)
        if (resultat.returncode > 0):
            # On traite l'erreur mais on ne poursuit pas ce traitement
            logger.error("Erreur dans l'extraction des données d'emprunts : " + resultat.stderr)
        else:
            # On poursuit avec le chargement des emprunts
            script = "chargement/emprunts.py"
            resultat = subprocess.run(["python", script, "--fichier", fichier_csv_emprunts], capture_output=True, text=True)
            if (resultat.returncode > 0):
                # On traite l'erreur mais on ne poursuit pas ce traitement
                logger.error("Erreur dans le chargement des données d'emprunts : " + resultat.stderr)
            else:
                # On poursuit avec la transformation des emprunts
                script = "transformation/emprunts.py"
                resultat = subprocess.run(["python", script], capture_output=True, text=True)
                if (resultat.returncode > 0):
                    # On traite l'erreur
                    logger.error("Erreur dans la transformation des données d'emprunts : " + resultat.stderr)
                else:
                    # Le CSV contient les codes à barres en clair: on le supprime une fois la transformation réussie
                    if os.path.exists(fichier_csv_emprunts):
                        os.remove(fichier_csv_emprunts)
    else:
        logger.error("Aucun fichier d'emprunts trouvé dans " + dossier_emprunts + " pour l'export du " + journee_precedente)
else:
    logger.error("Le dossier des emprunts n'existe pas ou n'est pas configuré: " + str(dossier_emprunts))


#########
# Proxy #
#########
# Principe: on lit le journal du proxy (Squid) de la veille, publié en HTTPS sous la forme
# <adresse de base>/squid-accesslog-aaaammjj.bz2 (ex.: le 15 juillet 2026, on lit <adresse de base>/squid-accesslog-20260714.bz2).
# Le fichier est lu et décompressé directement depuis le réseau: il n'est pas enregistré sur le disque.
# Paramètres de la section [quotidien] de _config.ini:
#   proxy = adresse de base (ex.: https://mon.domaine.com/proxy/)
#   proxy_utilisateur et proxy_mot_de_passe (facultatifs): si l'accès demande une authentification
adresse_proxy = config.get('quotidien', 'proxy', fallback='').strip()

if adresse_proxy:
    journee_precedente = (datetime.strptime(journee_actuelle, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
    url_proxy = adresse_proxy.rstrip("/") + "/squid-accesslog-" + journee_precedente.replace("-", "") + ".bz2"
    fichier_csv_proxy = f"{dossier_sortie}{os.path.sep}proxy-{journee_precedente}.csv"
    script = "extraction/proxy.py"
    resultat = subprocess.run(["python", script, "--fichier_entree", url_proxy, "--fichier_sortie", fichier_csv_proxy, "--date_debut", journee_precedente, "--date_fin", journee_precedente], capture_output=True, text=True)
    if (resultat.returncode > 0):
        # On traite l'erreur mais on ne poursuit pas ce traitement
        logger.error("Erreur dans l'extraction des données du proxy : " + resultat.stderr)
    else:
        # On poursuit avec le chargement
        script = "chargement/proxy.py"
        resultat = subprocess.run(["python", script, "--fichier", fichier_csv_proxy], capture_output=True, text=True)
        if (resultat.returncode > 0):
            # On traite l'erreur mais on ne poursuit pas ce traitement
            logger.error("Erreur dans le chargement des données du proxy : " + resultat.stderr)
        else:
            # On poursuit avec la transformation
            script = "transformation/proxy.py"
            resultat = subprocess.run(["python", script], capture_output=True, text=True)
            if (resultat.returncode > 0):
                # On traite l'erreur
                logger.error("Erreur dans la transformation des données du proxy : " + resultat.stderr)
            else:
                # Le CSV contient des identifiants d'usagers en clair: on le supprime une fois la transformation réussie
                if os.path.exists(fichier_csv_proxy):
                    os.remove(fichier_csv_proxy)
else:
    logger.info("L'adresse du proxy n'est pas configurée: le proxy n'est pas traité")
