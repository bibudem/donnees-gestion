import argparse
import base64
import bz2
import configparser
import csv
import gzip
import io
import logging
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs

# Les serveurs de l'institution (surveillance et tests du proxy): leurs requêtes ne sont pas de l'activité d'usagers
HOTES_EXCLUS = {"proxy.bib.umontreal.ca", "testproxy.umontreal.ca"}

# Domaines (sans les sous-domaines) qui s'ajoutent à presque toutes les utilisations sans refléter un choix de l'usager
# (résolution de DOI, LibKey, ressources techniques de ScienceDirect). Ils ne sont comptés ni dans les minutes ni dans les domaines.
DOMAINES_IGNORES = {"doi.org", "thirdiron.com", "sciencedirectassets.com", "els-cdn.com"}

# Suffixes publics à plusieurs niveaux, pour retrouver le domaine «de base» (ex.: soquij.qc.ca, bbc.co.uk)
SUFFIXES_2 = {"qc.ca", "gc.ca", "on.ca", "co.uk", "ac.uk", "org.uk", "gov.uk", "com.au", "edu.au", "com.br", "co.jp", "co.nz"}
SUFFIXES_3 = {"gouv.qc.ca"}

MOIS = {"Jan": "01", "Feb": "02", "Mar": "03", "Apr": "04", "May": "05", "Jun": "06",
        "Jul": "07", "Aug": "08", "Sep": "09", "Oct": "10", "Nov": "11", "Dec": "12"}

# Format Squid: ip domaine utilisateur [jj/Mmm/aaaa:HH:MM:SS fuseau] "METHODE url protocole" statut ...
ligne_log = re.compile(r'^(\S+) (\S+) (\S+) \[(\d{2})/([A-Za-z]{3})/(\d{4}):(\d{2}):(\d{2}):\d{2} [+-]\d{4}\] "(\S+) (\S+)[^"]*" (\d+)')
format_date = re.compile(r'^\d{4}-\d{2}-\d{2}$')
adresse_ip = re.compile(r'^\d{1,3}(\.\d{1,3}){3}$')


def parse_arguments():
    parser = argparse.ArgumentParser(description="Script pour lire un ou plusieurs journaux Squid (proxy) et produire un fichier CSV prêt à charger dans l'entrepôt. "
                                                 "Le fichier de sortie ne garde que (identifiant, minute, domaine): ni adresse IP, ni URL, ni navigateur.")
    parser.add_argument('--fichier_entree', required=True, nargs='+', help="Chemin ou adresse https d'un ou de plusieurs journaux (texte, .gz ou .bz2). Un fichier peut contenir plus d'une journée. "
                                                                           "Les journaux à une adresse https sont lus directement, sans être enregistrés sur le disque.")
    parser.add_argument('--fichier_sortie', required=True, help='Chemin du fichier CSV de sortie')
    parser.add_argument('--date_debut', help='Première journée à conserver (aaaa-mm-jj), incluse')
    parser.add_argument('--date_fin', help='Dernière journée à conserver (aaaa-mm-jj), incluse')
    parser.add_argument('--exclure_jours_incomplets', action='store_true',
                        help="Si présent, les journées qui semblent incomplètes (première requête après 01:00 ou dernière avant 23:00) ne sont pas écrites. "
                             "Utile quand un fichier commence ou se termine en milieu de journée, puisque le chargement remplace la journée entière.")
    args = parser.parse_args()
    for nom in ("date_debut", "date_fin"):
        valeur = getattr(args, nom)
        if valeur and not format_date.match(valeur):
            parser.error(f"--{nom} doit être au format aaaa-mm-jj")
    return args


def domaine_de_base(hote):
    # Retourne le domaine sans les sous-domaines: data.pendo.proquest.com -> proquest.com
    hote = hote.lower().rstrip('.').split(':')[0]
    if adresse_ip.match(hote) or '.' not in hote:
        return hote
    parties = hote.split('.')
    if len(parties) >= 4 and '.'.join(parties[-3:]) in SUFFIXES_3:
        return '.'.join(parties[-4:])
    if len(parties) >= 3 and '.'.join(parties[-2:]) in SUFFIXES_2:
        return '.'.join(parties[-3:])
    return '.'.join(parties[-2:])


def est_adresse(source):
    return source.lower().startswith(("https://", "http://"))


def identifiants_http():
    # Authentification facultative (HTTP Basic) pour les adresses https: [quotidien] proxy_utilisateur et proxy_mot_de_passe de _config.ini
    config = configparser.ConfigParser()
    config.read('_config.ini')
    utilisateur = config.get('quotidien', 'proxy_utilisateur', fallback='')
    mot_de_passe = config.get('quotidien', 'proxy_mot_de_passe', fallback='')
    if utilisateur and mot_de_passe:
        return base64.b64encode(f"{utilisateur}:{mot_de_passe}".encode('utf8')).decode('ascii')
    return None


def ouvrir(source):
    # Retourne un flux de texte, décompressé selon l'extension (.bz2 ou .gz), depuis un fichier ou une adresse https
    if est_adresse(source):
        requete = urllib.request.Request(source)
        jeton = identifiants_http()
        if jeton and source.lower().startswith("https://"):
            requete.add_header("Authorization", "Basic " + jeton)
        flux = urllib.request.urlopen(requete, timeout=120)
        nom = urllib.parse.urlparse(source).path.lower()
    else:
        flux = open(source, 'rb')
        nom = source.lower()
    if nom.endswith('.bz2'):
        flux = bz2.BZ2File(flux)
    elif nom.endswith('.gz'):
        flux = gzip.GzipFile(fileobj=flux)
    return io.TextIOWrapper(flux, encoding='utf8', errors='replace')


def echec(message):
    logger.error(message)
    print(message, file=sys.stderr)
    sys.exit(1)


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("extraction/proxy.py")

# Les arguments en ligne de commande
args = parse_arguments()

logger.info(f"Début de l'extraction du proxy depuis {len(args.fichier_entree)} fichier(s) (du {args.date_debut or 'début'} au {args.date_fin or 'fin'})")

compteurs = {"lignes": 0, "illisibles": 0, "sans_usager": 0, "statut": 0, "exclus": 0, "ignores": 0, "hors_periode": 0}
# (identifiant, minute, domaine) distincts: l'ensemble élimine d'emblée les doublons, il n'y a pas besoin de garder le reste
distincts = set()
# Première et dernière minute vue par journée, pour repérer les journées incomplètes
bornes = {}

def traiter_ligne(ligne):
    if not ligne.strip():
        return
    compteurs["lignes"] += 1
    m = ligne_log.match(ligne)
    if not m:
        compteurs["illisibles"] += 1
        return
    ip, hote, usager, jour, mois_texte, annee, heure, minute, methode, url, statut = m.groups()
    mois = MOIS.get(mois_texte.capitalize())
    if mois is None:
        compteurs["illisibles"] += 1
        return
    if usager == '-':
        compteurs["sans_usager"] += 1
        return
    if statut != '200':
        compteurs["statut"] += 1
        return
    journee = f"{annee}-{mois}-{jour}"
    if (args.date_debut and journee < args.date_debut) or (args.date_fin and journee > args.date_fin):
        compteurs["hors_periode"] += 1
        return
    hote = hote.lower().split(':')[0]
    if hote in HOTES_EXCLUS or 'squid-internal-mgr' in url:
        compteurs["exclus"] += 1
        return
    domaine = domaine_de_base(hote)
    if domaine in DOMAINES_IGNORES:
        compteurs["ignores"] += 1
        return
    heure_minute = f"{heure}:{minute}"
    # On note la première et la dernière minute de la journée parmi les requêtes retenues
    borne = bornes.get(journee)
    if borne is None:
        bornes[journee] = [heure_minute, heure_minute]
    else:
        if heure_minute < borne[0]:
            borne[0] = heure_minute
        if heure_minute > borne[1]:
            borne[1] = heure_minute
    distincts.add((usager.strip().lower(), f"{journee} {heure_minute}", domaine))


for source in args.fichier_entree:
    if not est_adresse(source) and not os.path.isfile(source):
        echec(f"Fichier introuvable: {source}")
    try:
        fichier = ouvrir(source)
    except urllib.error.HTTPError as e:
        echec(f"Impossible de lire {source}: HTTP {e.code} {e.reason}")
    except (urllib.error.URLError, OSError) as e:
        echec(f"Impossible de lire {source}: {e}")
    # Rien n'est écrit dans le fichier de sortie tant que la lecture n'est pas complète: une lecture interrompue ne laisse pas de données partielles
    try:
        with fichier:
            for ligne in fichier:
                traiter_ligne(ligne)
    except (EOFError, OSError, ValueError) as e:
        echec(f"Erreur de lecture de {source} (fichier tronqué ou corrompu?): {e}")

# On repère les journées qui ne semblent pas complètes
incompletes = sorted(j for j, (premiere, derniere) in bornes.items() if premiere > "01:00" or derniere < "23:00")
for journee in incompletes:
    premiere, derniere = bornes[journee]
    logger.warning(f"La journée {journee} semble incomplète (de {premiere} à {derniere}). Le chargement remplace la journée entière: vérifiez avant de charger.")

ecrites = 0
with open(args.fichier_sortie, 'w', encoding='utf8', newline='') as fichier_sortie:
    ecrivain = csv.writer(fichier_sortie, delimiter='\t')
    ecrivain.writerow(["identifiant", "minute", "domaine"])
    for identifiant, minute, domaine in sorted(distincts):
        if args.exclure_jours_incomplets and minute[:10] in incompletes:
            continue
        ecrivain.writerow([identifiant, minute, domaine])
        ecrites += 1

logger.info(f"{compteurs['lignes']} lignes lues: {compteurs['illisibles']} illisibles, {compteurs['sans_usager']} sans identifiant, {compteurs['statut']} sans statut 200, "
            f"{compteurs['hors_periode']} hors période, {compteurs['exclus']} de surveillance ou de test, {compteurs['ignores']} de domaines ignorés")
logger.info(f"{ecrites} lignes distinctes (identifiant, minute, domaine) écrites dans {args.fichier_sortie} pour {len(bornes)} journée(s)"
            + (f", dont {len(incompletes)} incomplète(s) ignorée(s)" if args.exclure_jours_incomplets else ""))
if len(bornes) == 0:
    logger.warning("Aucune activité trouvée pour la période demandée")
