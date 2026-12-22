# Script qui extrait, charge et transforme le proxy (Squid) pour une période, un fichier par journée
# (chargement historique ou reprise après une panne). Pour le traitement quotidien, voir utils/pilote_quotidien.py.
#
# Les journaux sont lus en HTTPS à l'adresse <adresse de base>/squid-accesslog-aaaammjj.bz2
# (adresse de base: --adresse ou, à défaut, [quotidien] proxy de _config.ini).
# Chaque journée est traitée séparément (extraction, chargement, transformation), puis son CSV intermédiaire est supprimé
# (il contient des identifiants d'usagers). Le traitement d'une journée remplace ses données: on peut relancer sans créer de doublons.
#
# Exemples (à partir de la racine du dépôt):
#   python utils/pilote_proxy.py --dossier_temp /chemin/temp --liste liste.txt
#   python utils/pilote_proxy.py --dossier_temp /chemin/temp --depuis 2026-07-14 --jusqua 2026-07-31
#   python utils/pilote_proxy.py --dossier_temp /chemin/temp --depuis 2026-07-14 --simuler
import argparse
import configparser
import logging
import os
import re
import subprocess
import sys
from datetime import date, datetime, timedelta
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs

format_fichier = re.compile(r'squid-accesslog-(\d{4})(\d{2})(\d{2})\.bz2')


def parse_arguments():
    parser = argparse.ArgumentParser(description="Extrait, charge et transforme les journaux du proxy pour une période, un fichier par journée")
    parser.add_argument('--dossier_temp', required=True, help='Dossier temporaire pour les CSV intermédiaires (supprimés après chaque journée)')
    parser.add_argument('--adresse', help="Adresse de base des journaux (par défaut: [quotidien] proxy de _config.ini)")
    parser.add_argument('--depuis', help="Première journée à traiter (aaaa-mm-jj). Par défaut: la première journée de --liste")
    parser.add_argument('--jusqua', help="Dernière journée à traiter (aaaa-mm-jj). Par défaut: la dernière journée de --liste, ou la veille")
    parser.add_argument('--liste', help="Fichier texte qui contient les noms des journaux disponibles (un par ligne, ex.: squid-accesslog-20260714.bz2). "
                                        "Seules les journées de la liste sont demandées au serveur; les autres sont signalées comme absentes")
    parser.add_argument('--simuler', action='store_true', help="Si présent, affiche les adresses qui seraient traitées, sans rien exécuter")
    return parser.parse_args()


def info(message):
    logger.info(message)
    print(message, flush=True)


def erreur(message):
    logger.error(message)
    print("ERREUR: " + message, file=sys.stderr, flush=True)


def lire_date(texte, nom_argument):
    try:
        return datetime.strptime(texte, "%Y-%m-%d").date()
    except ValueError:
        erreur("Date invalide pour " + nom_argument + ": " + texte + " (format attendu aaaa-mm-jj)")
        sys.exit(1)


def lancer(script, arguments):
    return subprocess.run([sys.executable, script] + arguments, capture_output=True, text=True)


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("utils/pilote_proxy.py")

args = parse_arguments()

# L'adresse de base
adresse = args.adresse
if not adresse:
    config = configparser.ConfigParser()
    config.read('_config.ini')
    adresse = config.get('quotidien', 'proxy', fallback='').strip()
if not adresse:
    erreur("Aucune adresse: utilisez --adresse ou configurez [quotidien] proxy dans _config.ini")
    sys.exit(1)
adresse = adresse.rstrip("/")

# Le dossier temporaire
dossier_temp = os.path.abspath(args.dossier_temp)
if not (os.path.isdir(dossier_temp) and os.access(dossier_temp, os.W_OK)):
    erreur("Impossible d'écrire dans le dossier " + dossier_temp)
    sys.exit(1)

# La liste des journaux disponibles (facultative)
disponibles = None
if args.liste:
    disponibles = set()
    with open(args.liste, 'r', encoding='utf8') as fichier:
        for ligne in fichier:
            nom = ligne.strip().split('/')[-1]
            if not nom:
                continue
            m = format_fichier.fullmatch(nom)
            if m:
                disponibles.add(date(int(m.group(1)), int(m.group(2)), int(m.group(3))))
            else:
                logger.warning("Nom ignoré dans la liste (format inattendu): " + nom)
    if not disponibles:
        erreur("Aucun nom de fichier valide dans " + args.liste)
        sys.exit(1)

# La période
if args.depuis:
    debut = lire_date(args.depuis, "--depuis")
elif disponibles:
    debut = min(disponibles)
else:
    erreur("Précisez --depuis ou --liste")
    sys.exit(1)

if args.jusqua:
    fin = lire_date(args.jusqua, "--jusqua")
elif disponibles:
    fin = max(disponibles)
else:
    fin = date.today() - timedelta(days=1)

if fin < debut:
    erreur("La période est vide: " + debut.isoformat() + " à " + fin.isoformat())
    sys.exit(1)

journees = []
jour = debut
while jour <= fin:
    journees.append(jour)
    jour += timedelta(days=1)

info(f"Proxy: {len(journees)} journée(s) du {debut.isoformat()} au {fin.isoformat()} à {adresse}")

traitees = []
absentes = []
echecs = []

for jour in journees:
    texte = jour.isoformat()
    if disponibles is not None and jour not in disponibles:
        absentes.append(texte)
        continue
    url = adresse + "/squid-accesslog-" + jour.strftime("%Y%m%d") + ".bz2"
    if args.simuler:
        info(f"{texte}: {url}")
        continue

    fichier_csv = os.path.join(dossier_temp, f"proxy-{texte}.csv")
    try:
        resultat = lancer("extraction/proxy.py", ["--fichier_entree", url, "--fichier_sortie", fichier_csv, "--date_debut", texte, "--date_fin", texte])
        if resultat.returncode > 0:
            if "HTTP 404" in resultat.stderr:
                absentes.append(texte)
                info(f"{texte}: journal absent (HTTP 404)")
            else:
                echecs.append(texte)
                erreur(f"{texte}: extraction: " + resultat.stderr.strip())
            continue
        resultat = lancer("chargement/proxy.py", ["--fichier", fichier_csv])
        if resultat.returncode > 0:
            echecs.append(texte)
            erreur(f"{texte}: chargement: " + resultat.stderr.strip())
            continue
        resultat = lancer("transformation/proxy.py", [])
        if resultat.returncode > 0:
            echecs.append(texte)
            erreur(f"{texte}: transformation: " + resultat.stderr.strip())
            continue
        traitees.append(texte)
        info(f"{texte}: traité")
    finally:
        # Le CSV contient des identifiants d'usagers en clair
        if os.path.exists(fichier_csv):
            os.remove(fichier_csv)

if args.simuler:
    info("Simulation terminée: rien n'a été exécuté")
    sys.exit(0)

info(f"Terminé: {len(traitees)} journée(s) traitée(s), {len(absentes)} absente(s), {len(echecs)} en échec")
if absentes:
    info("Journées sans journal: " + ", ".join(absentes))
if echecs:
    erreur("Journées en échec (relancez avec --depuis et --jusqua pour les reprendre): " + ", ".join(echecs))
    sys.exit(1)
