# Script qui lance l'extraction, le chargement et la transformation des emprunts de documents
# à partir d'un dossier de fichiers d'export (un fichier par jour, nommés emprunts.aaaa-mm-jj-HH-MM-SS.txt).
#
# Étapes:
#   1. Extraction de chaque fichier (extraction/emprunts.py), dans un sous-dossier du dossier temporaire
#   2. Fusion des fichiers extraits en un seul fichier CSV, en retirant les lignes en double
#      (au cas où deux exports se chevauchent), avec un rapport sur les journées couvertes
#   3. Chargement (chargement/emprunts.py)
#   4. Transformation (transformation/emprunts.py)
#
# Les fichiers du dossier d'entrée ne sont jamais modifiés ni supprimés.
# Les fichiers CSV créés contiennent des codes à barres en clair: ils sont supprimés quand tout a réussi.
# Le traitement peut être relancé sans risque: la transformation remplace les emprunts des journées présentes dans les données.
# À lancer depuis la racine du dépôt.
import argparse
import csv
import logging
import os
import re
import shutil
import subprocess
import sys
from datetime import date, datetime, timedelta
sys.path.append(os.path.abspath("commun"))
from logs import initialisation_logs


def parse_arguments():
    parser = argparse.ArgumentParser(description="Extrait, charge et transforme les emprunts de documents à partir d'un dossier de fichiers d'export")
    parser.add_argument('--dossier_entree', required=True, help="Dossier qui contient les fichiers emprunts.aaaa-mm-jj-HH-MM-SS.txt")
    parser.add_argument('--dossier_temp', required=True, help='Dossier temporaire pour les fichiers extraits et le fichier fusionné')
    parser.add_argument('--depuis', help="Ne traite que les fichiers dont la date (dans le nom) est égale ou postérieure à aaaa-mm-jj")
    parser.add_argument('--jusqua', help="Ne traite que les fichiers dont la date (dans le nom) est égale ou antérieure à aaaa-mm-jj")
    parser.add_argument('--reprendre_a', choices=['extraction', 'chargement', 'transformation'], default='extraction',
                        help="Étape à laquelle commencer. 'chargement' et 'transformation' réutilisent le fichier fusionné ou les données déjà chargées (après une erreur, par exemple)")
    parser.add_argument('--garder_fichiers', action='store_true', help='Si présent, les fichiers CSV ne sont pas supprimés après le succès')
    parser.add_argument('--simuler', action='store_true', help="Si présent, affiche les fichiers retenus et les étapes, sans rien exécuter")
    return parser.parse_args()


def info(message):
    logger.info(message)
    print(message)


def erreur(message):
    logger.error(message)
    print("ERREUR: " + message, file=sys.stderr)


def lancer(script, arguments):
    return subprocess.run([sys.executable, script] + arguments, capture_output=True, text=True)


def lire_date(texte, nom_argument):
    try:
        return datetime.strptime(texte, "%Y-%m-%d").date()
    except ValueError:
        erreur("Date invalide pour " + nom_argument + ": " + texte + " (format attendu aaaa-mm-jj)")
        sys.exit(1)


# Configuration du journal
initialisation_logs()
logger = logging.getLogger("utils/pilote_emprunts.py")

# Les arguments en ligne de commande
args = parse_arguments()

if not (os.path.isfile("_config.ini") and os.path.isdir("commun")):
    erreur("Ce script doit être lancé depuis la racine du dépôt (là où se trouvent _config.ini et le dossier commun)")
    sys.exit(1)

dossier_entree = os.path.abspath(args.dossier_entree)
dossier_temp = os.path.abspath(args.dossier_temp)
if not os.path.isdir(dossier_entree):
    erreur("Dossier d'entrée introuvable: " + dossier_entree)
    sys.exit(1)
if not (os.path.isdir(dossier_temp) and os.access(dossier_temp, os.W_OK)):
    erreur("Impossible d'écrire dans le dossier temporaire: " + dossier_temp)
    sys.exit(1)

date_depuis = lire_date(args.depuis, "--depuis") if args.depuis else None
date_jusqua = lire_date(args.jusqua, "--jusqua") if args.jusqua else None

dossier_extraits = os.path.join(dossier_temp, "emprunts_extraits")
fichier_fusion = os.path.join(dossier_temp, "emprunts-fusion.csv")

###################################################
# Les fichiers à traiter (seulement pour l'étape 1) #
###################################################
motif = re.compile(r"^emprunts\.(\d{4})-(\d{2})-(\d{2})-\d{2}-\d{2}-\d{2}\.txt$")
fichiers = []
ignores = []
for nom in sorted(os.listdir(dossier_entree)):
    m = motif.match(nom)
    if m is None:
        if nom.startswith("emprunts"):
            ignores.append(nom)
        continue
    jour = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    if date_depuis and jour < date_depuis:
        continue
    if date_jusqua and jour > date_jusqua:
        continue
    fichiers.append((jour, nom))

if args.reprendre_a == 'extraction':
    if len(fichiers) == 0:
        erreur("Aucun fichier emprunts.aaaa-mm-jj-HH-MM-SS.txt à traiter dans " + dossier_entree)
        sys.exit(1)
    for nom in ignores:
        info("Fichier ignoré (nom inattendu): " + nom)
    info(str(len(fichiers)) + " fichiers à traiter, du " + fichiers[0][0].isoformat() + " au " + fichiers[-1][0].isoformat())
    # On signale les jours (de fichier) qui manquent entre le premier et le dernier fichier
    jours_fichiers = {jour for jour, nom in fichiers}
    jour = fichiers[0][0]
    absents = []
    while jour <= fichiers[-1][0]:
        if jour not in jours_fichiers:
            absents.append(jour)
        jour += timedelta(days=1)
    info(str(len(absents)) + " jours sans fichier dans cette période (voir le journal pour la liste)")
    logger.info("Jours sans fichier: " + ", ".join(j.isoformat() for j in absents))

if args.simuler:
    info("Étapes prévues: extraction de chaque fichier, fusion, chargement, transformation, suppression des fichiers temporaires")
    info("Dossier temporaire: " + dossier_temp)
    info("Simulation seulement, rien n'a été exécuté")
    sys.exit(0)

############################################
# 1. Extraction de chaque fichier d'export #
############################################
if args.reprendre_a == 'extraction':
    if os.path.isdir(dossier_extraits):
        shutil.rmtree(dossier_extraits)
    os.makedirs(dossier_extraits)
    info("Étape: extraction")
    extraits = []
    vides = 0
    for i, (jour, nom) in enumerate(fichiers, start=1):
        chemin_entree = os.path.join(dossier_entree, nom)
        if os.path.getsize(chemin_entree) == 0:
            vides += 1
            logger.warning("Fichier vide ignoré: " + nom)
            continue
        chemin_sortie = os.path.join(dossier_extraits, nom[:-4] + ".csv")
        resultat = lancer("extraction/emprunts.py", ["--fichier_entree", chemin_entree, "--fichier_sortie", chemin_sortie])
        if resultat.returncode > 0:
            erreur("Erreur dans l'extraction du fichier " + nom + ": " + resultat.stderr)
            print("Les fichiers extraits ont été conservés dans " + dossier_extraits, file=sys.stderr)
            sys.exit(1)
        extraits.append(chemin_sortie)
        if i % 50 == 0:
            info("  " + str(i) + " fichiers sur " + str(len(fichiers)) + " extraits")
    info("  " + str(len(extraits)) + " fichiers extraits" + (" (" + str(vides) + " fichiers vides ignorés)" if vides > 0 else ""))

    ##################################
    # 2. Fusion et lignes en double  #
    ##################################
    info("Étape: fusion des fichiers extraits")
    entetes = None
    vues = set()
    nb_lignes = 0
    nb_doublons = 0
    nb_sans_date = 0
    jours_emprunts = set()
    with open(fichier_fusion, 'w', encoding='utf8', newline='') as sortie:
        ecrivain = csv.writer(sortie, delimiter='\t')
        for chemin in extraits:
            with open(chemin, 'r', encoding='utf8', newline='') as entree:
                lecteur = csv.reader(entree, delimiter='\t')
                entete = next(lecteur, None)
                if entete is None:
                    continue
                if entetes is None:
                    entetes = entete
                    ecrivain.writerow(entetes)
                    if "date" not in entetes:
                        erreur("La colonne date est absente de l'en-tête de " + chemin)
                        sys.exit(1)
                    indice_date = entetes.index("date")
                elif entete != entetes:
                    erreur("L'en-tête de " + os.path.basename(chemin) + " diffère de celui des fichiers précédents: " + str(entete))
                    sys.exit(1)
                for ligne in lecteur:
                    cle = tuple(ligne)
                    if cle in vues:
                        nb_doublons += 1
                        continue
                    vues.add(cle)
                    ecrivain.writerow(ligne)
                    nb_lignes += 1
                    texte_date = ligne[indice_date][:10] if len(ligne) > indice_date else ""
                    try:
                        jours_emprunts.add(datetime.strptime(texte_date, "%Y-%m-%d").date())
                    except ValueError:
                        nb_sans_date += 1
    vues = None
    info("  " + str(nb_lignes) + " emprunts dans " + fichier_fusion + " (" + str(nb_doublons) + " lignes en double retirées, " + str(nb_sans_date) + " avec une date invalide, elles seront ignorées par la transformation)")

    # Les journées couvertes par les données elles-mêmes
    if len(jours_emprunts) > 0:
        premier, dernier = min(jours_emprunts), max(jours_emprunts)
        sans_emprunt = []
        jour = premier
        while jour <= dernier:
            if jour not in jours_emprunts and jour.weekday() < 5:
                sans_emprunt.append(jour)
            jour += timedelta(days=1)
        info("  Emprunts du " + premier.isoformat() + " au " + dernier.isoformat() + ": " + str(len(jours_emprunts)) + " journées avec des emprunts")
        info("  " + str(len(sans_emprunt)) + " jours de semaine sans aucun emprunt dans les données (liste dans le journal)")
        logger.info("Jours de semaine sans emprunt: " + ", ".join(j.isoformat() for j in sans_emprunt))
    shutil.rmtree(dossier_extraits)
elif args.reprendre_a == 'chargement' and not os.path.isfile(fichier_fusion):
    erreur("Fichier fusionné introuvable: " + fichier_fusion + " (relancez à partir de l'extraction)")
    sys.exit(1)

#####################
# 3. Chargement     #
#####################
if args.reprendre_a in ('extraction', 'chargement'):
    info("Étape: chargement")
    resultat = lancer("chargement/emprunts.py", ["--fichier", fichier_fusion])
    if resultat.returncode > 0:
        erreur("Erreur dans le chargement des emprunts (voir le journal): " + resultat.stderr)
        print("Le fichier fusionné a été conservé: " + fichier_fusion + ". Relancez avec --reprendre_a chargement après correction.", file=sys.stderr)
        sys.exit(1)

#####################
# 4. Transformation #
#####################
info("Étape: transformation")
resultat = lancer("transformation/emprunts.py", [])
if resultat.returncode > 0:
    erreur("Erreur dans la transformation des emprunts (voir le journal, et le courriel s'il y a lieu): " + resultat.stderr)
    print("Si le message concerne de nouvelles bibliothèques, ajoutez-les aux synonymes du domaine Emprunts, puis relancez avec --reprendre_a transformation.", file=sys.stderr)
    print("Les données chargées et le fichier fusionné sont conservés. Supprimez le fichier fusionné quand le traitement sera terminé: " + fichier_fusion, file=sys.stderr)
    sys.exit(1)

# Le fichier fusionné contient des codes à barres en clair: on le supprime quand tout a réussi
if args.garder_fichiers:
    info("Fichier fusionné conservé (--garder_fichiers): " + fichier_fusion)
elif os.path.isfile(fichier_fusion):
    os.remove(fichier_fusion)
    info("Fichier fusionné supprimé")

info("Traitement des emprunts terminé")
