# Script prend une liste de fichiers Synchro pour extraire la liste des programmes.
# Ne fait pas partie des traitements réguliers, il est utile pour constituer une première
# version des associations entre programmes et disciplines.
from datetime import datetime, timedelta
from pathlib import Path
import csv

import argparse
import os
import sys
import subprocess
#import configparser
#import logging
#sys.path.append(os.path.abspath("commun"))
#from logs import initialisation_logs


# Les fonctions utilisées dans le script
def parse_arguments():
    parser = argparse.ArgumentParser(description="Script extrait la liste des programmes depuis un ensemble de fichiers Synchro")
    parser.add_argument('--dossier_synchro', required=True, help='Chemin du dossier des fichiers Synchro à traiter')
    parser.add_argument('--dossier_temp', required=True, help='Chemin du dossier temporaire pour la sortie des fichiers')
    return parser.parse_args()

# Les arguments
args = parse_arguments()

# On s'assure qu'on peut écrire dans le dossier de sortie, sinon on quitte
dossier_sortie = os.path.abspath(args.dossier_temp)
if not (os.path.exists(dossier_sortie) and os.path.isdir(dossier_sortie) and os.access(dossier_sortie, os.W_OK)):
    print("Impossible d'écrire dans le dossier " + dossier_sortie)
    sys.exit(1)


# On parcourt la liste des fichiers Synchro dans le dossier passé en paramètre
# Et on les transforme en CSV avec le script existant, puis on charge les programmes en mémoire
dossier_synchro = args.dossier_synchro
script = "extraction/etudiants.py"
programmes = {}  # codeProgramme -> ligne unique

for fichier_synchro in Path(dossier_synchro).iterdir():
    if fichier_synchro.is_file():
        fichier_sortie = Path(dossier_sortie) / (fichier_synchro.name + ".csv")
        resultat = subprocess.run(
            ["python", script, "--fichier_entree", fichier_synchro, "--fichier_sortie", fichier_sortie],
            capture_output=True, text=True
        )

        with open(fichier_sortie, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                code_programme = row["codeProgramme"]
                if code_programme not in programmes:
                    code_cycle = row["codeCycle"]
                    programmes[code_programme] = {
                        "cycle": code_cycle[0],
                        "code": code_cycle[1:5],
                        "programme": code_programme,
                        "nom": row["programme"],
                        "discipline": ""
                    }

# On écrit le fichier CSV
fichier_programmes = Path(dossier_sortie) / "programmes.csv"
with open(fichier_programmes, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=["cycle", "code", "programme", "nom", "discipline"])
    writer.writeheader()
    writer.writerows(programmes.values())

