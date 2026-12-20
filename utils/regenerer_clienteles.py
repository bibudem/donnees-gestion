# Script qui régénère les clientèles (étudiants et personnel) session par session,
# en appelant utils/pilote_clienteles_session.py pour chaque session, dans l'ordre chronologique.
# Les sessions sont: janvier à avril (aaaa-01), mai à août (aaaa-05) et septembre à décembre (aaaa-09).
# Si un script d'activités est fourni (--script_activites), il est lancé après les clientèles
# de chaque session avec les arguments --session aaaa-mm et --dossier_temp, pour que les activités de la session
# soient rattachées aux clientèles de cette session (et non à celles des sessions suivantes).
# À lancer depuis la racine du dépôt.
import argparse
import os
import re
import subprocess
import sys


def parse_arguments():
    parser = argparse.ArgumentParser(description="Régénère les clientèles session par session")
    parser.add_argument('--debut', default='2022-05', help='Première session à traiter (aaaa-mm), 2022-05 par défaut')
    parser.add_argument('--fin', default='2026-09', help='Dernière session à traiter (aaaa-mm), 2026-09 par défaut')
    parser.add_argument('--dossier_ac', required=True, help='Dossier des fichiers aaaa-mm-jj-synchro-ac.txt.gz (étudiants)')
    parser.add_argument('--dossier_rh', required=True, help='Dossier des fichiers aaaa-mm-jj-synchro-rh.txt.gz (personnel)')
    parser.add_argument('--dossier_temp', required=True, help='Dossier temporaire pour les fichiers CSV')
    parser.add_argument('--tolerance_jours', type=int, default=1, help="Écart maximal en jours pour apparier un fichier des étudiants et un fichier du personnel (1 par défaut)")
    parser.add_argument('--ignorer_non_apparies', action='store_true', help='Ignore les dates sans fichier correspondant au lieu de s\'arrêter')
    parser.add_argument('--script_activites', default=None, help="Script optionnel lancé après les clientèles de chaque session, avec --session aaaa-mm et --dossier_temp (ex. utils/pilote_activites_session.py)")
    parser.add_argument('--simuler', action='store_true', help='Affiche ce qui serait fait sans rien exécuter')
    return parser.parse_args()


def valider(session):
    if re.fullmatch(r"\d{4}-(01|05|09)", session) is None:
        print("ERREUR: session invalide: " + session + " (format aaaa-mm avec le mois 01, 05 ou 09)", file=sys.stderr)
        sys.exit(1)
    return int(session[:4]), int(session[5:])


def liste_sessions(debut, fin):
    annee, mois = valider(debut)
    annee_fin, mois_fin = valider(fin)
    sessions = []
    while (annee, mois) <= (annee_fin, mois_fin):
        sessions.append(f"{annee:04d}-{mois:02d}")
        if mois == 9:
            annee, mois = annee + 1, 1
        else:
            mois += 4
    return sessions


args = parse_arguments()

if not (os.path.isfile("_config.ini") and os.path.isdir("commun")):
    print("ERREUR: ce script doit être lancé depuis la racine du dépôt", file=sys.stderr)
    sys.exit(1)

sessions = liste_sessions(args.debut, args.fin)
print("Sessions à traiter: " + ", ".join(sessions))

for session in sessions:
    commande = [sys.executable, "utils/pilote_clienteles_session.py", "--session", session,
                "--dossier_ac", args.dossier_ac, "--dossier_rh", args.dossier_rh,
                "--dossier_temp", args.dossier_temp, "--tolerance_jours", str(args.tolerance_jours)]
    if args.ignorer_non_apparies:
        commande.append("--ignorer_non_apparies")
    if args.simuler:
        commande.append("--simuler")
    print("\n===== Clientèles de la session " + session + " =====", flush=True)
    if subprocess.run(commande).returncode != 0:
        print("\nERREUR à la session " + session + ". Après correction, relancez avec --debut " + session + " (une session peut être relancée sans risque).", file=sys.stderr)
        sys.exit(1)

    if args.script_activites and not args.simuler:
        print("===== Activités de la session " + session + " =====", flush=True)
        if subprocess.run([sys.executable, args.script_activites, "--session", session, "--dossier_temp", args.dossier_temp]).returncode != 0:
            print("\nERREUR dans les activités de la session " + session + ". Après correction, relancez avec --debut " + session + ".", file=sys.stderr)
            sys.exit(1)

print("\nTerminé: " + str(len(sessions)) + " session(s)")
