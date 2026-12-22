# Entrepôt et traitement des données de gestion des bibliothèques de l'UdeM

## Présentation

Plusieurs systèmes des bibliothèques de l'UdeM accumulent des données sur leur utilisation. Par exemple, LibCal conserve des informations sur les réservations de salles effectuées par les usagers.

L'objectif de l'entrepôt de données de gestion est de récupérer automatiquement de telles données depuis ces systèmes afin de les rassembler, les harmoniser, les simplifier et les croiser. Ces analyses permettent ensuite de mieux connaître l'utilisation de nos services et de prendre de meilleures décisions.

L'entrepôt ne remplace pas les modules de rapports ou statistiques des systèmes, il les complète. De plus, l'entrepôt est visible dans un environnement PowerBi où l'on peut visualiser les données.

Pour en savoir plus sur les données qu'on y trouve, voir le [dictionnaire de données](documentation/dictionnaire-donnees-entrepot.md).

## Approche générale

La base de données SQL peut être créée avec le script [`utils/creation.py`](utils/creation.py). Consulter ce script pour connaître la structure.

L'alimentation de l'entrepôt se fait en trois étapes, pour chaque source de données:

1. **Extraction**: les données sont extraites depuis les fichiers ou systèmes sources et stockées dans un fichier temporaire.

2. **Chargement**: les données sont lues dans les fichiers temporaires pour être chargées telles quelles - ou à peu près - dans l'entrepôt de données, dans des tables temporaires et non exposées.

3. **Transformation**: les données des tables temporaires sont manipulées puis transférées vers des tables définitives, sur lesquelles des rapports peuvent être constuits.

Certaines tables de vérification, de normalisation ou de correspondance doivent être chargées avant d'alimenter l'entrepôt. Voir les scripts et les données dans le dosser `manuel`.

Le script [`utils/pilote_quotidien.py`](utils/pilote_quotidien.py) permet d'alimenter quotidiennement l'entrepôt depuis les sources.

Un fichier de configuration `_config.ini` doit être créé. Un exemple est fourni dans le fichier `config-exemple.ini`, toutes les valeurs doivent être renseignées si vous souhaitez exécuter l'ensemble des scripts.

## Exécution des scripts

Vous devez avoir Python, version 3.10 ou plus récente. Il est probable qu'une version plus ancienne soit compatible, mais nous ne l'avons pas testé.

Nous suggérons fortement d'utiliser un environnement virtuel Python pour éviter les conflits de modules.

```bash
python -m venv .env
source .env/bin/activate
[exécution de code Python]
[pour en sortir]
deactivate
```

Tous les scripts doivent être exécutés depuis le dossier racine, normalement `donnees-gestion`.


## Création de la structure

**À faire une seule fois! Des données seront supprimées!***

Le script `utils/creation.py` permet de (re)créer la structure de données (les tables) de l'entrepôt.

Avant de créer les tables, il les supprime si elles existent.

Vous pouvez contrôler quelles tables seront créées en modifiant la section `domaines` du fichier `_config.ini`. Seules les tables liées aux domaines ayant la valeur `TRUE` seront supprimées et recréées.