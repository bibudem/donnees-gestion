# Indicateur d'intensité d'utilisation des services

Documentation de l'indicateur de « points d'engagement », rédigée le 2026-12-19. Le code SQL est dans `indicateur-utilisation.sql` (version 2).

**Statut:** le SQL a été testé sur des données synthétiques dans PostgreSQL 16, pas sur les données réelles de l'entrepôt. Les poids sont des valeurs de départ à discuter, pas des résultats.

## 1. Objectif

Quantifier l'utilisation des services de la bibliothèque pour:

- classer les disciplines selon l'intensité d'utilisation, en tenant compte du nombre de personnes (table `clientele`);
- mesurer la concentration («20 % des usagers utilisent X % des services»);
- faire les mêmes analyses par service (sans indicateur cumulatif) ou par type de clientèle (fonction, niveau d'études).

## 2. Principe de l'indicateur

Chaque service a un poids en points. Les points d'une personne, pour une session, sont la somme des poids de ses utilisations.

### Poids de départ

| Service | Poids | Ce que le poids multiplie |
| --- | --- | --- |
| ordinateurs | 1 | une heure d'ordinateur (plafonnée à 8 h par jour et par personne) |
| reservations | 5 | un jour avec au moins une réservation de salle |
| evenements | 20 | une inscription à un événement |
| emprunts | 2 | un jour avec au moins un emprunt (valeur proposée, à ajuster) |

Les poids sont des choix de politique: aucune donnée ne dit qu'une salle vaut 5. Ils sont dans la table `poids_services` et se modifient en tout temps.

### Décisions de conception

1. **Compter le temps et les jours d'utilisation, pas les événements bruts.** Six ouvertures de poste le même jour ne rendent pas une personne six fois plus engagée. Pour les ordinateurs, on compte les minutes (divisées par 60); pour les autres services, une fois par jour d'utilisation. Le premier essai (3 points par session d'ordinateur) laissait les ordinateurs écraser tout le reste: une personne à 200 sessions pesait 600 points, soit 30 événements.
2. **Plafond de 8 heures par jour pour les ordinateurs**, afin qu'une session oubliée ouverte ne fausse pas les chiffres.
3. **Garder les personnes sans activité.** La population de référence est `clientele` pour la session, avec 0 point pour qui n'a rien fait. Sans cela, «20 % des usagers» ne parle que des actifs et gonfle les moyennes.
4. **Exclure les demandes et la fréquentation.** Elles ne sont liées à aucune personne ni discipline.
5. **Inclure les emprunts**, même s'il n'y en a pas encore (voir la section 4).

### Pertinence des poids

- Les proportions sont cohérentes: une réservation (5) équivaut à 5 heures d'ordinateur, une inscription (20) à 20 heures. Réserver une salle ou s'inscrire est un acte plus délibéré que d'ouvrir une session.
- **Une inscription n'est pas une présence.** À 20 points, les absents sont comptés comme des participants. Si la proportion d'absents est importante, 10 à 15 points serait plus prudent.
- **La durée des réservations n'est pas enregistrée.** Une réservation vaut 5 points qu'elle dure une heure ou quatre.
- Vérifier la sensibilité aux poids (analyse E) avant de défendre un classement.

## 3. Indicateurs sans poids

Plus robustes, à présenter en parallèle:

- **Pénétration:** pourcentage de personnes ayant fait au moins une activité.
- **Diversité:** nombre de services différents utilisés par personne (0 à 4).

## 4. Les emprunts

- Ils sont dans la vue `activites_jour`. S'ils sont absents (table vide), ils ne changent aucun résultat.
- La table `emprunts` doit exister, même vide. Sinon la création de la vue échoue: activer le domaine `emprunts` dans `creation.py` (il ne recrée que ses propres tables), ou retirer ce bloc de la vue.
- La table contient un enregistrement par document emprunté. On compte un emprunt par jour et par personne, pour ne pas surévaluer une personne qui emprunte dix livres en une visite.
- **Comparabilité:** si des emprunts existent pour certaines sessions seulement, les points ne sont plus comparables d'une session à l'autre. Mettre alors le poids des emprunts à 0 pour comparer sur la même base.

## 5. Contenu de `indicateur-utilisation.sql`

| Élément | Rôle |
| --- | --- |
| `poids_services` | Table des poids. |
| `activites_jour` | Vue: une ligne par personne, jour et service, avec la quantité (heures, jours ou inscriptions). |
| `points_usagers` | Vue: points, jours actifs et nombre de services par personne et par session. |
| `population_points` | Vue: la clientèle de la session avec ses points (0 pour qui n'a rien fait). |
| Analyse A | Intensité par discipline: points par personne, pourcentage d'actifs, médiane. Seulement les disciplines d'au moins 10 personnes. |
| Analyse B | Concentration: part des points détenue par les 20 % et les 10 % les plus actifs, par session. |
| Analyse C | Courbe de concentration par déciles (à exposer à Power BI plutôt que les personnes). |
| Analyse D | Diversité: répartition du nombre de services utilisés. |
| Analyse E | Sensibilité: corrélation des classements de disciplines sous différents poids. |
| Analyse F | Part des points de chaque service, pour voir si l'un domine. |

Autres angles, avec les mêmes vues:

- **Par type de clientèle:** remplacer `discipline` par `fonction` ou `niveau` dans les regroupements de l'analyse A.
- **Par service:** regrouper `activites_jour` par `service` seulement, sans poids.

### Prérequis

- `clientele.session` doit être une date (migration `migration-sessions-date.sql` et `sessions-en-date.patch`), car les vues relient les tables par `session`.
- Les clientèles et les activités de chaque session doivent être chargées.

## 6. Comment procéder

1. Exécuter le début du fichier (poids et vues).
2. Sur une session complète, regarder d'abord **F** (si un service domine, l'indicateur mesure surtout lui) et **E** (si la corrélation des rangs reste proche de 1, le choix des poids compte peu).
3. Ajuster les poids dans `poids_services`, puis passer aux analyses A à D.

## 7. Dans Power BI

- Garder le modèle granulaire et exposer la vue `activites_jour` (ou une version agrégée).
- Mettre les poids dans une petite table «Poids» saisie dans Power BI, ou dans un paramètre «What if» par service, pour pouvoir les changer en direct.
- Dénominateur des ratios par discipline: le nombre de `usager` distincts de `clientele` pour la session (la table `disciplines_stats` a été retirée).
- Mesures utiles: points totaux, points par personne (points divisés par `nb_personnes`), pénétration (personnes distinctes divisées par `nb_personnes`), diversité.
- Les mesures DAX ne sont pas écrites: à préparer si nécessaire.

## 8. Confidentialité

Certaines données permettent de reconnaître une personne (anonyme) ou une petite discipline.

- Ne pas exposer à Power BI ni à Copilot les lignes par personne (`points_usagers`, `population_points`). Calculer les déciles ou la concentration en SQL (analyses B et C) et n'exposer que ces tables agrégées.
- Ne pas afficher une discipline de moins de 10 personnes. L'analyse A applique déjà `HAVING count(*) >= 10`; reprendre la règle dans Power BI (filtre sur `nb_personnes`).
- Éviter les croisements fins (discipline × niveau × session) quand les effectifs deviennent petits: le seuil s'applique à chaque cellule.

## 9. Limites

- Une personne n'apparaît dans l'activité que si elle a été retrouvée dans la clientèle. La discipline «Inconnue» est donc exclue.
- Une réservation de groupe ne compte que pour la personne qui a réservé.
- Une inscription à un événement n'est pas une présence.
- La clientèle est une photo prise à la fin de chaque session (mars, juin ou novembre). Les personnes arrivées ou parties en cours de session sont mal représentées.
- Une session en cours est incomplète: ne pas la comparer à une session terminée.
- Les classements par discipline sont instables quand les effectifs sont petits.

## 10. À faire plus tard

- Valider les poids avec les parties prenantes, après avoir lu les analyses E et F sur les données réelles.
- Décider du poids des emprunts, si les données deviennent disponibles.
- Préparer les mesures DAX et les tables agrégées pour Power BI.
