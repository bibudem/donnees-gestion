# Dictionnaire de données de l’entrepôt de données de gestion des bibliothèques de l'UdeM

Mis à jour le 1er janvier 2027.

L'entrepôt de données de gestion est une base de données PostgreSQL qui accumule des données issues de l'utilisation de certains systèmes des bibliothèques de l'UdeM. Il contient ainsi des traces des activités des usagers.

Cet entrepôt ne remplace pas les systèmes pour l'accès complet aux données. Il ne contient qu'une partie des données, soit parce qu'elles sont moins précises (par exemple, la date d'une activité n'est jamais plus précise qu'une journée) ou parce qu'elles laissent tomber certaines informations.

L'objectif principal de l'entrepôt est de pouvoir croiser des données entre les systèmes, et en particulier les données qui sont associées à des usagers. Ainsi, il est possible de connaître l'utilisation de certains services par usager (anonymisé), par discipline, etc.

La base de données est faite de manière à ce qu'une partie de ces données soient exposées sous la forme d'un modèle sémantique dans PowerBi, afin de les visualiser de différentes façons.

Ce dictionnaire décrit les dix tables exposées à Power BI et propose les instructions à donner à Copilot. Copilot lit les 200 premiers caractères d’une description et accepte jusqu’à 10 000 caractères d’instructions: tout ce qui suit respecte ces limites.

## Mise en place dans Power BI

Pour effectuer les opérations ci-dessous, si vous les avez les droits nécessaires, aller dans l'espace _Données de gestion_ de PowerBi et ouvrir le modèle sémantique _Données de gestion_.

1. Copiez chaque description des tables ci-dessous dans le champ **Description** du volet Propriétés (table, puis chaque colonne). Copilot ne lit que les 200 premiers caractères: toutes les descriptions ci-dessous respectent cette limite.
2. Dans **Préparer les données pour l’IA** (ruban Accueil, icône Copilot), onglet **Ajouter des instructions IA**, collez le texte de la section suivante (limite de 10 000 caractères; il en fait environ 7 200). Il faut avoir activé Q&R sur le modèle sémantique (dans le menu _Fichier_, puis _Paramètres_, section _Questions et réposes_).
3. Dans le même dialogue, section du **schéma de données IA**, décochez les colonnes techniques: usager, courriel, codebarres, code\_programme, code\_unite, id, cle\_demande, et les id de liaison. Masquez-les aussi dans le modèle.
4. Testez avec une dizaine de questions réelles, puis ajustez les instructions. Copilot interprète les instructions, il ne les applique pas à la lettre.

## Instructions pour Copilot

Texte à coller tel quel dans Ajouter des instructions IA.

```text
CONTEXTE
Les données décrivent l'utilisation des bibliothèques d'une université francophone: clientèle, demandes de service, événements, réservations de salles, emprunts de documents, utilisation du proxy d'accès aux ressources électroniques, utilisation des postes informatiques et fréquentation. Réponds en français. Les données commencent en mai 2022, sauf emprunts (depuis le 28 mai 2024) et proxy (depuis le 14 juillet 2026).

TEMPS
- Une session est une période de 4 mois: janvier-avril (hiver), mai-août (été), septembre-décembre (automne). La colonne session contient le 1er jour de la session (1er janvier, 1er mai ou 1er septembre).
- Pour les tendances, regroupe par session ou par mois. Utilise journee pour les dates (aucune table ne contient l'heure).
- La session en cours est incomplète: ne la compare pas à une session terminée sans le signaler.

CLIENTÈLE (dénominateur)
- La table clientele est une photo par session (un seul instantané par session). Elle ne contient que les étudiants, les professeurs et les chargés de cours. Le personnel de soutien n'en fait pas partie. Elle permet de connaître le nombre d'usagers potentiels pour chaque session.
- Pour connaître la population d'un groupe (discipline, fonction, niveau), compte les usager distincts de la table clientele pour la session voulue. Ne cumule jamais plusieurs sessions de clientele: chaque session est un instantané de la même population.
- Pour un taux d'utilisation (par discipline, fonction ou niveau), divise le nombre de personnes distinctes (usager) ayant fait l'activité par le nombre de usager distincts de clientele pour la même session, la même discipline et la même fonction.
- Dans toutes les tables, session est une date (1er jour de la session): elle relie les tables entre elles.

PERSONNES ET CONFIDENTIALITÉ
- usager identifie une personne de façon anonyme. Pour compter des personnes, utilise le nombre distinct de usager. Ne compte jamais des lignes quand on te demande des personnes.
- N'affiche jamais usager, courriel ni codebarres. Ils ne servent qu'à compter et à relier les tables.
- La discipline Inconnue signifie que la personne n'a pas été retrouvée dans la clientèle (par exemple du personnel ou une personne externe). Exclus Inconnue des analyses par discipline ou par bibliothèque de la discipline, sauf si on demande de la montrer. La discipline Indéterminé est différente: la personne est connue, mais son programme ne peut pas être rattaché à une discipline (échanges, études libres, etc.). Garde-la dans les analyses et nomme-la telle quelle.

SENS DES COLONNES « BIBLIOTHEQUE » ET « LIEU »
- bibliotheque = toujours la bibliothèque de la discipline de la personne (pas l'endroit où elle va). Elle se trouve dans toutes les tables qui ont une colonne discipline: clientele, inscriptions, reservations, emprunts, proxy et sessions_ordinateurs. Elle vaut Inconnue quand la discipline est Inconnue.
- lieu = toujours une bibliothèque physique: où se trouve la salle réservée (reservations), où le document a été emprunté (emprunts), où se trouve le poste utilisé (sessions_ordinateurs), où les mesures ont été prises (frequentation). Il n'y a pas de lieu dans proxy.
- Dans demandes: unite = bibliothèque ou unité qui a répondu.
- Pour comparer les endroits, utilise la colonne lieu. Pour comparer les disciplines ou les bibliothèques des disciplines, utilise discipline ou bibliotheque.

DEMANDES
- demandes fusionne trois sources (colonne source): reference, soutien-recherche et clavardage. L'identifiant id n'est unique qu'avec source. Pour compter des demandes, compte les lignes.
- Les colonnes niveau_service, type_service, statut_demandeur, faculte_demandeur, demande_iag et collaborateurs_internes ne sont remplies que pour soutien-recherche, qui n'existe que depuis mai 2025. duree n'est remplie que pour clavardage. Ne conclus pas à une absence de demandes avant mai 2025 pour le soutien à la recherche: les données n'existaient pas.
- Un clavardage est toujours virtuel. type_intervention = Non précisé veut dire que le champ n'a pas été rempli.
- Dans demandes, duree est en secondes: convertis en minutes pour l'affichage. Dans sessions_ordinateurs, duree est déjà en minutes.

SUJETS DES CLAVARDAGES
- demandes_sujets contient une ligne par clavardage et par sujet (un clavardage peut avoir plusieurs sujets). Elle se relie à demandes par cle_demande et ne contient que des clavardages. Un clavardage sans sujet a le sujet Non précisé.
- Pour compter des clavardages, compte les cle_demande distincts: additionner les lignes de plusieurs sujets compte plusieurs fois le même clavardage. Pour une répartition par sujet, explique que les pourcentages dépassent 100 % au total.
- Déconnexion: l'usager s'est déconnecté avant la conclusion de l'échange. Pas de question: l'usager n'avait pas de question (mais probablement un commentaire). Usager non-UdeM: l'usager ne provenait pas de la communauté UdeM. Les autres sujets (Référence, Renseignement, Soutien informatique, Prêt, etc.) sont des catégories de contenu: utilise-les tels quels.

ÉVÉNEMENTS
- nb_participants compte les inscriptions, pas les présences. Pour les participants distincts, utilise inscriptions (usager).

EMPRUNTS
- emprunts = une ligne par emprunt de document par une personne de l'Université. Pour compter des emprunts, compte les lignes; pour des emprunteurs, compte les usager distincts. Les emprunts commencent le 28 mai 2024: ne conclus pas à une absence d'emprunts avant cette date.
- Un document d'une autre institution a pour lieu « Bibliothèque extérieure ». Une ligne sans usager vient d'une personne non retrouvée dans la clientèle (discipline Inconnue).

PROXY
- proxy = une ligne par personne et par journée où elle a utilisé le proxy d'accès aux ressources électroniques (surtout hors campus). Il mesure l'étendue (personnes distinctes) et la régularité (journées distinctes par personne), pas le contenu consulté.
- Pour des personnes actives, compte les usager distincts; pour la régularité, compte les journées distinctes par usager. Les données commencent le 14 juillet 2026: ne compare pas aux sessions antérieures.
- nb_minutes = minutes distinctes avec au moins une requête dans la journée; nb_domaines = domaines distincts consultés. Ce ne sont ni des durées de lecture ni des documents: n'additionne pas nb_minutes comme du temps. Quelques comptes automatisés ont des valeurs extrêmes: préfère la médiane.
- Les personnes non retrouvées dans la clientèle (personnel, personnes externes) ne sont pas dans proxy. Une discipline Inconnue veut dire ici que la personne est connue mais sans discipline.

FRÉQUENTATION
- frequentation = nombre d'entrées par jour et par lieu. Additionne pour une période. Ne la confonds pas avec le nombre de personnes distinctes.
- occupation est en heures-personnes (relevés aux 15 minutes, divisés par 4): une personne présente une heure compte 1. Ne l'additionne pas avec frequentation, qui compte des entrées.

AMBIGUÏTÉ
- Si « utilisateurs » ou « usagers » n'est pas précisé, demande s'il s'agit des étudiants, des professeurs ou des chargés de cours, ou de tous.
- Si la période n'est pas précisée, utilise la dernière session terminée et indique-la.
```

## clientele

Clientèle potentielle: une photo par session (1er instantané de mars, juin ou novembre) des étudiants, professeurs et chargés de cours. Sert de dénominateur. Une ligne par personne et par session.

| Colonne | Type | Description |
| --- | --- | --- |
| journee | Date | Date de l’instantané de la clientèle (1er fichier de mars, juin ou novembre). Une seule date par session. |
| session | Date | Session de l’instantané: 1er janvier, 1er mai ou 1er septembre de l’année. |
| usager | Texte | Identifiant anonyme (haché) de la personne. Unique par personne. À masquer; sert à compter les personnes distinctes et à relier aux tables d’activité. |
| courriel | Texte | Courriel haché (anonyme). À masquer. Ne sert qu’aux liaisons techniques. |
| codebarres | Texte | Code-barres de carte haché (anonyme). À masquer. |
| fonction | Texte | Statut: Étudiant, Professeur ou Chargé de cours. Le personnel de soutien n’est pas dans cette table. |
| niveau | Texte | Niveau d’études (Étudiant - 1er cycle, 2e cycle, 3e cycle, Certificat, Médecine 3e cycle, Postdoctorat) ou Professeur / Chargé de cours. |
| code\_programme | Texte | Code du programme d’études. Vide pour le personnel enseignant. |
| programme | Texte | Nom du programme d’études. Vide pour le personnel enseignant. |
| code\_unite | Texte | Code de l’unité administrative (faculté, département). Vide pour les étudiants. |
| unite | Texte | Nom de l’unité administrative du professeur ou chargé de cours. Vide pour les étudiants. |
| discipline | Texte | Discipline de rattachement de la personne (via le programme ou l’unité). Sert aux comparaisons entre disciplines. |
| bibliotheque | Texte | Bibliothèque de la discipline de la personne (ex. Droit, Santé). Ne dit pas où la personne étudie. |

## demandes

Demandes de service au public, de trois sources fusionnées: référence, soutien à la recherche (depuis mai 2025) et clavardage. Une ligne par demande ou par clavardage.

| Colonne | Type | Description |
| --- | --- | --- |
| source | Texte | Origine de la ligne: reference, soutien-recherche ou clavardage. Avec id, forme la clé: un id seul n’est pas unique. |
| id | Nombre | Identifiant de la demande dans son système d’origine. Unique seulement avec source. |
| journee | Date | Date de la demande (jour seulement). |
| session | Date | Session de la demande: 1er janvier, 1er mai ou 1er septembre de l’année. |
| unite | Texte | Bibliothèque ou unité qui a répondu (ex. Droit, Hubert-Reeves). Vide pour le clavardage. |
| type\_intervention | Texte | Type de demande: Question de référence, Question de renseignement, Soutien informatique, Initiation individuelle, Soutien à la recherche, Clavardage ou Non précisé. |
| modalite | Texte | Virtuel ou Non virtuel. Toujours Virtuel pour le clavardage. Vide pour certaines demandes de référence. |
| niveau\_service | Texte | Niveau de service rendu (ex. Consultation). Soutien à la recherche seulement; vide pour les autres sources. |
| type\_service | Texte | Nature du service de soutien à la recherche (ex. Gestion de données de recherche). Soutien à la recherche seulement. |
| statut\_demandeur | Texte | Statut de la personne qui demande (ex. Étudiant cycles supérieurs). Soutien à la recherche seulement. |
| faculte\_demandeur | Texte | Faculté de la personne qui demande. Soutien à la recherche seulement. |
| demande\_iag | Texte | Indique si la demande portait sur l’IA générative (ex. Oui, Non). Soutien à la recherche seulement. |
| collaborateurs\_internes | Texte | Collègues de la bibliothèque impliqués dans la demande (ex. Aucun, DRIN). Soutien à la recherche seulement. |
| duree | Nombre | Durée du clavardage en secondes. Clavardage seulement; vide pour les autres sources. |
| cle\_demande | Texte | Clé technique (source-id, ex. clavardage-123) qui relie à demandes\_sujets. À masquer. |

## demandes\_sujets

Sujets (étiquettes) des clavardages. Une ligne par clavardage et par sujet: un clavardage peut avoir plusieurs sujets. Se relie à demandes par cle\_demande. Pour compter des clavardages, compter les cle\_demande distincts.

| Colonne | Type | Description |
| --- | --- | --- |
| cle\_demande | Texte | Clé technique qui relie à demandes.cle\_demande (source-id). À masquer. |
| sujet | Texte | Sujet du clavardage (ex. Référence, Soutien informatique, Déconnexion). Non précisé si le clavardage n'a aucun sujet. |
| journee | Date | Date du clavardage (jour seulement), reprise de demandes. |
| session | Date | Session du clavardage: 1er janvier, 1er mai ou 1er septembre de l’année. |

## evenements

Événements organisés par les bibliothèques (ateliers, formations, etc.). Une ligne par événement, avec son nombre d’inscrits (et non le nombre de participants, qui n'est pas connu ici).

| Colonne | Type | Description |
| --- | --- | --- |
| id | Texte | Identifiant de l’événement. Relie à inscriptions.evenement\_id. |
| titre | Texte | Titre de l’événement. |
| journee | Date | Date de début de l’événement. |
| session | Date | Session de l’événement: 1er janvier, 1er mai ou 1er septembre de l’année. |
| proprietaire | Texte | Nom de la personne qui a créé l’événement dans le système. |
| presentateur | Texte | Nom de la personne qui anime l’événement. Égal au propriétaire quand aucun présentateur n’est indiqué. |
| nb\_participants | Nombre | Nombre d’inscriptions à l’événement (pas de présences réelles). Peut être 0. |

## inscriptions

Inscriptions aux événements. Une ligne par personne inscrite à un événement. Se relie à evenements par evenement\_id. À noter que les usagers peuvent s'inscrire aux événements sans s'authentifier, et ainsi fournir une adresse courriel qui est hors UdeM. Dans ce cas, nous ne pouvons connaître sa discipline, et ça explique pourquoi une proportion importante des inscriptions n'est pas liée à une discipline. 

| Colonne | Type | Description |
| --- | --- | --- |
| id | Texte | Identifiant de l’inscription. Unique seulement avec evenement\_id. |
| evenement\_id | Texte | Identifiant de l’événement. Relie à evenements.id. |
| usager | Texte | Identifiant anonyme (haché) de la personne, si elle est retrouvée dans la clientèle. Vide sinon. À masquer. |
| courriel | Texte | Courriel haché (anonyme). À masquer. |
| discipline | Texte | Discipline de la personne inscrite. Vaut Inconnue si elle n’est pas retrouvée dans la clientèle. |
| bibliotheque | Texte | Bibliothèque de la discipline de la personne (ne dit pas où la personne va). Vaut Inconnue si la discipline est Inconnue. |
| journee | Date | Date de l’événement (jour seulement). Permet de filtrer les inscriptions par période sans passer par evenements. |
| session | Date | Session de l’événement: 1er janvier, 1er mai ou 1er septembre de l’année. |

## reservations

Réservations de salles dans les bibliothèques. Une ligne par réservation confirmée ou approuvée; les réservations provisoires, de test et de formation sont exclues.

| Colonne | Type | Description |
| --- | --- | --- |
| id | Nombre | Numéro séquentiel interne, sans signification métier. |
| usager | Texte | Identifiant anonyme (haché) de la personne, si retrouvée dans la clientèle. À masquer. |
| courriel | Texte | Courriel haché (anonyme). À masquer. |
| discipline | Texte | Discipline de la personne qui réserve. Vaut Inconnue si elle n’est pas retrouvée dans la clientèle. |
| bibliotheque | Texte | Bibliothèque de la discipline de la personne (ne dit pas où la personne va). Vaut Inconnue si la discipline est Inconnue. |
| journee | Date | Date de la réservation. |
| session | Date | Session: 1er janvier, 1er mai ou 1er septembre de l’année. |
| lieu | Texte | Bibliothèque (lieu) où se trouve la salle réservée. |
| categorie | Texte | Catégorie de la ressource réservée (ex. type de salle). |
| salle | Texte | Nom de la salle réservée. |

## sessions\_ordinateurs

Ouvertures de session sur les postes informatiques publics des bibliothèques. Une ligne par ouverture de session.

| Colonne | Type | Description |
| --- | --- | --- |
| id | Nombre | Numéro séquentiel interne, sans signification métier. |
| usager | Texte | Identifiant anonyme (haché) de la personne qui ouvre la session. À masquer; sert à compter les personnes distinctes. |
| courriel | Texte | Courriel haché (anonyme), si la personne est retrouvée dans la clientèle. À masquer. |
| discipline | Texte | Discipline de la personne. Vaut Inconnue si elle n’est pas retrouvée dans la clientèle. |
| bibliotheque | Texte | Bibliothèque de la discipline de la personne. Pour l’endroit du poste, utiliser lieu. Vaut Inconnue si la discipline est Inconnue. |
| session | Date | Session: 1er janvier, 1er mai ou 1er septembre de l’année. |
| journee | Date | Journée de l’ouverture de session (l’heure n’est pas conservée). |
| lieu | Texte | Bibliothèque (lieu) où se trouve le poste utilisé. |
| duree | Nombre | Durée de la session en minutes. |

## emprunts

Emprunts de documents depuis le 28 mai 2024, une ligne par emprunt. Usagers d’autres institutions exclus; documents d’autres institutions comptés (lieu = Bibliothèque extérieure).

| Colonne | Type | Description |
| --- | --- | --- |
| id | Nombre | Numéro séquentiel interne, sans signification métier. |
| usager | Texte | Identifiant anonyme (haché) de la personne, si retrouvée dans la clientèle. Vide sinon. À masquer. |
| courriel | Texte | Courriel haché (anonyme). Vide si la personne n’est pas retrouvée dans la clientèle. À masquer. |
| discipline | Texte | Discipline de la personne qui emprunte. Vaut Inconnue si elle n’est pas retrouvée dans la clientèle. |
| bibliotheque | Texte | Bibliothèque de la discipline de la personne qui emprunte (pas l’endroit de l’emprunt; voir lieu). Vaut Inconnue si la discipline est Inconnue. |
| session | Date | Session: 1er janvier, 1er mai ou 1er septembre de l’année. |
| journee | Date | Date de l’emprunt. |
| lieu | Texte | Bibliothèque (lieu) où le document a été emprunté. Vaut Bibliothèque extérieure pour un document provenant d’une autre institution. |

## proxy

Utilisation du proxy d’accès aux ressources électroniques, une ligne par personne et par journée (depuis le 14 juillet 2026). Seules les personnes retrouvées dans la clientèle sont conservées.

| Colonne | Type | Description |
| --- | --- | --- |
| id | Nombre | Numéro séquentiel interne, sans signification métier. |
| usager | Texte | Identifiant anonyme (haché) de la personne. Sert à compter les personnes distinctes. À masquer. |
| courriel | Texte | Courriel haché (anonyme) de la personne. À masquer. |
| discipline | Texte | Discipline de la personne. Vaut Inconnue si elle est dans la clientèle sans discipline. |
| bibliotheque | Texte | Bibliothèque de la discipline de la personne (pas de lieu pour le proxy). Vaut Inconnue si la discipline est Inconnue. |
| session | Date | Session: 1er janvier, 1er mai ou 1er septembre de l’année. |
| journee | Date | Journée d’utilisation du proxy. |
| nb\_minutes | Nombre | Minutes distinctes avec au moins une requête ce jour-là. Mesure l’étalement de l’activité, pas un temps de lecture. Quelques valeurs extrêmes (comptes automatisés). |
| nb\_domaines | Nombre | Domaines distincts consultés ce jour-là (plateformes de base, sans les services techniques comme doi.org). Mesure la diversité des accès. |

## frequentation

Fréquentation et occupation des bibliothèques, par lieu et par jour. Une ligne par jour et par lieu (bibliothèque physique). Non liée à des personnes.

| Colonne | Type | Description |
| --- | --- | --- |
| journee | Date | Date du jour. |
| session | Date | Session: 1er janvier, 1er mai ou 1er septembre de l’année. |
| lieu | Texte | Bibliothèque (lieu) où les mesures ont été prises. |
| frequentation | Nombre | Nombre d’entrées dans la bibliothèque ce jour-là (compteurs d’entrées). Additionner pour un total. |
| occupation | Nombre | Occupation de la journée en heures-personnes (relevés aux 15 minutes, somme divisée par 4, arrondie à l’entier). Additionner pour obtenir un total sur une période. |

## Objets d’analyse non exposés à Power BI

Ces objets servent aux analyses SQL de l’indicateur d’utilisation (points d’engagement). Ils ne font pas partie du modèle sémantique: Copilot ne les voit pas. Voir indicateur-utilisation-documentation.md.

| Objet | Type | Rôle |
| --- | --- | --- |
| poids\_services | Table | Points attribués à chaque service (ordinateurs, réservations, événements, emprunts). Modifiable en tout temps. |
| activites\_jour | Vue | Activités par personne, par jour et par service. Une ligne par personne: ne jamais exposer. |
| points\_usagers | Vue | Points par personne et par session. Une ligne par personne: ne jamais exposer. |
| population\_points | Vue | Points de chaque personne de la clientèle, avec 0 pour les personnes sans activité. Une ligne par personne: ne jamais exposer. |

## Sources

- [Instructions IA de Copilot (Microsoft Learn)](https://learn.microsoft.com/power-bi/create-reports/copilot-prepare-data-ai-instructions): limite de 10 000 caractères, emplacement dans Power BI, bonnes pratiques.
- [Adapter le modèle de données à Copilot (Microsoft Learn)](https://learn.microsoft.com/power-bi/create-reports/copilot-evaluate-data): descriptions des tables et colonnes, limitées aux 200 premiers caractères.
- [Schéma de données IA (Microsoft Learn)](https://learn.microsoft.com/en-us/power-bi/create-reports/copilot-prepare-data-ai-data-schema): choix des champs visibles par Copilot.
- [Préparer les données pour l’IA (Microsoft Learn)](https://learn.microsoft.com/power-bi/create-reports/copilot-prepare-data-ai): vue d’ensemble, exigences (Q&R activé).
