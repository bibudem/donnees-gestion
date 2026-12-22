-- Données du tableau de bord « engagement des usagers »
-- Produit 4 fichiers CSV (requêtes 1 à 4, en bas). Les calculs (pondération, étendue, intensité, regroupements)
-- se font dans la page HTML à partir de ces fichiers: les quantités ci-dessous ne sont donc PAS pondérées.
--
-- Fonctionnement
--   * Les vues tdb_* sont créées une seule fois (CREATE OR REPLACE: on peut relancer le fichier).
--   * Chaque requête numérotée produit un CSV: exécutez-la, puis téléchargez le résultat en CSV
--     (pgAdmin: bouton « Download as CSV » du panneau de résultats; encodage UTF-8, séparateur « ; » ou « , »,
--     le même pour les 4 fichiers).
--
-- Exigences: tables clientele, emprunts, inscriptions, evenements, reservations, sessions_ordinateurs et proxy
-- (patchs emprunts-harmonisation et proxy appliqués; la colonne session est une date partout).
--
-- Les activités et leur quantité (ce que la page multipliera par la pondération)
--   emprunts      (code binaire  1)  jours avec au moins un emprunt
--   inscriptions  (code binaire  2)  inscriptions à un événement (une par inscription)
--   reservations  (code binaire  4)  jours avec au moins une réservation de salle
--   ordinateurs   (code binaire  8)  HEURES d'ordinateur (minutes / 60, plafonnées à 8 h par jour et par personne)
--   proxy         (code binaire 16)  jours avec au moins une utilisation du proxy
-- Ce sont les mêmes quantités que celles de l'indicateur d'utilisation (activites_jour), sauf pour le proxy (nouveau).
--
-- Le « motif » d'une personne = la somme des codes binaires des activités qu'elle a faites dans la session
-- (0 = aucune activité). Une ligne de CSV = un groupe (session, discipline, fonction, niveau, motif):
-- le nombre de personnes qui ont exactement ce motif et la somme de leurs quantités. Aucune ligne ne décrit une personne,
-- et on peut calculer exactement, pour n'importe quelle sélection d'activités, l'étendue (personnes ayant fait au moins une
-- des activités choisies) et l'intensité (quantité pondérée / personnes actives), ce que de simples totaux par activité ne permettraient pas.
--
-- Confidentialité: les groupes (session, discipline, fonction, niveau) de moins de taille_min personnes sont retirés.
-- Un motif rare dans un groupe peut ne représenter qu'une seule personne (sans identifiant): c'est un risque faible mais réel,
-- à garder en tête si le fichier HTML est largement diffusé. Augmentez taille_min si nécessaire.

-- 0. Paramètres (modifiables): période, taille minimale d'un groupe
CREATE OR REPLACE VIEW tdb_parametres AS
SELECT 10 AS taille_min,
       DATE '2022-05-01' AS debut,
       DATE '2026-12-31' AS fin;

-- 1. La clientèle de chaque session (population de référence: les personnes sans activité comptent)
CREATE OR REPLACE VIEW tdb_clientele AS
SELECT DISTINCT ON (c.session, c.usager)
       c.session, c.usager, c.fonction, c.niveau,
       COALESCE(c.discipline, 'Inconnue') AS discipline
FROM clientele c
CROSS JOIN tdb_parametres p
WHERE c.session BETWEEN p.debut AND p.fin
ORDER BY c.session, c.usager;

-- 2. Les groupes assez grands pour être publiés
CREATE OR REPLACE VIEW tdb_groupes AS
SELECT c.session, c.discipline, c.fonction, c.niveau, count(*) AS nb_personnes
FROM tdb_clientele c
CROSS JOIN tdb_parametres p
GROUP BY c.session, c.discipline, c.fonction, c.niveau, p.taille_min
HAVING count(*) >= p.taille_min;

-- 3. Quantité de chaque activité par personne et par session
CREATE OR REPLACE VIEW tdb_quantites AS
WITH p AS (SELECT * FROM tdb_parametres)
SELECT usager, session, 'emprunts'::varchar AS activite, count(DISTINCT journee)::numeric AS quantite
FROM emprunts, p
WHERE usager IS NOT NULL AND journee BETWEEN p.debut AND p.fin
GROUP BY usager, session
UNION ALL
SELECT i.usager, e.session, 'inscriptions'::varchar, count(*)::numeric
FROM inscriptions i
JOIN evenements e ON e.id = i.evenement_id
CROSS JOIN p
WHERE i.usager IS NOT NULL AND e.journee BETWEEN p.debut AND p.fin
GROUP BY i.usager, e.session
UNION ALL
SELECT usager, session, 'reservations'::varchar, count(DISTINCT journee)::numeric
FROM reservations, p
WHERE usager IS NOT NULL AND journee BETWEEN p.debut AND p.fin
GROUP BY usager, session
UNION ALL
SELECT usager, session, 'ordinateurs'::varchar, sum(heures)
FROM (
  SELECT usager, session, journee, LEAST(sum(duree), 480) / 60.0 AS heures
  FROM sessions_ordinateurs, p
  WHERE usager IS NOT NULL AND duree IS NOT NULL AND journee BETWEEN p.debut AND p.fin
  GROUP BY usager, session, journee
) o
GROUP BY usager, session
UNION ALL
SELECT usager, session, 'proxy'::varchar, count(DISTINCT journee)::numeric
FROM proxy, p
WHERE usager IS NOT NULL AND journee BETWEEN p.debut AND p.fin
GROUP BY usager, session;

-- 4. Quantité des activités qui se font dans une bibliothèque, par personne, session et bibliothèque utilisée
--    (emprunts: lieu de l'emprunt; réservations: bibliothèque de la salle; ordinateurs: bibliothèque du poste)
CREATE OR REPLACE VIEW tdb_quantites_lieu AS
WITH p AS (SELECT * FROM tdb_parametres)
SELECT usager, session, COALESCE(lieu, 'Inconnue') AS bibliotheque_utilisee,
       'emprunts'::varchar AS activite, count(DISTINCT journee)::numeric AS quantite
FROM emprunts, p
WHERE usager IS NOT NULL AND journee BETWEEN p.debut AND p.fin
GROUP BY usager, session, COALESCE(lieu, 'Inconnue')
UNION ALL
SELECT usager, session, COALESCE(bibliotheque, 'Inconnue'), 'reservations'::varchar, count(DISTINCT journee)::numeric
FROM reservations, p
WHERE usager IS NOT NULL AND journee BETWEEN p.debut AND p.fin
GROUP BY usager, session, COALESCE(bibliotheque, 'Inconnue')
UNION ALL
SELECT usager, session, bibliotheque_utilisee, 'ordinateurs'::varchar, sum(heures)
FROM (
  -- le plafond de 8 h par jour s'applique ici par bibliothèque
  SELECT usager, session, journee, COALESCE(lieu, 'Inconnue') AS bibliotheque_utilisee,
         LEAST(sum(duree), 480) / 60.0 AS heures
  FROM sessions_ordinateurs, p
  WHERE usager IS NOT NULL AND duree IS NOT NULL AND journee BETWEEN p.debut AND p.fin
  GROUP BY usager, session, journee, COALESCE(lieu, 'Inconnue')
) o
GROUP BY usager, session, bibliotheque_utilisee;


-- 5. Première et dernière journée de données de chaque activité (dans la période)
CREATE OR REPLACE VIEW tdb_bornes AS
WITH p AS (SELECT * FROM tdb_parametres)
SELECT 'emprunts'::varchar AS activite, min(journee) AS premiere, max(journee) AS derniere
FROM emprunts, p WHERE journee BETWEEN p.debut AND p.fin
UNION ALL
SELECT 'inscriptions', min(e.journee), max(e.journee)
FROM evenements e, p
WHERE e.journee BETWEEN p.debut AND p.fin AND EXISTS (SELECT 1 FROM inscriptions i WHERE i.evenement_id = e.id)
UNION ALL
SELECT 'reservations', min(journee), max(journee) FROM reservations, p WHERE journee BETWEEN p.debut AND p.fin
UNION ALL
SELECT 'ordinateurs', min(journee), max(journee) FROM sessions_ordinateurs, p WHERE journee BETWEEN p.debut AND p.fin
UNION ALL
SELECT 'proxy', min(journee), max(journee) FROM proxy, p WHERE journee BETWEEN p.debut AND p.fin;


-- ======================  LES 4 FICHIERS CSV  ======================

-- 1. tdb_profils.csv: toutes les activités, par groupe et par motif
WITH m AS MATERIALIZED (
  SELECT usager, session,
         sum(CASE activite WHEN 'emprunts' THEN 1 WHEN 'inscriptions' THEN 2 WHEN 'reservations' THEN 4 WHEN 'ordinateurs' THEN 8 WHEN 'proxy' THEN 16 END) AS motif,
         sum(quantite) FILTER (WHERE activite = 'emprunts') AS emprunts,
         sum(quantite) FILTER (WHERE activite = 'inscriptions') AS inscriptions,
         sum(quantite) FILTER (WHERE activite = 'reservations') AS reservations,
         sum(quantite) FILTER (WHERE activite = 'ordinateurs') AS ordinateurs,
         sum(quantite) FILTER (WHERE activite = 'proxy') AS proxy
  FROM tdb_quantites
  GROUP BY usager, session
),
c AS MATERIALIZED (
  SELECT c.* FROM tdb_clientele c
  JOIN tdb_groupes g ON g.session = c.session AND g.discipline = c.discipline AND g.fonction = c.fonction AND g.niveau = c.niveau
)
SELECT c.session, c.discipline, c.fonction, c.niveau,
       COALESCE(m.motif, 0)::int AS motif,
       count(*) AS nb_personnes,
       COALESCE(sum(m.emprunts), 0) AS q_emprunts,
       COALESCE(sum(m.inscriptions), 0) AS q_inscriptions,
       COALESCE(sum(m.reservations), 0) AS q_reservations,
       round(COALESCE(sum(m.ordinateurs), 0), 2) AS q_ordinateurs,
       COALESCE(sum(m.proxy), 0) AS q_proxy
FROM c
LEFT JOIN m ON m.usager = c.usager AND m.session = c.session
GROUP BY c.session, c.discipline, c.fonction, c.niveau, COALESCE(m.motif, 0)
ORDER BY c.session, c.discipline, c.fonction, c.niveau, motif;


-- 2. tdb_bibliotheques.csv: activités en bibliothèque, par groupe, bibliothèque utilisée et motif
--    (mêmes codes binaires; le motif ne contient que emprunts 1, réservations 4, ordinateurs 8).
--    La population du groupe se trouve dans tdb_profils.csv (somme de nb_personnes).
WITH m AS MATERIALIZED (
  SELECT usager, session, bibliotheque_utilisee,
         sum(CASE activite WHEN 'emprunts' THEN 1 WHEN 'reservations' THEN 4 WHEN 'ordinateurs' THEN 8 END) AS motif,
         sum(quantite) FILTER (WHERE activite = 'emprunts') AS emprunts,
         sum(quantite) FILTER (WHERE activite = 'reservations') AS reservations,
         sum(quantite) FILTER (WHERE activite = 'ordinateurs') AS ordinateurs
  FROM tdb_quantites_lieu
  GROUP BY usager, session, bibliotheque_utilisee
),
c AS MATERIALIZED (
  SELECT c.* FROM tdb_clientele c
  JOIN tdb_groupes g ON g.session = c.session AND g.discipline = c.discipline AND g.fonction = c.fonction AND g.niveau = c.niveau
)
SELECT c.session, c.discipline, c.fonction, c.niveau,
       m.bibliotheque_utilisee,
       m.motif::int AS motif,
       count(*) AS nb_personnes,
       COALESCE(sum(m.emprunts), 0) AS q_emprunts,
       COALESCE(sum(m.reservations), 0) AS q_reservations,
       round(COALESCE(sum(m.ordinateurs), 0), 2) AS q_ordinateurs
FROM c
JOIN m ON m.usager = c.usager AND m.session = c.session
GROUP BY c.session, c.discipline, c.fonction, c.niveau, m.bibliotheque_utilisee, m.motif
ORDER BY c.session, c.discipline, c.fonction, c.niveau, m.bibliotheque_utilisee, motif;


-- 3. tdb_activites.csv: les activités, leur code binaire, leur unité et les dates couvertes par les données
SELECT a.activite, a.code, a.libelle, a.unite, a.en_bibliotheque, b.premiere_journee, b.derniere_journee
FROM (VALUES
  ('emprunts',     1, 'Emprunts',        'jours avec emprunt',      true),
  ('inscriptions', 2, 'Inscriptions',    'inscriptions',            false),
  ('reservations', 4, 'Réservations',    'jours avec réservation',  true),
  ('ordinateurs',  8, 'Ordinateurs',     'heures',                  true),
  ('proxy',       16, 'Proxy',           'jours avec utilisation',  false)
) a(activite, code, libelle, unite, en_bibliotheque)
JOIN (SELECT activite, premiere AS premiere_journee, derniere AS derniere_journee FROM tdb_bornes
) b ON b.activite = a.activite
ORDER BY a.code;


-- 4. tdb_couverture.csv: pour chaque session et chaque activité, la part des jours de la session (jusqu'à hier) couverte par les données.
--    La page s'en sert pour signaler les comparaisons non valides (p. ex. proxy avant juillet 2026).
WITH sessions AS (
  SELECT DISTINCT session FROM tdb_clientele
),
jours AS (
  SELECT s.session,
         s.session AS debut,
         LEAST((s.session + INTERVAL '4 months' - INTERVAL '1 day')::date, CURRENT_DATE - 1, p.fin) AS fin
  FROM sessions s CROSS JOIN tdb_parametres p
),
bornes AS (SELECT activite, premiere, derniere FROM tdb_bornes)
SELECT j.session, b.activite,
       round(GREATEST(0, LEAST(j.fin, b.derniere) - GREATEST(j.debut, b.premiere) + 1)::numeric
             / NULLIF(j.fin - j.debut + 1, 0), 3) AS couverture
FROM jours j CROSS JOIN bornes b
ORDER BY j.session, b.activite;

