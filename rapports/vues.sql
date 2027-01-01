-- Toutes les vues de rapports, dans l'ordre de dépendance.
-- À lancer quand les vues doivent être recréées (par exemple après migration-simplification.sql, qui les supprime
-- pour pouvoir modifier le type de certaines colonnes). Peut être relancé en tout temps: les vues sont remplacées.
--
-- Ce fichier est copié des scripts rapports/indicateur-utilisation.sql, indicateur-par-cycle.sql,
-- tableau-de-bord-engagement.sql et profils-usagers.sql. Si une vue change dans un de ces scripts, refaire la copie ici.
-- Aucune de ces vues n'est exposée à Power BI (elles contiennent une ligne par personne ou servent aux analyses SQL).
--
-- Prérequis: les tables de l'entrepôt (clientele, emprunts, reservations, sessions_ordinateurs, proxy, inscriptions)
-- et la table poids_services, créée ici si elle n'existe pas (les poids existants ne sont jamais modifiés).

CREATE TABLE IF NOT EXISTS poids_services (service varchar PRIMARY KEY, points numeric NOT NULL, unite varchar);
INSERT INTO poids_services VALUES
  ('ordinateurs',  1, 'par heure d''ordinateur (plafonnée à 8 h par jour)'),
  ('reservations', 10, 'par jour avec au moins une réservation de salle'),
  ('evenements',  100, 'par inscription à un événement'),
  ('emprunts',     5, 'par jour avec au moins un emprunt')
ON CONFLICT (service) DO NOTHING;

-- 2. Les activités par personne, par jour et par service, avec la quantité à multiplier par le poids
--    La table emprunts doit exister (elle peut être vide).
CREATE OR REPLACE VIEW activites_jour AS
SELECT usager, session, journee, 'ordinateurs'::varchar AS service,
       LEAST(SUM(duree), 480) / 60.0 AS quantite
FROM sessions_ordinateurs
WHERE usager IS NOT NULL AND duree IS NOT NULL
GROUP BY usager, session, journee
UNION ALL
SELECT usager, session, journee, 'reservations'::varchar, 1::numeric
FROM reservations
WHERE usager IS NOT NULL
GROUP BY usager, session, journee
UNION ALL
SELECT i.usager, e.session, e.journee, 'evenements'::varchar, count(*)::numeric
FROM inscriptions i
JOIN evenements e ON e.id = i.evenement_id
WHERE i.usager IS NOT NULL
GROUP BY i.usager, e.session, e.journee
UNION ALL
SELECT usager, session, journee, 'emprunts'::varchar, 1::numeric
FROM emprunts
WHERE usager IS NOT NULL
GROUP BY usager, session, journee;

-- 3. Points par personne et par session
CREATE OR REPLACE VIEW points_usagers AS
SELECT a.usager, a.session,
       SUM(a.quantite * p.points) AS points,
       COUNT(DISTINCT a.journee) AS jours_actifs,
       COUNT(DISTINCT a.service) AS nb_services
FROM activites_jour a
JOIN poids_services p ON p.service = a.service
GROUP BY a.usager, a.session;

-- A. Intensité par discipline (population = clientèle de la session, y compris les personnes sans activité)
CREATE OR REPLACE VIEW population_points AS
SELECT c.session, c.usager, c.fonction, c.niveau, c.discipline,
       COALESCE(p.points, 0) AS points,
       COALESCE(p.nb_services, 0) AS nb_services
FROM clientele c
LEFT JOIN points_usagers p ON p.usager = c.usager AND p.session = c.session;

-- 1. Points par personne, session et service (vue de travail, une ligne par personne: ne pas exposer à Power BI)
CREATE OR REPLACE VIEW points_usagers_services AS
SELECT a.usager, a.session, a.service, SUM(a.quantite * p.points) AS points
FROM activites_jour a
JOIN poids_services p ON p.service = a.service
GROUP BY a.usager, a.session, a.service;

-- 1. Une ligne par discipline et par session (hiver et automne seulement): vue réutilisable
CREATE OR REPLACE VIEW indicateur_discipline_session AS
WITH pers AS (
  SELECT c.session, c.discipline, c.usager,
         COALESCE(SUM(s.points), 0)                                          AS points,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'ordinateurs'), 0)  AS pts_ordinateurs,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'reservations'), 0) AS pts_reservations,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'evenements'), 0)   AS pts_evenements,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'emprunts'), 0)     AS pts_emprunts
  FROM clientele c
  LEFT JOIN points_usagers_services s ON s.usager = c.usager AND s.session = c.session
  WHERE EXTRACT(MONTH FROM c.session) IN (1, 9)
  GROUP BY c.session, c.discipline, c.usager
)
SELECT session, discipline,
       CASE EXTRACT(MONTH FROM session) WHEN 1 THEN 'hiver' ELSE 'automne' END AS periode,
       EXTRACT(YEAR FROM session)::int                  AS annee,
       count(*)                                         AS nb_personnes,
       count(*) FILTER (WHERE points > 0)               AS nb_actifs,
       sum(points)                                      AS points,
       sum(pts_ordinateurs)                             AS pts_ordinateurs,
       sum(pts_reservations)                            AS pts_reservations,
       sum(pts_evenements)                              AS pts_evenements,
       sum(pts_emprunts)                                AS pts_emprunts
FROM pers
GROUP BY session, discipline;

-- 1. Une ligne par discipline, session et service: vue réutilisable
CREATE OR REPLACE VIEW utilisation_discipline_service_session AS
WITH effectif AS (
  SELECT session, discipline, count(*) AS nb_personnes
  FROM clientele
  WHERE EXTRACT(MONTH FROM session) IN (1, 9)
  GROUP BY session, discipline
),
usage AS (
  SELECT c.session, c.discipline, a.service,
         count(DISTINCT c.usager) AS nb_utilisateurs,
         sum(a.quantite)          AS quantite
  FROM clientele c
  JOIN activites_jour a ON a.usager = c.usager AND a.session = c.session
  WHERE EXTRACT(MONTH FROM c.session) IN (1, 9)
  GROUP BY c.session, c.discipline, a.service
)
SELECT e.session, e.discipline,
       CASE EXTRACT(MONTH FROM e.session) WHEN 1 THEN 'hiver' ELSE 'automne' END AS periode,
       EXTRACT(YEAR FROM e.session)::int AS annee,
       u.service, e.nb_personnes, u.nb_utilisateurs, u.quantite
FROM effectif e
JOIN usage u ON u.session = e.session AND u.discipline = e.discipline;

-- 1. Définition des groupes (la seule vue à modifier pour changer le regroupement)
CREATE OR REPLACE VIEW clientele_cycle AS
SELECT session, usager, discipline,
       CASE
         WHEN niveau IN ('Étudiant - 1er cycle', 'Étudiant - Certificat', 'Étudiant - Médecine 3e cycle') THEN 'premier cycle'
         ELSE 'cycles supérieurs'
       END AS groupe
FROM clientele
WHERE niveau IN ('Étudiant - 1er cycle', 'Étudiant - Certificat', 'Étudiant - Médecine 3e cycle',
                 'Étudiant - 2e cycle', 'Étudiant - 3e cycle')
  AND EXTRACT(MONTH FROM session) IN (1, 9);

-- 2. Une ligne par groupe, discipline et session (hiver et automne): vue réutilisable
CREATE OR REPLACE VIEW indicateur_discipline_session_cycle AS
WITH pers AS (
  SELECT c.session, c.groupe, c.discipline, c.usager,
         COALESCE(SUM(s.points), 0)                                          AS points,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'ordinateurs'), 0)  AS pts_ordinateurs,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'reservations'), 0) AS pts_reservations,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'evenements'), 0)   AS pts_evenements,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'emprunts'), 0)     AS pts_emprunts
  FROM clientele_cycle c
  LEFT JOIN points_usagers_services s ON s.usager = c.usager AND s.session = c.session
  GROUP BY c.session, c.groupe, c.discipline, c.usager
)
SELECT session, groupe, discipline,
       CASE EXTRACT(MONTH FROM session) WHEN 1 THEN 'hiver' ELSE 'automne' END AS periode,
       EXTRACT(YEAR FROM session)::int                  AS annee,
       count(*)                                         AS nb_personnes,
       count(*) FILTER (WHERE points > 0)               AS nb_actifs,
       count(*) FILTER (WHERE pts_evenements > 0)       AS nb_pers_evenements,
       sum(points)                                      AS points,
       sum(pts_ordinateurs)                             AS pts_ordinateurs,
       sum(pts_reservations)                            AS pts_reservations,
       sum(pts_evenements)                              AS pts_evenements,
       sum(pts_emprunts)                                AS pts_emprunts
FROM pers
GROUP BY session, groupe, discipline;

-- 3. Une ligne par groupe, discipline, session et service (ne dépend pas des poids): vue réutilisable
CREATE OR REPLACE VIEW utilisation_discipline_service_session_cycle AS
WITH effectif AS (
  SELECT session, groupe, discipline, count(*) AS nb_personnes
  FROM clientele_cycle
  GROUP BY session, groupe, discipline
),
usage AS (
  SELECT c.session, c.groupe, c.discipline, a.service,
         count(DISTINCT c.usager) AS nb_utilisateurs,
         sum(a.quantite)          AS quantite
  FROM clientele_cycle c
  JOIN activites_jour a ON a.usager = c.usager AND a.session = c.session
  GROUP BY c.session, c.groupe, c.discipline, a.service
)
SELECT e.session, e.groupe, e.discipline,
       CASE EXTRACT(MONTH FROM e.session) WHEN 1 THEN 'hiver' ELSE 'automne' END AS periode,
       EXTRACT(YEAR FROM e.session)::int AS annee,
       u.service, e.nb_personnes, u.nb_utilisateurs, u.quantite
FROM effectif e
JOIN usage u ON u.session = e.session AND u.groupe = e.groupe AND u.discipline = e.discipline;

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

-- 4. Quantité des activités qui se font dans une bibliothèque physique (un lieu), par personne, session et lieu
--    (emprunts: lieu de l'emprunt; réservations: lieu de la salle; ordinateurs: lieu du poste)
--    La colonne s'appelle lieu: la vue est supprimée d'abord, parce qu'une vue ne peut pas changer le nom de ses colonnes.
DROP VIEW IF EXISTS tdb_quantites_lieu;

CREATE VIEW tdb_quantites_lieu AS
WITH p AS (SELECT * FROM tdb_parametres)
SELECT usager, session, COALESCE(lieu, 'Inconnue') AS lieu,
       'emprunts'::varchar AS activite, count(DISTINCT journee)::numeric AS quantite
FROM emprunts, p
WHERE usager IS NOT NULL AND journee BETWEEN p.debut AND p.fin
GROUP BY usager, session, COALESCE(lieu, 'Inconnue')
UNION ALL
SELECT usager, session, COALESCE(lieu, 'Inconnue'), 'reservations'::varchar, count(DISTINCT journee)::numeric
FROM reservations, p
WHERE usager IS NOT NULL AND journee BETWEEN p.debut AND p.fin
GROUP BY usager, session, COALESCE(lieu, 'Inconnue')
UNION ALL
SELECT usager, session, lieu, 'ordinateurs'::varchar, sum(heures)
FROM (
  -- le plafond de 8 h par jour s'applique ici par lieu
  SELECT usager, session, journee, COALESCE(lieu, 'Inconnue') AS lieu,
         LEAST(sum(duree), 480) / 60.0 AS heures
  FROM sessions_ordinateurs, p
  WHERE usager IS NOT NULL AND duree IS NOT NULL AND journee BETWEEN p.debut AND p.fin
  GROUP BY usager, session, journee, COALESCE(lieu, 'Inconnue')
) o
GROUP BY usager, session, lieu;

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

-- 0. Paramètres: la session (date du 1er jour) et la taille minimale d'un groupe
CREATE OR REPLACE VIEW pu_parametres AS
SELECT DATE '2026-09-01' AS session, 10 AS taille_min;
