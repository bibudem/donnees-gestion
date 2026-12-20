-- Indicateur d'intensité d'utilisation des services de la bibliothèque
-- Testé sur des données synthétiques (pas sur vos données réelles). Les poids sont des exemples à discuter.
--
-- Principes:
--  * Ordinateurs: on compte les heures (minutes divisées par 60, plafonnées à 8 h par jour et par personne). Autres services: une fois par jour d'utilisation (inscriptions: une par événement).
--  * La population de référence est la table clientele de la session (les personnes sans activité comptent, à 0 point).
--  * Les demandes (référence, soutien, clavardage) et la fréquentation ne sont pas liées à des personnes: elles sont exclues.
--  * Les emprunts sont inclus: s'il n'y en a pas (table vide), ils ne changent rien. Mettre leur poids à 0 pour comparer des sessions avec et sans données d'emprunts.

-- 1. Les poids (modifiables en tout temps). unite = ce que le poids multiplie.
CREATE TABLE poids_services (service varchar PRIMARY KEY, points numeric NOT NULL, unite varchar);
INSERT INTO poids_services VALUES
  ('ordinateurs',  1, 'par heure d''ordinateur (plafonnée à 8 h par jour)'),
  ('reservations', 10, 'par jour avec au moins une réservation de salle'),
  ('evenements',  50, 'par inscription à un événement'),
  ('emprunts',     2, 'par jour avec au moins un emprunt');
UPDATE poids_services SET points = 1  WHERE service = 'ordinateurs';
UPDATE poids_services SET points = 15 WHERE service = 'reservations';
UPDATE poids_services SET points = 100 WHERE service = 'evenements';
UPDATE poids_services SET points = 5  WHERE service = 'emprunts';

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

-- ======================  ANALYSES  ======================

-- A. Intensité par discipline (population = clientèle de la session, y compris les personnes sans activité)
CREATE OR REPLACE VIEW population_points AS
SELECT c.session, c.usager, c.fonction, c.niveau, c.discipline,
       COALESCE(p.points, 0) AS points,
       COALESCE(p.nb_services, 0) AS nb_services
FROM clientele c
LEFT JOIN points_usagers p ON p.usager = c.usager AND p.session = c.session;

SELECT session, discipline,
       count(*) AS nb_personnes,
       round(sum(points) / count(*), 1) AS points_par_personne,
       round(100.0 * count(*) FILTER (WHERE points > 0) / count(*), 1) AS pct_actifs,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY points) AS mediane
FROM population_points
GROUP BY session, discipline
HAVING count(*) >= 10
ORDER BY session, points_par_personne DESC;

-- B. Concentration: part des points détenue par les 20 % les plus actifs
WITH classe AS (
  SELECT session, usager, points,
         row_number() OVER (PARTITION BY session ORDER BY points DESC, usager) AS rang,
         count(*) OVER (PARTITION BY session) AS n,
         sum(points) OVER (PARTITION BY session) AS total,
         sum(points) OVER (PARTITION BY session ORDER BY points DESC, usager) AS cumul
  FROM population_points
)
SELECT session,
       max(n) AS nb_personnes,
       round(100.0 * max(cumul) FILTER (WHERE rang = ceil(0.2 * n)) / NULLIF(max(total), 0), 1) AS pct_points_des_20pct_plus_actifs,
       round(100.0 * max(cumul) FILTER (WHERE rang = ceil(0.1 * n)) / NULLIF(max(total), 0), 1) AS pct_points_des_10pct_plus_actifs
FROM classe
GROUP BY session;

-- C. Courbe de concentration par déciles (à exposer à Power BI à la place des personnes)
WITH classe AS (
  SELECT session, points, ntile(10) OVER (PARTITION BY session ORDER BY points DESC, usager) AS decile
  FROM population_points
)
SELECT session, decile, count(*) AS nb_personnes, sum(points) AS points,
       round(100.0 * sum(points) / NULLIF(sum(sum(points)) OVER (PARTITION BY session), 0), 1) AS pct_points
FROM classe
GROUP BY session, decile
ORDER BY session, decile;

-- D. Sans poids: nombre de services différents utilisés par personne
SELECT session, fonction, nb_services, count(*) AS nb_personnes,
       round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY session, fonction), 1) AS pct
FROM population_points
GROUP BY session, fonction, nb_services
ORDER BY session, fonction, nb_services;

-- E. Sensibilité au choix des poids: les classements des disciplines changent-ils?
--    A = poids ci-dessus, B = tous égaux à 1, C = poids plus doux. Ajoutez des variantes dans VALUES.
WITH variantes(nom, service, points) AS (
  VALUES ('A', 'ordinateurs', 1), ('A', 'reservations', 15), ('A', 'evenements', 100), ('A', 'emprunts', 5),
         ('B', 'ordinateurs', 1), ('B', 'reservations', 1), ('B', 'evenements', 1),  ('B', 'emprunts', 1),
         ('C', 'ordinateurs', 1), ('C', 'reservations', 3), ('C', 'evenements', 10), ('C', 'emprunts', 1)
),
pts AS (
  SELECT v.nom, j.usager, j.session, sum(j.quantite * v.points) AS points
  FROM activites_jour j JOIN variantes v ON v.service = j.service
  GROUP BY v.nom, j.usager, j.session
),
disc AS (
  SELECT pts.nom, c.session, c.discipline, sum(pts.points) / count(DISTINCT c.usager) AS par_personne
  FROM clientele c JOIN pts ON pts.usager = c.usager AND pts.session = c.session
  GROUP BY pts.nom, c.session, c.discipline
),
rangs AS (
  SELECT nom, session, discipline, rank() OVER (PARTITION BY nom, session ORDER BY par_personne DESC) AS rang
  FROM disc
)
SELECT a.session, b.nom AS variante_comparee_a_A, round(corr(a.rang, b.rang)::numeric, 2) AS correlation_des_rangs
FROM rangs a JOIN rangs b ON b.session = a.session AND b.discipline = a.discipline AND b.nom <> 'A'
WHERE a.nom = 'A'
GROUP BY a.session, b.nom
ORDER BY a.session, b.nom;

-- F. Quelle part des points vient de chaque service? (pour voir si un service domine)
SELECT a.session, a.service,
       round(sum(a.quantite * p.points)) AS points,
       round(100.0 * sum(a.quantite * p.points) / NULLIF(sum(sum(a.quantite * p.points)) OVER (PARTITION BY a.session), 0), 1) AS pct_des_points,
       count(DISTINCT a.usager) AS personnes
FROM activites_jour a JOIN poids_services p ON p.service = a.service
GROUP BY a.session, a.service
ORDER BY a.session, a.service;
