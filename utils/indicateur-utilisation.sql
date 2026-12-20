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
UPDATE poids_services SET points = 10 WHERE service = 'reservations';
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
WHERE EXTRACT(MONTH FROM session) <> 5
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



-- Indicateur d'utilisation: détail par discipline (étendue, intensité, répartition par service)
-- Prérequis: indicateur-utilisation.sql déjà exécuté (poids_services, activites_jour, points_usagers, population_points).
-- Les poids utilisés sont ceux de poids_services au moment de l'exécution.
-- Aucune personne n'est exposée dans les résultats: seulement des groupes d'au moins 50 personnes.

-- 1. Points par personne, session et service (vue de travail, une ligne par personne: ne pas exposer à Power BI)
CREATE OR REPLACE VIEW points_usagers_services AS
SELECT a.usager, a.session, a.service, SUM(a.quantite * p.points) AS points
FROM activites_jour a
JOIN poids_services p ON p.service = a.service
GROUP BY a.usager, a.session, a.service;

-- 2. G: étendue et intensité par discipline, avec la part de chaque service
--    étendue   = pct_actifs (part de la clientèle qui a utilisé au moins un service)
--    intensité = points_par_actif (points moyens des personnes actives seulement)
--    Pour changer le seuil de taille, modifiez le 50 dans le HAVING de disc.
WITH pers AS (
  SELECT c.session, c.discipline, c.usager,
         COALESCE(SUM(s.points), 0)                                          AS points,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'ordinateurs'), 0)  AS pts_ordinateurs,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'reservations'), 0) AS pts_reservations,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'evenements'), 0)   AS pts_evenements,
         COALESCE(SUM(s.points) FILTER (WHERE s.service = 'emprunts'), 0)     AS pts_emprunts
  FROM clientele c
  LEFT JOIN points_usagers_services s ON s.usager = c.usager AND s.session = c.session
  WHERE EXTRACT(MONTH FROM c.session) <> 5
  GROUP BY c.session, c.discipline, c.usager
),
disc AS (
  SELECT session, discipline,
         count(*)                                         AS nb_personnes,
         count(*) FILTER (WHERE points > 0)               AS nb_actifs,
         count(*) FILTER (WHERE pts_evenements > 0)       AS nb_pers_evenements,
         sum(points)                                      AS points,
         sum(pts_ordinateurs)                             AS pts_ordinateurs,
         sum(pts_reservations)                            AS pts_reservations,
         sum(pts_evenements)                              AS pts_evenements,
         sum(pts_emprunts)                                AS pts_emprunts
  FROM pers
  GROUP BY session, discipline
  HAVING count(*) >= 50
),
mediane_session AS (
  SELECT session,
         percentile_cont(0.5) WITHIN GROUP (ORDER BY 100.0 * nb_actifs / nb_personnes) AS med_etendue,
         percentile_cont(0.5) WITHIN GROUP (ORDER BY points / NULLIF(nb_actifs, 0))    AS med_intensite
  FROM disc
  GROUP BY session
)
SELECT d.session, d.discipline, d.nb_personnes,
       round(100.0 * d.nb_actifs / d.nb_personnes, 1)               AS pct_actifs,
       round(d.points / NULLIF(d.nb_actifs, 0), 1)                  AS points_par_actif,
       round(d.points / d.nb_personnes, 1)                          AS points_par_personne,
       round(100.0 * d.pts_ordinateurs  / NULLIF(d.points, 0), 1)   AS pct_ordinateurs,
       round(100.0 * d.pts_reservations / NULLIF(d.points, 0), 1)   AS pct_reservations,
       round(100.0 * d.pts_evenements   / NULLIF(d.points, 0), 1)   AS pct_evenements,
       round(100.0 * d.pts_emprunts     / NULLIF(d.points, 0), 1)   AS pct_emprunts,
       round(100.0 * d.nb_pers_evenements / d.nb_personnes, 1)      AS pct_pers_avec_evenement,
       CASE
         WHEN d.nb_actifs = 0 THEN NULL
         WHEN 100.0 * d.nb_actifs / d.nb_personnes >= m.med_etendue AND d.points / NULLIF(d.nb_actifs, 0) >= m.med_intensite THEN 'large et intense'
         WHEN 100.0 * d.nb_actifs / d.nb_personnes >= m.med_etendue THEN 'large et léger'
         WHEN d.points / NULLIF(d.nb_actifs, 0) >= m.med_intensite THEN 'restreint et intense'
         ELSE 'restreint et léger'
       END AS profil
FROM disc d
JOIN mediane_session m ON m.session = d.session
ORDER BY d.session, points_par_personne DESC;

-- 3. H: pour vérifier l'effet « cohorte »: événements qui concentrent les inscriptions d'une discipline
--    Montre, par session et discipline, les événements où au moins 10 personnes de la discipline sont inscrites,
--    et la part de la clientèle de la discipline que cela représente.
SELECT c.session, c.discipline, e.titre, e.journee,
       count(DISTINCT c.usager)                                                   AS nb_inscrits,
       round(100.0 * count(DISTINCT c.usager) / max(d.nb), 1)                     AS pct_de_la_discipline
FROM inscriptions i
JOIN evenements e ON e.id = i.evenement_id
JOIN clientele c  ON c.usager = i.usager AND c.session = e.session
JOIN (SELECT session, discipline, count(*) AS nb FROM clientele GROUP BY session, discipline) d
       ON d.session = c.session AND d.discipline = c.discipline
GROUP BY c.session, c.discipline, e.titre, e.journee
HAVING count(DISTINCT c.usager) >= 10
ORDER BY pct_de_la_discipline DESC, nb_inscrits DESC;




-- Indicateur d'utilisation: tendances par discipline (automne contre automne, hiver contre hiver)
-- Prérequis: indicateur-utilisation.sql et indicateur-disciplines-detail.sql (pour la vue points_usagers_services).
-- Les poids utilisés sont ceux de poids_services au moment de l'exécution.
-- L'été (mai) est exclu. On ne compare que des sessions de même type, et seulement les disciplines d'au moins 50 personnes
-- aux deux bouts de la période (modifiez le 50 dans la requête pour changer ce seuil).
-- Aucune personne n'est exposée dans les résultats.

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

-- 2. I: tendance par discipline, du premier au dernier automne (ou hiver)
--    pct_actifs: étendue (en points de pourcentage); points_par_actif: intensité (en %).
--    pente_*: variation moyenne par année, calculée sur toutes les sessions (moins sensible aux sessions extrêmes).
--    Seuils des étiquettes: étendue ±5 points de pourcentage, intensité ±20 %. Ajustez-les au besoin.
WITH base AS (
  SELECT *,
         100.0 * nb_actifs / nb_personnes          AS pct_actifs,
         points / NULLIF(nb_actifs, 0)             AS points_par_actif,
         points / nb_personnes                     AS points_par_personne
  FROM indicateur_discipline_session
  WHERE nb_personnes >= 50
),
bornes AS (
  SELECT periode, discipline,
         min(session) AS premiere, max(session) AS derniere, count(*) AS nb_sessions,
         regr_slope(pct_actifs, annee)            AS pente_pct_actifs,
         regr_slope(points_par_actif, annee)      AS pente_points_par_actif
  FROM base
  GROUP BY periode, discipline
  HAVING count(*) >= 3
)
SELECT b.periode, b.discipline,
       b.premiere AS session_debut, b.derniere AS session_fin, b.nb_sessions,
       d1.nb_personnes AS nb_personnes_fin,
       round(d0.pct_actifs::numeric, 1)                                             AS pct_actifs_debut,
       round(d1.pct_actifs::numeric, 1)                                             AS pct_actifs_fin,
       round((d1.pct_actifs - d0.pct_actifs)::numeric, 1)                           AS delta_pct_actifs,
       round(d0.points_par_actif::numeric, 1)                                       AS points_par_actif_debut,
       round(d1.points_par_actif::numeric, 1)                                       AS points_par_actif_fin,
       round((100.0 * (d1.points_par_actif / NULLIF(d0.points_par_actif, 0) - 1))::numeric, 0) AS var_pct_points_par_actif,
       round(d0.points_par_personne::numeric, 1)                                    AS points_par_personne_debut,
       round(d1.points_par_personne::numeric, 1)                                    AS points_par_personne_fin,
       round(b.pente_pct_actifs::numeric, 2)                                        AS pente_pct_actifs_par_an,
       round(b.pente_points_par_actif::numeric, 2)                                  AS pente_points_par_actif_par_an,
       round((100.0 * d0.pts_evenements / NULLIF(d0.points, 0))::numeric, 0)        AS pct_evenements_debut,
       round((100.0 * d1.pts_evenements / NULLIF(d1.points, 0))::numeric, 0)        AS pct_evenements_fin,
       CASE WHEN d1.pct_actifs - d0.pct_actifs >= 5 THEN 'hausse'
            WHEN d1.pct_actifs - d0.pct_actifs <= -5 THEN 'baisse'
            ELSE 'stable' END                                                       AS tendance_etendue,
       CASE WHEN d1.points_par_actif >= 1.2 * d0.points_par_actif THEN 'hausse'
            WHEN d1.points_par_actif <= 0.8 * d0.points_par_actif THEN 'baisse'
            ELSE 'stable' END                                                       AS tendance_intensite
FROM bornes b
JOIN base d0 ON d0.session = b.premiere AND d0.discipline = b.discipline
JOIN base d1 ON d1.session = b.derniere AND d1.discipline = b.discipline
ORDER BY b.periode, d1.points_par_personne - d0.points_par_personne;

-- 3. J: tendance de l'ensemble de la clientèle (pour situer les disciplines)
SELECT periode, session,
       sum(nb_personnes)                                                    AS nb_personnes,
       round(100.0 * sum(nb_actifs) / sum(nb_personnes), 1)                 AS pct_actifs,
       round(sum(points) / NULLIF(sum(nb_actifs), 0), 1)                    AS points_par_actif,
       round(100.0 * sum(pts_ordinateurs)  / NULLIF(sum(points), 0), 1)     AS pct_ordinateurs,
       round(100.0 * sum(pts_reservations) / NULLIF(sum(points), 0), 1)     AS pct_reservations,
       round(100.0 * sum(pts_evenements)   / NULLIF(sum(points), 0), 1)     AS pct_evenements,
       round(100.0 * sum(pts_emprunts)     / NULLIF(sum(points), 0), 1)     AS pct_emprunts
FROM indicateur_discipline_session
GROUP BY periode, session
ORDER BY periode, session;




-- Indicateur d'utilisation: tendances par discipline ET par service (automne contre automne, hiver contre hiver)
-- Prérequis: indicateur-utilisation.sql (vue activites_jour). Ne dépend pas des poids: on mesure l'usage lui-même.
--   étendue   = pct_utilisateurs: part de la clientèle de la discipline qui a utilisé le service dans la session
--   intensité = quantité par utilisateur, dans l'unité naturelle du service:
--               ordinateurs = heures (plafonnées à 8 h par jour), reservations = jours avec réservation,
--               evenements = inscriptions, emprunts = jours avec emprunt
-- L'été (mai) est exclu. Seules les disciplines d'au moins 50 personnes aux deux bouts sont retenues (modifiez le 50 au besoin).
-- Aucune personne n'est exposée dans les résultats.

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

-- 2. K: tendance par discipline et par service, du premier au dernier automne (ou hiver)
--    Étiquettes: « hausse » ou « baisse » si la variation relative dépasse 20 % ET change d'au moins 1 point de pourcentage
--    (étendue) ou si la variation de la quantité par utilisateur dépasse 20 % (intensité). Ajustez les seuils au besoin.
WITH base AS (
  SELECT *,
         100.0 * nb_utilisateurs / nb_personnes AS pct_utilisateurs,
         quantite / nb_utilisateurs             AS quantite_par_utilisateur
  FROM utilisation_discipline_service_session
  WHERE nb_personnes >= 50
),
bornes AS (
  SELECT periode, discipline, service,
         min(session) AS premiere, max(session) AS derniere, count(*) AS nb_sessions,
         regr_slope(pct_utilisateurs, annee)         AS pente_pct_utilisateurs,
         regr_slope(quantite_par_utilisateur, annee) AS pente_quantite
  FROM base
  GROUP BY periode, discipline, service
  HAVING count(*) >= 3
)
SELECT b.periode, b.service, b.discipline,
       b.premiere AS session_debut, b.derniere AS session_fin, b.nb_sessions,
       d1.nb_personnes AS nb_personnes_fin,
       round(d0.pct_utilisateurs::numeric, 1)                                   AS pct_utilisateurs_debut,
       round(d1.pct_utilisateurs::numeric, 1)                                   AS pct_utilisateurs_fin,
       round((d1.pct_utilisateurs - d0.pct_utilisateurs)::numeric, 1)           AS delta_pct_utilisateurs,
       round((100.0 * (d1.pct_utilisateurs / NULLIF(d0.pct_utilisateurs, 0) - 1))::numeric, 0) AS var_pct_relative_etendue,
       round(d0.quantite_par_utilisateur::numeric, 1)                           AS quantite_par_utilisateur_debut,
       round(d1.quantite_par_utilisateur::numeric, 1)                           AS quantite_par_utilisateur_fin,
       round((100.0 * (d1.quantite_par_utilisateur / NULLIF(d0.quantite_par_utilisateur, 0) - 1))::numeric, 0) AS var_pct_intensite,
       round(b.pente_pct_utilisateurs::numeric, 2)                              AS pente_pct_utilisateurs_par_an,
       CASE WHEN d1.pct_utilisateurs >= 1.2 * d0.pct_utilisateurs AND d1.pct_utilisateurs - d0.pct_utilisateurs >= 1 THEN 'hausse'
            WHEN d1.pct_utilisateurs <= 0.8 * d0.pct_utilisateurs AND d1.pct_utilisateurs - d0.pct_utilisateurs <= -1 THEN 'baisse'
            ELSE 'stable' END                                                   AS tendance_etendue,
       CASE WHEN d1.quantite_par_utilisateur >= 1.2 * d0.quantite_par_utilisateur THEN 'hausse'
            WHEN d1.quantite_par_utilisateur <= 0.8 * d0.quantite_par_utilisateur THEN 'baisse'
            ELSE 'stable' END                                                   AS tendance_intensite
FROM bornes b
JOIN base d0 ON d0.session = b.premiere AND d0.discipline = b.discipline AND d0.service = b.service
JOIN base d1 ON d1.session = b.derniere AND d1.discipline = b.discipline AND d1.service = b.service
ORDER BY b.service, b.periode, d1.pct_utilisateurs - d0.pct_utilisateurs;

-- 3. L: tendance de l'ensemble de la clientèle, par service
WITH effectif AS (
  SELECT session, count(*) AS nb_personnes
  FROM clientele
  WHERE EXTRACT(MONTH FROM session) IN (1, 9)
  GROUP BY session
)
SELECT u.periode, u.session, u.service, e.nb_personnes,
       sum(u.nb_utilisateurs)                                        AS nb_utilisateurs,
       round(100.0 * sum(u.nb_utilisateurs) / e.nb_personnes, 1)     AS pct_utilisateurs,
       round(sum(u.quantite) / sum(u.nb_utilisateurs), 1)            AS quantite_par_utilisateur
FROM utilisation_discipline_service_session u
JOIN effectif e ON e.session = u.session
GROUP BY u.periode, u.session, u.service, e.nb_personnes
ORDER BY u.service, u.periode, u.session;
