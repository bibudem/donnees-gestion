-- Indicateur d'utilisation: analyses séparées pour le premier cycle et pour les cycles supérieurs
-- Prérequis: indicateur-utilisation.sql déjà exécuté en entier (poids_services, activites_jour, points_usagers,
--            points_usagers_services, indicateur_discipline_session, etc.). Ce fichier n'en modifie aucun objet.
--
-- Groupes (colonne « groupe » dans toutes les vues et requêtes):
--   * premier cycle      = niveaux « Étudiant - 1er cycle », « Étudiant - Certificat » et « Étudiant - Médecine 3e cycle »
--   * cycles supérieurs  = niveaux « Étudiant - 2e cycle » et « Étudiant - 3e cycle »
--   Ne sont dans aucun groupe: postdoctorat, professeurs, chargés de cours.
--   Pour changer ces choix, modifiez uniquement la vue clientele_cycle (section 1).
--
-- Chaque groupe est analysé isolément: les populations, les pourcentages, les médianes (profils) et les tendances
-- sont calculés à l'intérieur du groupe, jamais mélangés. Les poids utilisés sont ceux de poids_services.
-- L'été (mai) est exclu. Seuil de taille: 50 personnes par discipline, groupe et session (modifiez le 50 au besoin;
-- il sera plus souvent atteint au premier cycle qu'aux cycles supérieurs).
-- Aucune personne n'est exposée dans les résultats. Les vues de travail n'ont pas de ligne par personne.
--
-- Attention: la composition d'un groupe change d'une session à l'autre (diplomation, passage au cycle suivant).
-- Une tendance compare des populations successives, pas les mêmes personnes.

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

-- ======================  ANALYSES  ======================

-- J. Ensemble de chaque groupe, par session (commencez ici: compare le premier cycle et les cycles supérieurs)
--    pct_actifs = étendue; points_par_actif = intensité; pct_* = part de chaque service dans les points
SELECT periode, session, groupe,
       sum(nb_personnes)                                                    AS nb_personnes,
       round(100.0 * sum(nb_actifs) / sum(nb_personnes), 1)                 AS pct_actifs,
       round(sum(points) / NULLIF(sum(nb_actifs), 0), 1)                    AS points_par_actif,
       round(100.0 * sum(pts_ordinateurs)  / NULLIF(sum(points), 0), 1)     AS pct_ordinateurs,
       round(100.0 * sum(pts_reservations) / NULLIF(sum(points), 0), 1)     AS pct_reservations,
       round(100.0 * sum(pts_evenements)   / NULLIF(sum(points), 0), 1)     AS pct_evenements,
       round(100.0 * sum(pts_emprunts)     / NULLIF(sum(points), 0), 1)     AS pct_emprunts
FROM indicateur_discipline_session_cycle
GROUP BY periode, session, groupe
ORDER BY periode, session, groupe;

-- L. Ensemble de chaque groupe, par session et par service (étendue et intensité dans l'unité naturelle du service)
--    Unités de la quantité: heures (ordinateurs), jours avec réservation, inscriptions, jours avec emprunt.
WITH effectif AS (
  SELECT session, groupe, count(*) AS nb_personnes
  FROM clientele_cycle
  GROUP BY session, groupe
)
SELECT u.periode, u.session, u.groupe, u.service, e.nb_personnes,
       sum(u.nb_utilisateurs)                                        AS nb_utilisateurs,
       round(100.0 * sum(u.nb_utilisateurs) / e.nb_personnes, 1)     AS pct_utilisateurs,
       round(sum(u.quantite) / sum(u.nb_utilisateurs), 1)            AS quantite_par_utilisateur
FROM utilisation_discipline_service_session_cycle u
JOIN effectif e ON e.session = u.session AND e.groupe = u.groupe
GROUP BY u.periode, u.session, u.groupe, u.service, e.nb_personnes
ORDER BY u.service, u.periode, u.session, u.groupe;

-- G. Étendue, intensité et profil par groupe, discipline et session
--    Le profil (large/restreint, intense/léger) compare chaque discipline aux médianes de SON groupe et de sa session.
WITH disc AS (
  SELECT * FROM indicateur_discipline_session_cycle WHERE nb_personnes >= 50
),
mediane AS (
  SELECT session, groupe,
         percentile_cont(0.5) WITHIN GROUP (ORDER BY 100.0 * nb_actifs / nb_personnes) AS med_etendue,
         percentile_cont(0.5) WITHIN GROUP (ORDER BY points / NULLIF(nb_actifs, 0))    AS med_intensite
  FROM disc
  GROUP BY session, groupe
)
SELECT d.session, d.groupe, d.discipline, d.nb_personnes,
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
JOIN mediane m ON m.session = d.session AND m.groupe = d.groupe
ORDER BY d.groupe, d.session, points_par_personne DESC;

-- I. Tendance par groupe et discipline, du premier au dernier automne (ou hiver)
--    pct_actifs: étendue (en points de pourcentage); points_par_actif: intensité (en %).
--    pente_*: variation moyenne par année sur toutes les sessions. Seuils: étendue ±5 points, intensité ±20 %.
WITH base AS (
  SELECT *,
         100.0 * nb_actifs / nb_personnes          AS pct_actifs,
         points / NULLIF(nb_actifs, 0)             AS points_par_actif,
         points / nb_personnes                     AS points_par_personne
  FROM indicateur_discipline_session_cycle
  WHERE nb_personnes >= 50
),
bornes AS (
  SELECT groupe, periode, discipline,
         min(session) AS premiere, max(session) AS derniere, count(*) AS nb_sessions,
         regr_slope(pct_actifs, annee)            AS pente_pct_actifs,
         regr_slope(points_par_actif, annee)      AS pente_points_par_actif
  FROM base
  GROUP BY groupe, periode, discipline
  HAVING count(*) >= 3
)
SELECT b.groupe, b.periode, b.discipline,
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
JOIN base d0 ON d0.session = b.premiere AND d0.discipline = b.discipline AND d0.groupe = b.groupe
JOIN base d1 ON d1.session = b.derniere AND d1.discipline = b.discipline AND d1.groupe = b.groupe
ORDER BY b.groupe, b.periode, d1.points_par_personne - d0.points_par_personne;

-- K. Tendance par groupe, discipline et service, du premier au dernier automne (ou hiver)
--    Étiquettes: « hausse » ou « baisse » si la variation relative dépasse 20 % ET change d'au moins 1 point de pourcentage
--    (étendue), ou si la quantité par utilisateur varie de plus de 20 % (intensité). Ne dépend pas des poids.
WITH base AS (
  SELECT *,
         100.0 * nb_utilisateurs / nb_personnes AS pct_utilisateurs,
         quantite / nb_utilisateurs             AS quantite_par_utilisateur
  FROM utilisation_discipline_service_session_cycle
  WHERE nb_personnes >= 50
),
bornes AS (
  SELECT groupe, periode, discipline, service,
         min(session) AS premiere, max(session) AS derniere, count(*) AS nb_sessions,
         regr_slope(pct_utilisateurs, annee)         AS pente_pct_utilisateurs,
         regr_slope(quantite_par_utilisateur, annee) AS pente_quantite
  FROM base
  GROUP BY groupe, periode, discipline, service
  HAVING count(*) >= 3
)
SELECT b.groupe, b.periode, b.service, b.discipline,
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
JOIN base d0 ON d0.session = b.premiere AND d0.discipline = b.discipline AND d0.service = b.service AND d0.groupe = b.groupe
JOIN base d1 ON d1.session = b.derniere AND d1.discipline = b.discipline AND d1.service = b.service AND d1.groupe = b.groupe
ORDER BY b.groupe, b.service, b.periode, d1.pct_utilisateurs - d0.pct_utilisateurs;
