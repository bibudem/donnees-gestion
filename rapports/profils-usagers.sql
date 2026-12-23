-- Profils d'usagers (partie 3 du tableau de bord d'engagement) - une session à la fois
-- Produit 2 fichiers CSV (requêtes 1 et 2, en bas).
--
-- Prérequis: avoir exécuté tableau-de-bord-engagement.sql (vues tdb_*: clientele, quantités par activité).
--
-- Pourquoi une ligne par personne: les percentiles (power users, usagers typiques, occasionnels) dépendent de la pondération
-- choisie dans la page. Pour les recalculer à chaque changement de poids, la page a besoin du détail par personne.
-- Les lignes sont ANONYMES (ni identifiant, ni courriel, ni code-barres), mélangées au hasard, et seuls les groupes
-- (discipline, fonction, niveau) d'au moins taille_min personnes sont inclus. Ce fichier reste tout de même un détail
-- par personne: à réserver au comité, ne pas le diffuser plus largement ni l'exposer dans Power BI.
--
-- Contenu d'une ligne: discipline, fonction, niveau; quantité de chacune des 5 activités (mêmes unités que le tableau de bord);
-- semaines_actives (nombre de semaines civiles où la personne a fait au moins une activité);
-- nb_lieux et lieu_principal (le lieu où elle a eu le plus de jours d'activité parmi emprunts, réservations
-- et ordinateurs; les lieux « Inconnue », « Bibliothèque extérieure » et « Prêt entre bibliothèques » ne comptent pas);
-- proxy_min_jour et proxy_dom_jour (moyenne, par jour d'utilisation du proxy, des minutes actives et des domaines distincts; jamais les domaines eux-mêmes).
-- Les personnes sans aucune activité ne sont pas dans la requête 1 (leur nombre est dans la requête 2).

-- 0. Paramètres: la session (date du 1er jour) et la taille minimale d'un groupe
CREATE OR REPLACE VIEW pu_parametres AS
SELECT DATE '2026-09-01' AS session, 10 AS taille_min;

-- 1. profils_personnes.csv (une ligne anonyme par personne active)
WITH par AS MATERIALIZED (SELECT session AS sess_p, taille_min FROM pu_parametres),
cl AS MATERIALIZED (
  SELECT DISTINCT ON (c.usager) c.usager, c.fonction, c.niveau, COALESCE(c.discipline, 'Inconnue') AS discipline
  FROM clientele c, par
  WHERE c.session = par.sess_p
  ORDER BY c.usager
),
gr AS MATERIALIZED (
  SELECT discipline, fonction, niveau FROM cl, par
  GROUP BY discipline, fonction, niveau, par.taille_min
  HAVING count(*) >= par.taille_min
),
q AS MATERIALIZED (
  SELECT t.usager,
         sum(quantite) FILTER (WHERE activite = 'emprunts') AS emprunts,
         sum(quantite) FILTER (WHERE activite = 'inscriptions') AS inscriptions,
         sum(quantite) FILTER (WHERE activite = 'reservations') AS reservations,
         sum(quantite) FILTER (WHERE activite = 'ordinateurs') AS ordinateurs,
         sum(quantite) FILTER (WHERE activite = 'proxy') AS proxy
  FROM tdb_quantites t, par
  WHERE t.session = par.sess_p
  GROUP BY t.usager
),
jours AS MATERIALIZED (
  SELECT usager, journee FROM emprunts, par WHERE session = par.sess_p AND usager IS NOT NULL
  UNION SELECT i.usager, e.journee FROM inscriptions i JOIN evenements e ON e.id = i.evenement_id, par WHERE e.session = par.sess_p AND i.usager IS NOT NULL
  UNION SELECT usager, journee FROM reservations, par WHERE session = par.sess_p AND usager IS NOT NULL
  UNION SELECT usager, journee FROM sessions_ordinateurs, par WHERE session = par.sess_p AND usager IS NOT NULL AND duree IS NOT NULL
  UNION SELECT usager, journee FROM proxy, par WHERE session = par.sess_p AND usager IS NOT NULL
),
sem AS MATERIALIZED (
  SELECT usager, count(DISTINCT date_trunc('week', journee)) AS semaines FROM jours GROUP BY usager
),
lieu_jours AS MATERIALIZED (
  SELECT usager, COALESCE(lieu, 'Inconnue') AS lieu, journee FROM emprunts, par WHERE session = par.sess_p AND usager IS NOT NULL
  UNION SELECT usager, COALESCE(lieu, 'Inconnue'), journee FROM reservations, par WHERE session = par.sess_p AND usager IS NOT NULL
  UNION SELECT usager, COALESCE(lieu, 'Inconnue'), journee FROM sessions_ordinateurs, par WHERE session = par.sess_p AND usager IS NOT NULL AND duree IS NOT NULL
),
lieu_n AS MATERIALIZED (
  SELECT usager, lieu, count(*) AS nb_jours
  FROM lieu_jours
  WHERE lieu NOT IN ('Inconnue', 'Bibliothèque extérieure', 'Prêt entre bibliothèques')
  GROUP BY usager, lieu
),
lp AS MATERIALIZED (
  SELECT usager, count(*) AS nb_lieux, (array_agg(lieu ORDER BY nb_jours DESC, lieu))[1] AS principal
  FROM lieu_n GROUP BY usager
),
px AS MATERIALIZED (
  SELECT usager, round(avg(nb_minutes), 1) AS min_jour, round(avg(nb_domaines), 1) AS dom_jour
  FROM proxy, par WHERE session = par.sess_p AND usager IS NOT NULL GROUP BY usager
)
SELECT cl.discipline, cl.fonction, cl.niveau,
       COALESCE(q.emprunts, 0) AS q_emprunts,
       COALESCE(q.inscriptions, 0) AS q_inscriptions,
       COALESCE(q.reservations, 0) AS q_reservations,
       round(COALESCE(q.ordinateurs, 0), 2) AS q_ordinateurs,
       COALESCE(q.proxy, 0) AS q_proxy,
       COALESCE(sem.semaines, 0) AS semaines_actives,
       COALESCE(lp.nb_lieux, 0) AS nb_lieux,
       lp.principal AS lieu_principal,
       px.min_jour AS proxy_min_jour,
       px.dom_jour AS proxy_dom_jour
FROM cl
JOIN gr ON gr.discipline = cl.discipline AND gr.fonction = cl.fonction AND gr.niveau = cl.niveau
JOIN q ON q.usager = cl.usager
LEFT JOIN sem ON sem.usager = cl.usager
LEFT JOIN lp ON lp.usager = cl.usager
LEFT JOIN px ON px.usager = cl.usager
ORDER BY cl.discipline, cl.niveau, random();

-- 2. profils_populations.csv (nombre de personnes, actives ou non, par groupe: sert à calculer la part d'actifs)
SELECT COALESCE(c.discipline, 'Inconnue') AS discipline, c.fonction, c.niveau, count(DISTINCT c.usager) AS nb_personnes
FROM clientele c, pu_parametres p
WHERE c.session = p.session
GROUP BY COALESCE(c.discipline, 'Inconnue'), c.fonction, c.niveau, p.taille_min
HAVING count(DISTINCT c.usager) >= p.taille_min
ORDER BY 1, 2, 3;
