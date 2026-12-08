-- Cube analytique de la consommation electrique (Spark SQL)
-- Source : detail a la demi-heure des foyers consentants (silver_releves) + segment de chaque foyer.
-- 5 dimensions : mois, jour de la semaine, heure, tarif (Std / ToU), segment de consommation.
-- GROUP BY CUBE calcule les 32 combinaisons de sous-totaux ; 'Tous' = dimension agregee.
-- Mesures : kWh total, nombre de releves, kWh moyen consomme par un foyer en une heure.
WITH detail AS (
    SELECT r.creneau, r.kwh, r.tarif,
           coalesce(s.segment_nom, 'Non segmente') AS segment
    FROM silver_releves r
    LEFT JOIN gold_segments s ON r.foyer_pseudo = s.foyer_pseudo
),
-- pre-agregation au grain le plus fin du cube : evite de dupliquer 32 fois des dizaines de millions de lignes
preagregat AS (
    SELECT date_format(creneau, 'yyyy-MM')      AS mois,
           (dayofweek(creneau) + 5) % 7 + 1     AS num_jour,      -- 1 = lundi ... 7 = dimanche
           hour(creneau)                        AS heure,
           tarif,
           segment,
           sum(kwh)                             AS kwh,
           count(*)                             AS nb_releves
    FROM detail
    GROUP BY 1, 2, 3, 4, 5
)
SELECT coalesce(mois, 'Tous')                                            AS mois,
       coalesce(element_at(array('1-lundi', '2-mardi', '3-mercredi', '4-jeudi', '5-vendredi',
                                 '6-samedi', '7-dimanche'), num_jour), 'Tous') AS jour_semaine,
       coalesce(lpad(cast(heure AS string), 2, '0'), 'Tous')             AS heure,
       coalesce(tarif, 'Tous')                                           AS tarif,
       coalesce(segment, 'Tous')                                         AS segment,
       grouping_id(mois, num_jour, heure, tarif, segment)                AS niveau,
       sum(kwh)                                                          AS kwh_total,
       sum(nb_releves)                                                   AS nb_releves,
       2 * sum(kwh) / sum(nb_releves)                                    AS kwh_moyen_foyer_heure
FROM preagregat
GROUP BY CUBE (mois, num_jour, heure, tarif, segment)
