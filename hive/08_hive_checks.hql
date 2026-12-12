USE ${hivevar:db};

SELECT '1 ds1: rows | distinct msisdn | share decline_30 | mean rev_future  (expected 137548 | 137548 | 0.132 | 44.8)',
       count(*), count(DISTINCT msisdn),
       round(avg(CAST(target_decline_30 AS DOUBLE)), 3), round(avg(target_rev_future), 1)
FROM ds1_features;

SELECT '2 ds2: rows  (expected 1831993)', count(*) FROM ds2_panel;

SELECT '3 ds2: lag_1 mismatches | target_next_week mismatches  (expected 0 | 0)',
       sum(CASE WHEN lag_1 <=> lag_h THEN 0 ELSE 1 END),
       sum(CASE WHEN target_next_week <=> lead_h THEN 0 ELSE 1 END)
FROM (
  SELECT lag_1, target_next_week,
         LAG(revenue)  OVER (PARTITION BY msisdn ORDER BY week) AS lag_h,
         LEAD(revenue) OVER (PARTITION BY msisdn ORDER BY week) AS lead_h
  FROM ds2_panel
) t;

SELECT '4 ds3: rows | injected | injected but unchanged | not injected but changed  (expected 1704601 | 17184 | 0 | 0)',
       count(*),
       sum(CAST(is_injected AS INT)),
       sum(CASE WHEN CAST(is_injected AS INT) = 1 AND revenue = revenue_original THEN 1 ELSE 0 END),
       sum(CASE WHEN CAST(is_injected AS INT) = 0 AND NOT (revenue <=> revenue_original) THEN 1 ELSE 0 END)
FROM ds3_anomalies;

SELECT '5 ds3: injection_type', injection_type, count(*)
FROM ds3_anomalies WHERE CAST(is_injected AS INT) = 1
GROUP BY injection_type;

SELECT '6 ds4: rows | distinct msisdn | gender_conflict | yob_conflict  (expected 11249351 | 11249351 | 397924 | 72136)',
       count(*), count(DISTINCT msisdn),
       sum(CAST(gender_conflict AS INT)), sum(CAST(yob_conflict AS INT))
FROM ds4_profiles;

SELECT '7 ds4: gender  (expected Male 8690512, Female 970431)', gender, count(*)
FROM ds4_profiles GROUP BY gender;

SELECT '8 ds4 with device: rows | gender_known  (expected ~1581181 | ~1359678)',
       count(*), sum(CAST(gender_known AS INT))
FROM ds4_profiles_dev;

SELECT '9 raw crm: rows | exact duplicates | distinct msisdn  (expected ~13.6M | 4339 | 11249351)',
       r.n, r.n - d.n_distinct, m.n_msisdn
FROM (SELECT count(*) AS n FROM raw_crm) r
CROSS JOIN (SELECT count(*) AS n_distinct FROM (SELECT DISTINCT * FROM raw_crm) x) d
CROSS JOIN (SELECT count(DISTINCT msisdn) AS n_msisdn FROM raw_crm) m;

SELECT '10 raw crm: subscribers with several records  (expected 2261863)', count(*)
FROM (
  SELECT msisdn FROM (SELECT DISTINCT * FROM raw_crm) x
  GROUP BY msisdn HAVING count(*) > 1
) t;
