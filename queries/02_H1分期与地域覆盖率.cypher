MATCH (s:Person)-[r:REL_RECORD]->(o:Person)
WHERE r.dataset_id=$dataset_id AND r.main_analysis=true AND r.record_period IN [1,2,3,4]
WITH r, CASE WHEN s.person_id='P0001' THEN o ELSE s END AS alter
WITH r.record_period AS period, count(r) AS record_count, collect(DISTINCT alter) AS alters
WITH period, record_count, alters, [p IN alters WHERE p.region_level IN ['本地','近域','跨省']] AS known
RETURN period, record_count, size(alters) AS named_alters, size(known) AS known_region_alters,
size(alters)-size(known) AS unknown_region_alters,
size([p IN known WHERE p.region_level IN ['近域','跨省']]) AS outer_alters ORDER BY period;
