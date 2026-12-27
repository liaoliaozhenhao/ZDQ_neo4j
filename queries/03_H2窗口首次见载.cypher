MATCH (s:Person)-[r:REL_RECORD]->(o:Person)
WHERE r.dataset_id=$dataset_id AND r.main_analysis=true
AND r.year_kind='single_record_year' AND r.record_year >= $window_start AND r.record_year <= $window_end
WITH count(r) AS record_count, collect(DISTINCT CASE WHEN s.person_id='P0001' THEN o.person_id ELSE s.person_id END) AS current
OPTIONAL MATCH (s2:Person)-[prior:REL_RECORD]->(o2:Person)
WHERE prior.dataset_id=$dataset_id AND prior.main_analysis=true
AND prior.year_kind='single_record_year' AND prior.record_year < $window_start
WITH record_count,current,collect(DISTINCT CASE WHEN s2.person_id='P0001' THEN o2.person_id ELSE s2.person_id END) AS previous
RETURN record_count,size(current) AS window_alters,
size([x IN current WHERE NOT x IN previous]) AS first_documented_alters,
[x IN current WHERE NOT x IN previous] AS first_documented_ids;
