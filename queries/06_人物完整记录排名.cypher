MATCH (s:Person)-[r:REL_RECORD]->(o:Person)
WHERE r.dataset_id=$dataset_id AND r.is_named=true AND r.grade IN $grades
WITH CASE WHEN s.person_id='P0001' THEN o ELSE s END AS alter,count(r) AS record_count
RETURN alter.person_id AS person_id,alter.std_name AS name,record_count,alter.cert_level AS identity_level
ORDER BY record_count DESC,person_id;
