UNWIND [1,2,3,4] AS period
OPTIONAL MATCH (s:Person)-[r:REL_RECORD]->(o:Person)
WHERE r.dataset_id=$dataset_id AND r.main_analysis=true AND r.record_period=period
AND (s.std_name=$person_name OR o.std_name=$person_name)
WITH period,count(r) AS focus_records,collect(r.assertion_id) AS assertion_ids
OPTIONAL MATCH ()-[allr:REL_RECORD]->()
WHERE allr.dataset_id=$dataset_id AND allr.main_analysis=true AND allr.record_period=period
WITH period,focus_records,assertion_ids,count(allr) AS period_records
RETURN period,focus_records,period_records,
CASE WHEN period_records=0 THEN null ELSE toFloat(focus_records)/period_records END AS share,
assertion_ids ORDER BY period;
