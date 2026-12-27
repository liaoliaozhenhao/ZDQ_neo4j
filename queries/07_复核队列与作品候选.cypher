MATCH (w:WorkCandidate {dataset_id:$dataset_id})-[:EXTRACTED_FROM_ITEM]->(i:InformationItem)-[:CITES_PARAGRAPH]->(p:Paragraph)
WHERE w.work_id=$work_id
OPTIONAL MATCH (rc:RoleClaim)-[:ROLE_WORK]->(w)
OPTIONAL MATCH (rc)-[:ROLE_PERSON]->(person:Person)
RETURN w.work_id AS work_id,w.title AS title,w.review_status AS status,
p.paragraph_id AS paragraph_id,p.text AS original,
collect({person:person.std_name,role:rc.role,basis:rc.basis,status:rc.review_status}) AS role_candidates;
