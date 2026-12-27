MATCH (pa:ParticipationAssertion {dataset_id:$dataset_id})-[:IN_EVENT]->(e:Event)
MATCH (pa)-[:PARTICIPANT]->(p:Person)
MATCH (pa)-[:SUPPORTED_BY_ITEM]->(i:InformationItem)-[:CITES_PARAGRAPH]->(para:Paragraph)
WHERE e.event_id=$event_id
RETURN e.event_id AS event_id,e.name AS event_name,p.std_name AS person,pa.role AS role,
i.uid AS item_uid,i.local_item_no AS local_item_no,para.paragraph_id AS paragraph_id,para.text AS original;
