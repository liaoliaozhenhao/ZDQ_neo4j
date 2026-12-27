MATCH (a:Assertion {dataset_id:$dataset_id, assertion_id:$assertion_id})-[:HAS_EVIDENCE]->(e:Evidence)-[:QUOTED_FROM]->(p:Paragraph)
MATCH (a)-[:SUPPORTED_BY_ITEM]->(i:InformationItem)
OPTIONAL MATCH (a)-[:HAS_VERIFICATION]->(v:Verification)
RETURN a.assertion_id AS assertion_id, a.subtype AS action, e.quote AS excerpt,
p.source_id AS source_id, p.paragraph_id AS paragraph_id, p.text AS original,
i.source_file AS workbook, i.excel_row AS item_row,
collect(DISTINCT {key:v.local_W_id, topic:v.topic, conclusion:v.conclusion_and_revision, scope:v.read_scope, locator:v.locator_raw}) AS verifications;
