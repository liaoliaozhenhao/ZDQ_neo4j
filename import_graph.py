"""Neo4j 5 HTTP transactional importer, standard Python library only."""
from pathlib import Path
import argparse,base64,csv,getpass,hashlib,json,os,re,urllib.request,urllib.error,urllib.parse,time

ROOT=Path(__file__).resolve().parent
def readcsv(path):
 with Path(path).open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def manifest(root):return json.loads((root/'manifest.json').read_text(encoding='utf-8'))
def validate(root):
 m=manifest(root);uids=set();ruids=set();node_counts={};rel_counts={}
 for path,h in {**m['files'], **m.get('support_files', {})}.items():
  if hashlib.sha256((root/path).read_bytes()).hexdigest()!=h:raise ValueError('File checksum mismatch: '+path)
 for ent in m['nodes']:
  assert re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*',ent['label'])
  rows=readcsv(root/ent['path']);assert len(rows)==ent['count']
  for r in rows:
   p=json.loads(r['props_json']);assert r['uid']==p['uid'] and p['dataset_id']==m['dataset_id'];assert r['uid'] not in uids
   uids.add(r['uid'])
  node_counts[ent['label']]=len(rows)
 for ent in m['relationships']:
  assert re.fullmatch(r'[A-Z][A-Z0-9_]*',ent['type'])
  rows=readcsv(root/ent['path']);assert len(rows)==ent['count']
  for r in rows:
   p=json.loads(r['props_json']);assert r['uid']==p['uid'] and p['dataset_id']==m['dataset_id'];assert r['uid'] not in ruids
   assert r['start_uid'] in uids and r['end_uid'] in uids
   ruids.add(r['uid'])
  rel_counts[ent['type']]=len(rows)
 return {'valid':True,'nodes':len(uids),'relationships':len(ruids),'node_counts':node_counts,'relationship_counts':rel_counts}

class NeoHTTP:
 def __init__(self,url,database,user='',password=''):
  self.endpoint=url.rstrip('/')+'/db/'+urllib.parse.quote(database,safe='')+'/tx/commit';self.auth=base64.b64encode((user+':'+password).encode()).decode() if user else None
 def query(self,statement,parameters=None):
  payload=json.dumps({'statements':[{'statement':statement,'parameters':parameters or {}}]},ensure_ascii=False).encode('utf-8')
  headers={'Content-Type':'application/json'}
  if self.auth:headers['Authorization']='Basic '+self.auth
  req=urllib.request.Request(self.endpoint,data=payload,headers=headers)
  try:
   with urllib.request.urlopen(req,timeout=180) as response:out=json.load(response)
  except urllib.error.HTTPError as e:raise RuntimeError('Neo4j HTTP '+str(e.code)+': '+e.read().decode('utf-8')[:600]) from None
  if out.get('errors'):raise RuntimeError(json.dumps(out['errors'],ensure_ascii=False))
  result=out['results'][0];return [dict(zip(result['columns'],row['row'])) for row in result['data']]

def import_graph(root,db,batch=500,replace=False):
 pre=validate(root);m=manifest(root);dataset=m['dataset_id'];fingerprint=hashlib.sha256(json.dumps(m['files'],sort_keys=True).encode()).hexdigest()
 db.query('CREATE CONSTRAINT kg_uid IF NOT EXISTS FOR (n:KGNode) REQUIRE n.uid IS UNIQUE')
 db.query('CREATE CONSTRAINT kg_import_id IF NOT EXISTS FOR (n:KGImport) REQUIRE n.dataset_id IS UNIQUE')
 old=db.query('MATCH (n:KGImport {dataset_id:$dataset}) RETURN n.fingerprint AS fingerprint',{'dataset':dataset})
 if old and old[0]['fingerprint']!=fingerprint and not replace:raise ValueError('Existing dataset has another fingerprint. Use a new version or --replace-snapshot.')
 if replace:
  # Only remove this package-owned snapshot. No global database reset.
  while True:
   count=db.query('MATCH (n:KGNode {dataset_id:$dataset}) WITH n LIMIT 500 DETACH DELETE n RETURN count(*) AS c',{'dataset':dataset})[0]['c']
   if not count:break
 for ent in m['nodes']:
  rows=readcsv(root/ent['path']);label=ent['label'];done=0
  for start in range(0,len(rows),batch):
   part=[{'uid':r['uid'],'props':json.loads(r['props_json'])} for r in rows[start:start+batch]]
   q=f'UNWIND $rows AS row MERGE (n:KGNode {{uid:row.uid}}) SET n:{label} SET n = row.props RETURN count(n) AS c'
   count=db.query(q,{'rows':part})[0]['c'];assert count==len(part),(label,start,count);done+=count
  print('NODE',label,done,flush=True)
 for ent in m['relationships']:
  rows=readcsv(root/ent['path']);kind=ent['type'];done=0
  for start in range(0,len(rows),batch):
   part=[{**r,'props':json.loads(r['props_json'])} for r in rows[start:start+batch]]
   q=f'UNWIND $rows AS row MATCH (s:KGNode {{uid:row.start_uid}}), (t:KGNode {{uid:row.end_uid}}) MERGE (s)-[r:{kind} {{uid:row.uid}}]->(t) SET r = row.props RETURN count(r) AS c'
   count=db.query(q,{'rows':part})[0]['c'];assert count==len(part),(kind,start,count);done+=count
  print('REL',kind,done,flush=True)
 db.query('MERGE (n:KGImport {dataset_id:$dataset}) SET n.fingerprint=$fingerprint, n.status="imported"',{'dataset':dataset,'fingerprint':fingerprint})
 actual_n={row['label']:row['c'] for row in db.query('MATCH (n:KGNode {dataset_id:$dataset}) UNWIND labels(n) AS label WITH label,count(*) AS c WHERE label <> "KGNode" RETURN label,c',{'dataset':dataset})}
 actual_r={row['type']:row['c'] for row in db.query('MATCH ()-[r]->() WHERE r.dataset_id=$dataset RETURN type(r) AS type,count(r) AS c',{'dataset':dataset})}
 assert actual_n==pre['node_counts'],('Node counts differ',actual_n,pre['node_counts']);assert actual_r==pre['relationship_counts'],('Relation counts differ',actual_r,pre['relationship_counts'])
 chain=db.query('MATCH (a:Assertion {dataset_id:$dataset})-[:HAS_EVIDENCE]->(:Evidence)-[:QUOTED_FROM]->(:Paragraph) RETURN count(DISTINCT a) AS c',{'dataset':dataset})[0]['c'];assert chain==pre['node_counts']['Assertion']
 periods=db.query('MATCH ()-[r:REL_RECORD]->() WHERE r.dataset_id=$dataset AND r.main_analysis=true RETURN r.record_period AS period,count(r) AS c ORDER BY period',{'dataset':dataset})
 offline=readcsv(root/'analysis/H1_period_profiles.csv')
 assert {int(x['period']):int(x['c']) for x in periods if x['period']>0}=={int(x['period']):int(x['record_count']) for x in offline}
 report={'neo4j_runtime_tested':True,'database':db.endpoint.split('/db/')[-1].split('/')[0],'node_counts_match':True,'relationship_counts_match':True,'nodes':sum(actual_n.values()),'relationships':sum(actual_r.values()),'assertion_to_original_chains':chain,'H1_period_counts':periods,'server':db.query('CALL dbms.components() YIELD name,versions,edition RETURN name,versions,edition'),'timestamp_unix':time.time()}
 (root/'runtime_validation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8');return report

def main():
 p=argparse.ArgumentParser();p.add_argument('--root',type=Path,default=ROOT);p.add_argument('--url',default='http://localhost:7474');p.add_argument('--database',default='neo4j');p.add_argument('--user',default='neo4j');p.add_argument('--no-auth',action='store_true');p.add_argument('--batch',type=int,default=500);p.add_argument('--validate-only',action='store_true');p.add_argument('--replace-snapshot',action='store_true');args=p.parse_args()
 if args.validate_only:print(json.dumps(validate(args.root),ensure_ascii=False,indent=2));return
 password='' if args.no_auth else os.environ.get('NEO4J_PASSWORD') or getpass.getpass('Neo4j password: ')
 db=NeoHTTP(args.url,args.database,'' if args.no_auth else args.user,password);print(json.dumps(import_graph(args.root,db,args.batch,args.replace_snapshot),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
