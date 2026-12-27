from pathlib import Path
from collections import Counter,defaultdict
import json,csv,hashlib,argparse,importlib.util

def read(p):
    with p.open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def load(root):
    m=json.loads((root/'manifest.json').read_text(encoding='utf-8'));ns={};rs={}
    for e in m['nodes']:
        for r in read(root/e['path']):ns[r['uid']]=(e['label'],json.loads(r['props_json']))
    for e in m['relationships']:
        for r in read(root/e['path']):rs[r['uid']]=(e['type'],r['start_uid'],r['end_uid'],json.loads(r['props_json']))
    return m,ns,rs
def main():
    p=argparse.ArgumentParser();p.add_argument('--root',type=Path,required=True);p.add_argument('--baseline',type=Path,required=True);args=p.parse_args();root=args.root
    bm,bn,br=load(args.baseline);m,n,r=load(root);od=bm['dataset_id'];nd=m['dataset_id']
    def cv(x):return json.loads(json.dumps(x,ensure_ascii=False).replace(od,nd))
    for u,(label,props) in bn.items():
        v=u.replace(od,nd);assert v in n and n[v][0]==label
        expected=cv(props);actual=n[v][1]
        assert all(actual.get(k)==value for k,value in expected.items()),('original property changed',v)
        assert all(k.startswith('v3_') or k.startswith('supplement_') for k in actual.keys()-expected.keys()),('unexpected extra property',v)
    for u,props in br.items():assert r[u.replace(od,nd)]==tuple(cv(list(props)))
    new={u:(label,props) for u,(label,props) in n.items() if u.replace(nd,od) not in bn}
    evidence_links=defaultdict(set);quoted={};subject=defaultdict(set);objected=defaultdict(set)
    for _,(kind,s,t,pr) in r.items():
        assert s in n and t in n
        if kind=='HAS_EVIDENCE':evidence_links[s].add(t)
        if kind=='QUOTED_FROM':quoted[s]=t
        if kind=='SUBJECT':subject[s].add(t)
        if kind=='OBJECT':objected[s].add(t)
    ac=0;ec=0
    for u,(label,props) in new.items():
        if label=='Evidence':
            par=n[quoted[u]][1];assert par['source_id']==props['source_id'] and par['paragraph_id']==props['loc']
            assert par['text'][props['quote_start']:props['quote_end']]==props['quote'];ec+=1
            assert any(u in es for es in evidence_links.values())
        if label=='Assertion':
            assert evidence_links[u] and subject[u];assert not props['main_analysis'];ac+=1
            for ev in evidence_links[u]:assert ev in quoted
    assert sum(pr.get('main_analysis',False) for kind,s,t,pr in r.values() if kind=='REL_RECORD')==605
    new_participations=[props for label,props in new.values() if label=='ParticipationAssertion']
    pairs=Counter((p['person_id'],p['event_id']) for p in new_participations);assert all(v==1 for v in pairs.values())
    spec=importlib.util.spec_from_file_location('enriched_importer',root/'import_graph.py');mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod);off=mod.validate(root)
    report={'all_checks_passed':True,'original_nodes_preserved':len(bn),'original_relationships_preserved':len(br),'original_properties_unchanged':True,'new_assertions_with_original_source_chain':ac,'new_exact_original_evidence':ec,'main_analysis_records':605,'new_participation_pairs_unique':True,'offline_import_validation':off,'neo4j_runtime_tested':False,'runtime_limit':'Isolated Neo4j launch returned exit code 3 without diagnostics; no live import claimed.'}
    (root/'independent_validation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8');print(json.dumps({k:v for k,v in report.items() if k!='offline_import_validation'},ensure_ascii=False,indent=2))
if __name__=='__main__':main()
