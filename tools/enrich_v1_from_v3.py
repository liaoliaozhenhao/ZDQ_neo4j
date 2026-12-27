"""Conservative, source-anchored enrichment. All imported interpretations remain explicit."""
from pathlib import Path
from collections import defaultdict, Counter
from zipfile import ZipFile
import argparse, csv, json, hashlib, re, shutil, tempfile

def read(p):
    with Path(p).open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def js(x):return json.dumps(x,ensure_ascii=False,separators=(',',':'))
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def norm(x):return ''.join(c for c in str(x or '') if c.isalnum())
def write(p,rows,fields=None):
    rows=list(rows);p.parent.mkdir(parents=True,exist_ok=True)
    fields=fields or list(dict.fromkeys(k for r in rows for k in r)) or ['status']
    with p.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
def span(text,phrase):
    # Return an actual substring, retaining original punctuation and offsets.
    n=norm(phrase)
    if len(n)<2:return None
    chars=[];ix=[]
    for i,c in enumerate(text):
        if c.isalnum():chars.append(c);ix.append(i)
    k=''.join(chars).find(n)
    if k<0:return None
    s,e=ix[k],ix[k+len(n)-1]+1
    return s,e,text[s:e]
def family(s):
    patterns=[('MOURNING','哭|悼|挽|吊|哀'),('POETIC_EXCHANGE','次韵|和诗|酬|赓|答诗'),('POEM_GIFT','赠诗|寄诗|寄怀|呈诗|示诗|上诗|赠答|柬寄'),('FAREWELL','送别|送行|留别|饯'),('CORRESPONDENCE','书信|寄书|通信|来书|致书'),('JOINT_TRAVEL','同游|同行|邀游'),('TEACHING','从学|授徒|授经|问学|受业|教读'),('FEAST','饮|宴|招|聚|雅集'),('VISIT','访|晤|会|见|过访'),('EMPLOYMENT','延聘|聘'),('KINSHIP','父|母|祖|兄|弟|姊|妹|嫁|娶|妻|夫|子|孙'),('GIFT','赠|馈|惠')]
    return next((k for k,p in patterns if re.search(p,s)),None)
def explicit_action(text,code):
    pats={'MOURNING':'哭|悼|挽|吊|哀','POETIC_EXCHANGE':'韵|和|酬|答|赓','POEM_GIFT':'赠|寄|呈|示|上|柬','FAREWELL':'送|别|饯','CORRESPONDENCE':'书|柬|札|函','JOINT_TRAVEL':'同|共|偕|携','TEACHING':'学|授|经|教|门','FEAST':'饮|宴|招|集|觞','VISIT':'访|过|晤|会|见','EMPLOYMENT':'聘|延','GIFT':'赠|馈|惠','KINSHIP':'父|母|祖|兄|弟|子|孙|妻|嫁|娶'}
    return bool(code in pats and re.search(pats[code],text))

def build(a,b,out,v1zip,v3zip):
    old=json.loads((a/'manifest.json').read_text(encoding='utf-8'));old_ds=old['dataset_id'];ds=old_ds+'_enriched_20261031'
    def remap(s):return s.replace(old_ds,ds)
    def uid(label,key):return ds+'::'+label+'::'+str(key)
    N=defaultdict(dict);R=defaultdict(dict);changes=[];exclusions=[];new_assertions=[]
    out.mkdir(parents=True,exist_ok=True)
    for sub in ['analysis','queries','schema','supplemental']:
        shutil.copytree(a/sub,out/sub,dirs_exist_ok=True)
    for ent in old['nodes']:
        for r in read(a/ent['path']):
            p=json.loads(remap(r['props_json']));N[ent['label']][p['uid']]=p
    for ent in old['relationships']:
        for r in read(a/ent['path']):
            r={k:remap(v) for k,v in r.items()};R[ent['type']][r['uid']]=r
    original_n={k:set(v) for k,v in N.items()};original_r={k:set(v) for k,v in R.items()}
    baseline_props={k:js(v) for ns in N.values() for k,v in ns.items()}
    def addnode(label,key,**p):
        u=uid(label,key)
        if u not in N[label]:N[label][u]={'uid':u,'dataset_id':ds,'enrichment_version':'v1_source_enrichment_20261031',**p}
        return u
    def edge(kind,s,t,key='',**p):
        k=ds+'::R::ENR_'+hashlib.sha256(js([kind,s,t,key]).encode()).hexdigest()[:24]
        props={'uid':k,'dataset_id':ds,'enrichment_version':'v1_source_enrichment_20261031',**p}
        R[kind][k]={'uid':k,'start_uid':s,'end_uid':t,'props_json':js(props)}
    def reject(kind,key,why):exclusions.append({'kind':kind,'v3_id':key,'reason':why})
    def log(kind,key,operation,target,reason):changes.append({'kind':kind,'v3_id':key,'operation':operation,'target_uid':target,'reason':reason})
    sm={'HZ-S002':'S-NZP','YGD-S001':'S-YGDC','SZD-S001':'S-SZDD','SYP-S001':'S-SYZL',**{f'KL{i}-S001':f'S-KLS{i}' for i in range(1,14)},**{f'YZ{i}-S001':f'S-YZ{i}' for i in range(1,4)}}
    info={p['source_id']+'::'+p['local_item_no']:p for p in N['InformationItem'].values()}
    bykey={(p['source_id'],p['local_item_no'],p['paragraph_id']):k for k,p in info.items()}
    reviews=read(b/'14_逐条分析.csv');raw={r['source_item_id']:r for r in read(b/'17_原始信息条目.csv')};itemmap={}
    for r in reviews:
        k=bykey.get((sm.get(r['source_id']),r['original_number'],r['paragraph_id']))
        if k and (raw[r['source_item_id']]['原文依据'] or raw[r['source_item_id']]['原文依据（保留）'])==info[k]['quote_raw']:itemmap[r['source_item_id']]=k
    assert len(itemmap)==25504
    paragraphs={(p['source_id'],p['paragraph_id']):p for p in N['Paragraph'].values()}
    def context(item):
        k=itemmap.get(item)
        if not k:return None
        i=info[k];p=paragraphs[(i['source_id'],i['paragraph_id'])]
        return i,p
    source=addnode('InputFile','enrichment/v3_csv.zip',path='source_snapshot/v3_csv.zip',sha256=sha(v3zip),size_bytes=v3zip.stat().st_size)
    def evidence(item,phrase,tag):
        ctx=context(item)
        if not ctx:return None
        i,p=ctx;hit=span(p['text'],phrase)
        if not hit:return None
        s,e,quote=hit
        key='ENR-EV-'+hashlib.sha256(js([p['uid'],s,e]).encode()).hexdigest()[:18]
        u=addnode('Evidence',key,evidence_id=key,source_id=i['source_id'],loc=p['paragraph_id'],quote=quote,quote_alignment='exact_original_substring',quote_start=s,quote_end=e,source_file=p['source_file'],original_row=p['excel_row'],original_text_layer='v1 Paragraph.text transcription; not a facsimile page',v3_evidence_role=tag)
        edge('QUOTED_FROM',u,p['uid']);edge('CITED_FROM',u,uid('Source',i['source_id']));edge('FROM_FILE',u,source)
        return u,quote,i,p
    def claim(key,atype,subj,predicate,ev,**p):
        eu,q,i,par=ev
        u=addnode('Assertion',key,assertion_id=key,assertion_type=atype,subject_id=N_label_id(subj),predicate=predicate,subtype=p.pop('subtype',predicate),grade='C',status='待核',main_analysis=False,source_id=i['source_id'],item_id=i['source_id']+'::'+i['local_item_no'],**p)
        edge('SUBJECT',u,subj);edge('HAS_EVIDENCE',u,eu);edge('SUPPORTED_BY_ITEM',u,i['uid'])
        new_assertions.append(u);return u
    def N_label_id(u):return u.split('::')[-1]
    persons1={p['person_id']:p for p in N['Person'].values()}; persons3={p['person_id']:p for p in read(b/'03_人物.csv')}
    aliases1=defaultdict(set);aliases3=defaultdict(set)
    for k,p in persons1.items():aliases1[k].add(norm(p['std_name']))
    for p in N['NameVariant'].values():aliases1[p['person_id']].add(norm(p['form']))
    for k,p in persons3.items():aliases3[k].add(norm(p['preferred_label']))
    aliases_rows=read(b/'04_人物异名.csv')
    for p in aliases_rows:aliases3[p['person_id']].add(norm(p['alias_form']))
    inv1=defaultdict(set);inv3=defaultdict(set)
    for k,s in aliases1.items():
        for x in s:
            if len(x)>=2:inv1[x].add(k)
    for k,s in aliases3.items():
        for x in s:
            if len(x)>=2:inv3[x].add(k)
    pm={};person_mapping=[]
    for k,p in persons3.items():
        # Unique canonical spelling preferred; unique established alias only as fallback.
        direct=[q for q,v in persons1.items() if norm(v['std_name'])==norm(p['preferred_label'])]
        cand=set(direct) if direct else set(q for x in aliases3[k] if len(inv3[x])==1 and len(inv1[x])==1 for q in inv1[x])
        if len(cand)==1:pm[k]=next(iter(cand))
        person_mapping.append({'v3_person_id':k,'v1_person_id':pm.get(k,''),'status':'unique_name_anchor_not_independent_identity_proof' if k in pm else 'unresolved_or_ambiguous'})
    actors={r['actor_id']:r['actor_class'] for r in read(b/'mappings/actor_classification.csv')}
    # Missing names are added only when their spelling is directly present in original text.
    def getperson(pid,item):
        if pid in pm:return uid('Person',pm[pid])
        p=persons3.get(pid)
        if not p or actors.get(pid)!='Person' or len(norm(p['preferred_label']))<2:return None
        ev=evidence(item,p['preferred_label'],'person_spelling')
        if not ev:return None
        name=p['preferred_label'];candidates=set(q for x in aliases3[pid] for q in inv1[x])
        if candidates:return None
        key='ENR-P-'+pid;u=addnode('Person',key,person_id=key,std_name=name,person_type='待考',cert_level='C',is_named='具名',region_level='待考',native_place='',external_ids='',v3_person_id=pid,identity_review_status='spelling_in_original_identity_pending',note='原文可见称谓；未自动确认其历史身份、生卒或全部别名')
        pm[pid]=key;persons1[key]=N['Person'][u];aliases1[key]={norm(name)}
        claim('ENR-ID-'+pid,'身份候选',u,'原文人物称谓',ev,object_literal=name,review_status='identity_pending')
        log('Person',pid,'add',u,'v1无对应名称；称谓在原文中可定位；身份保留待考');return u
    # Fill missing aliases as provenance-bearing hypotheses, never rewrite an existing identity.
    existing_alias={(p['person_id'],norm(p['form'])) for p in N['NameVariant'].values()}
    for r in aliases_rows:
        pid=r['person_id'];mapped=pm.get(pid);form=r['alias_form'];k=(mapped,norm(form))
        if not mapped or k in existing_alias or norm(form)==norm(persons1[mapped]['std_name']):continue
        if len(norm(form))<2 or len(inv3[norm(form)])!=1:reject('NameVariant',r['alias_id'],'指称过短或跨人物歧义');continue
        ev=next((e for item in r['source_item_ids'].split(';') if (e:=evidence(item,form,'alias_spelling'))),None)
        if not ev:reject('NameVariant',r['alias_id'],'原文无可定位别名原字串');continue
        key='ENR-NV-'+r['alias_id'];u=addnode('NameVariant',key,variant_id=key,form=form,form_type='v3补充称谓',person_id=mapped,basis=ev[1],annotator='v3来源迁移并核对v1转录原文',confidence='C',note='别名字形见原文；别名归属仍为来源表判断，待人工确认')
        edge('REFERS_TO',u,uid('Person',mapped),confidence='C',review_status='identity_pending')
        au=claim('ENR-ALIAS-'+r['alias_id'],'身份推定',uid('Person',mapped),'别名候选',ev,object_literal=form)
        edge('OBJECT',au,u);existing_alias.add(k);log('NameVariant',r['alias_id'],'add',u,'v1未登记该别名；原文可见，归属保留待核')

    # Item and paragraph indices for deduplication of pre-existing relations, works and events.
    a1=[p for p in N['Assertion'].values() if not p['assertion_id'].startswith('ENR-')]
    rel_at=defaultdict(list);rel_para=defaultdict(list)
    for p in a1:
        rel_at[p['item_id']].append(p);ip=info[p['item_id']];rel_para[(ip['source_id'],ip['paragraph_id'])].append(p)
    works_at=defaultdict(list);events_at=defaultdict(list)
    for r in R['EXTRACTED_FROM_ITEM'].values():works_at[r['end_uid']].append(r['start_uid'])
    for r in R['DESCRIBED_IN'].values():events_at[r['end_uid']].append(r['start_uid'])
    participation_pairs={(p['event_id'],p['person_id']):u for u,p in N['ParticipationAssertion'].items()}
    v3works={r['work_id']:r for r in read(b/'07_作品.csv')};v3events={r['event_id']:r for r in read(b/'08_事件.csv')};v3places={r['place_id']:r for r in read(b/'06_地点.csv')}
    worklinks=defaultdict(list);placelinks=defaultdict(list)
    for r in read(b/'24_事件作品关联.csv'):worklinks[r['source_item_id']].append(r)
    for r in read(b/'19_事件地点关联.csv'):placelinks[r['source_item_id']].append(r)
    workmap={};eventmap={};placeindex=defaultdict(list)
    for u,p in N['Place'].items():placeindex[norm(p['hist_name'])].append(u)
    def ensurework(wid,item):
        if wid in workmap:return workmap[wid]
        w=v3works.get(wid);ctx=context(item)
        if not w or not ctx:return None
        i,p=ctx;title=w['title'];ev=evidence(item,title,'work_title')
        if not ev:reject('WorkCandidate',wid,'篇名不能在对应原文段落中定位；不据索引标题造边');return None
        candidates=[u for u,v in N['WorkCandidate'].items() if v.get('source_id')==i['source_id'] and norm(v['title'])==norm(title)]
        if len(candidates)>1:reject('WorkCandidate',wid,'同源同题多候选，作品边界未核定');return None
        if candidates:u=candidates[0]
        else:
            key='ENR-W-'+wid;u=addnode('WorkCandidate',key,work_id=key,title=title,source_id=i['source_id'],review_status='原文篇名可定位；作品边界、作者及首数待核',v3_work_id=wid)
            edge('MENTIONED_IN_SOURCE',u,uid('Source',i['source_id']));edge('EXTRACTED_FROM_ITEM',u,i['uid']);edge('IN_PARAGRAPH',u,p['uid'])
            au=claim('ENR-WORK-'+wid,'作品题名记录',u,'原文题名',ev,object_literal=title);log('WorkCandidate',wid,'add',u,'v1同源无唯一同题作品，原文题名可定位')
        workmap[wid]=u;return u
    chainrows=[];relationtargets={};relation_evs={}
    relations=read(b/'13_人物关系与行为.csv')
    for r in relations:
        rid=r['relation_id'];item=r['source_item_id'];ctx=context(item)
        if not ctx:reject('Relation',rid,'来源条目不能对齐');continue
        i,p=ctx;code=r['behavior_code'];quote=i['quote_raw'];ev=evidence(item,quote,'relationship_original_quote')
        if not ev:reject('Relation',rid,'整理表引句不能作为连续字串在原文中定位');continue
        if r['relation_grade'] not in ['A','B'] or not explicit_action(p['text'],code):reject('Relation',rid,'关系等级或原文行为线索不足；不自动迁入');continue
        su=getperson(r['source_entity_id'],item);ou=getperson(r['target_entity_id'],item)
        if not su or not ou or su==ou:reject('Relation',rid,'人物端点不能唯一对应或同名歧义');continue
        s,o=N_label_id(su),N_label_id(ou)
        # At least one established name of the non-author endpoints must appear in the paragraph.
        def witnessed(pid):return pid=='P0001' or any(len(x)>=2 and span(p['text'],x) for x in aliases1.get(pid,set()))
        if not witnessed(s) or not witnessed(o):reject('Relation',rid,'人物原称未能在原文中定位');continue
        same=[v for v in rel_at[i['source_id']+'::'+i['local_item_no']] if {v['subject_id'],v['object_id']}=={s,o} and (family(v['subtype'])==code or norm(v['subtype'])==norm(r['predicate']))]
        if len(same)>1:reject('Relation',rid,'同条目同人物同行为存在多项v1论断，不能唯一补充');continue
        if same:au=same[0]['uid'];operation='reuse_incomplete_chain'
        else:
            elsewhere=[v for v in rel_para[(i['source_id'],i['paragraph_id'])] if {v['subject_id'],v['object_id']}=={s,o} and family(v['subtype'])==code]
            if elsewhere:reject('Relation',rid,'同段落同人物同行为已有记录，避免跨条目重复计数');continue
            key='ENR-REL-'+rid
            au=claim(key,'补充关系论断',su,r['predicate'],ev,subtype=r['predicate'],object_id=o,v3_relation_id=rid,v3_relation_grade=r['relation_grade'],grade_origin='v3关系确定性另存，不替换v1等级',scope='EGO' if 'P0001' in [s,o] else 'BACKGROUND',record_period=0,record_year_kind='missing',review_status='原文字串和人物线索核对通过；关系解释与独立互证待复核')
            edge('OBJECT',au,ou);edge('REL_RECORD',su,ou,key=key,assertion_uid=au,assertion_id=key,predicate=r['predicate'],subtype=r['predicate'],grade='C',v3_relation_grade=r['relation_grade'],main_analysis=False,record_period=0,year_kind='missing',count_unit='文献补充论断，待核，不计独立活动')
            operation='add_missing_relation_candidate';log('Relation',rid,'add',au,'v1同条目、同段落未见相同人物行为记录，原文字串及端点可定位')
        relationtargets[rid]=au;relation_evs[rid]=ev
        # Existing facts are not silently overwritten: attach a source-scoped classification review.
        if same:
            va=N['Assertion'][au]
            for field,value in [('v3_relation_grade',r['relation_grade']),('v3_behavior_code',code),('v3_identity_review_status',r['classification_review_status'])]:
                if field not in va:va[field]=value;log('Assertion',rid,'fill_missing_property',au,field)
        # Event: reuse only an exact same-item description, otherwise add a scoped candidate.
        eventu=None;eid=r['event_id']
        if eid and eid in v3events:
            e=v3events[eid];can=[u for u in events_at[i['uid']] if norm(N['Event'][u].get('description',''))==norm(e['event_label']) or norm(N['Event'][u].get('name',''))==norm(e['event_label'])]
            if len(can)==1:eventu=can[0]
            elif eid in eventmap:eventu=eventmap[eid]
            elif events_at[i['uid']]:
                reject('Event',eid,'v1同条目已有事件但描述不完全一致，不新增疑似重复事件')
            else:
                key='ENR-E-'+eid;eventu=addnode('Event',key,event_id=key,name=e['event_label'],event_type=e['event_type'],description=e['event_label'],source_id=i['source_id'],status='reported_event_unmerged',semantic_review='原文相关行为可定位；事件划分与真实次数待核',v3_event_id=eid)
                edge('IN_SOURCE',eventu,uid('Source',i['source_id']));edge('DESCRIBED_IN',eventu,i['uid']);edge('HAS_EVIDENCE',eventu,ev[0]);log('Event',eid,'add',eventu,'v1无唯一同条目同描述事件；补入带原文依据的事件记录单元')
            if eventu:eventmap[eid]=eventu;edge('IN_EVENT',au,eventu,review_status='source_scoped_event_context')
            for pu,role in ([(su,'来源关系主体'),(ou,'来源关系客体')] if eventu else []):
                pair=(N_label_id(eventu),N_label_id(pu))
                if pair in participation_pairs:continue
                key='ENR-PA-'+hashlib.sha256(js(pair).encode()).hexdigest()[:18];pa=addnode('ParticipationAssertion',key,participation_id=key,person_id=N_label_id(pu),event_id=N_label_id(eventu),role=role,evidence_status='original_quote_located',semantic_review='文本行为角色，不保证同场或实会')
                participation_pairs[pair]=pa
                edge('PARTICIPANT',pa,pu);edge('IN_EVENT',pa,eventu);edge('SUPPORTED_BY_ITEM',pa,i['uid']);edge('HAS_EVIDENCE',pa,ev[0])
        wtargets=[]
        for wlink in worklinks[item]:
            wu=ensurework(wlink['work_id'],item)
            if not wu:continue
            wtargets.append(wu);edge('CANDIDATE_WORK',au,wu,key=wlink['event_work_id'],role=wlink['relation_role'],review_status='source_context_not_verified_authorship_or_creation')
            if eventu:
                key='ENR-WE-'+wlink['event_work_id'];cl=addnode('CandidateLink',key,review_status='source_anchored_candidate',v3_event_work_id=wlink['event_work_id'],semantic_role=wlink['relation_role'],exclusion_reason='候选可查询；不得自动计为创作或实际交往')
                edge('CANDIDATE_WORK',cl,wu);edge('CANDIDATE_EVENT',cl,eventu);edge('HAS_EVIDENCE',cl,ev[0]);edge('SUPPORTED_BY_ITEM',cl,i['uid'])
        ltargets=[]
        for pl in placelinks[item]:
            lp=v3places[pl['place_id']];name=lp.get('original_name') or lp.get('place_label') or lp.get('preferred_label') or pl['place_label'];lev=evidence(item,name,'place_mention')
            if not lev:reject('Place',pl['place_id'],'地名不能作为原文字串定位；不迁入实会地点');continue
            cand=placeindex[norm(name)]
            if len(cand)>1:reject('Place',pl['place_id'],'v1同名地多候选，地望未定');continue
            if cand:lu=cand[0]
            else:
                key='ENR-L-'+pl['place_id'];lu=addnode('Place',key,place_id=key,hist_name=name,modern_name='',lon=None,lat=None,note='原文地名提及；历史地望及实际活动角色未核定');placeindex[norm(name)].append(lu)
                claim('ENR-PLACE-'+pl['place_id'],'地名提及',lu,'原文地名',lev,object_literal=name);log('Place',pl['place_id'],'add',lu,'v1无唯一同名记录，原文可定位；地望留空')
            edge('MENTIONS_PLACE',au,lu,key=pl['place_id'],role=pl['place_role'],actual_meeting_place_verified=False);ltargets.append(lu)
            if eventu:edge('MENTIONS_PLACE',eventu,lu,key=pl['place_id'],actual_meeting_place_verified=False)
        chainrows.append({'v3_relation_id':rid,'assertion_uid':au,'operation':operation,'source_id':i['source_id'],'paragraph_id':p['paragraph_id'],'quote':ev[1],'event_uid':eventu or '', 'work_uids':';'.join(sorted(set(wtargets))),'place_uids':';'.join(sorted(set(ltargets))),'time_inferences':0})

    # Import time only if a time-bearing phrase is observable in the original paragraph.
    stems='甲乙丙丁戊己庚辛壬癸';branches='子丑寅卯辰巳午未申酉戌亥';cycles={stems[i%10]+branches[i%12] for i in range(60)}
    hyps={r['time_hypothesis_id']:r for r in read(b/'mappings/time_hypotheses.csv')}
    hyps_by_item=defaultdict(list)
    for h in hyps.values():hyps_by_item[h['source_item_id']].append(h)
    times=defaultdict(list);time_registry={}
    def time_attach(hid,target,item,role,relid=''):
        h=hyps.get(hid)
        if not h or not (h['year_start'] or h['year_end'] or h['alternative_years']):return
        origin=h['origin_source_item_id'] or h['source_item_id'];ctx=context(origin)
        if not ctx:reject('Time',hid,'时间前提来源不能定位');return
        i,p=ctx;sourcephrase=h['date_text_original'];tokens=[]
        tokens.extend(t for t in cycles if t in sourcephrase)
        tokens.extend(re.findall(r'(?:崇祯|康熙|顺治|天启|万历|泰昌|永乐)[元一二三四五六七八九十百\d]+年',sourcephrase))
        tokens.extend(re.findall(r'(?<!\d)(?:1[4-7]\d{2})(?!\d)',sourcephrase))
        token=next((t for t in sorted(set(tokens),key=lambda t:(-len(t),t)) if span(p['text'],t)),None)
        if not token:reject('Time',hid,'候选年仅见整理解释，原文未检出对应纪年字串，暂不补入');return
        ev=evidence(origin,token,'time_anchor');tk=js([target,role,origin,h['year_start'],h['year_end'],h['alternative_years']]);key='ENR-TIME-'+hashlib.sha256(tk.encode()).hexdigest()[:20]
        tu=claim(key,'时间推定',target,'候选时间',ev,object_literal=js({'start':h['year_start'],'end':h['year_end'],'alternatives':h['alternative_years']}),time_target=role,start_year=int(h['year_start']) if h['year_start'] else None,end_year=int(h['year_end']) if h['year_end'] else None,time_precision=h['time_form'],lower_bound_open=h['lower_bound_open'],upper_bound_open=h['upper_bound_open'],v3_time_hypothesis_id=hid,review_status='原文纪年字串可定位，公元换算与适用目标保留为推定')
        infkey='ENR-IF-'+key+'-'+hid;iu=addnode('Inference',infkey,inference_id=infkey,assertion_id=key,rule=h['inference_method'],responsible='v3时间推定规则；本轮复核原文纪年字串',alt_explanation='干支周期、作品作年与本事年可能不同；候选不自动取代原系年',source_time_text=sourcephrase,v3_metadata_json=js(h),review_status='candidate_not_adopted_as_exact_year')
        edge('INFERRED_BY',tu,iu);edge('PREMISE',iu,p['uid']);edge('PREMISE',iu,i['uid']);edge('HAS_TIME_HYPOTHESIS',target,tu,time_target=role)
        label=target.split('::')[1];tp=N[label][target]
        if not tp.get('start_year') and not tp.get('end_year'):
            candidates=set(tp.get('supplement_time_claim_uids',[]));candidates.add(tu);tp['supplement_time_claim_uids']=sorted(candidates)
        times[relid].append(tu);log('Time',hid,'add_candidate',tu,'v1无同来源目标时间论断；原文纪年字串有直接定位；不覆写原值')
    for r in relations:
        target=relationtargets.get(r['relation_id'])
        if not target:continue
        target_assertion=N['Assertion'][target]
        if not target_assertion.get('start_year') and not target_assertion.get('end_year'):
            if r['inferred_time_hypothesis_id']:time_attach(r['inferred_time_hypothesis_id'],target,r['source_item_id'],'relationship_behavior',r['relation_id'])
            for h in hyps_by_item[r['source_item_id']]:
                if h['target'] not in ['fact_event','relative_or_calendar_expression','work_creation','inscription_or_creation_context']:continue
                if not r['year_start'] and not r['year_end']:continue
                if (h['year_start'],h['year_end'])!=(r['year_start'],r['year_end']):continue
                if h['target']=='work_creation' and r['relation_network_kind'] not in ['textual_contact','memorial']:continue
                time_attach(h['time_hypothesis_id'],target,r['source_item_id'],'relationship_behavior',r['relation_id'])
        for wl in worklinks[r['source_item_id']]:
            wid=wl['work_id'];wu=workmap.get(wid);w=v3works.get(wid,{})
            if not wu:continue
            if N['WorkCandidate'][wu].get('start_year') or N['WorkCandidate'][wu].get('end_year'):continue
            for h in filter(None,[w.get('inferred_creation_time_hypothesis_id'),r.get('work_context_time_hypothesis_id')]):time_attach(h,wu,r['source_item_id'],'work_creation',r['relation_id'])
            for h in hyps_by_item[r['source_item_id']]:
                if h['target']=='work_creation' and (h['year_start'],h['year_end'])==(w.get('creation_year_start'),w.get('creation_year_end')):time_attach(h['time_hypothesis_id'],wu,r['source_item_id'],'work_creation',r['relation_id'])
    for r in chainrows:r['time_inferences']=len(set(times[r['v3_relation_id']]))
    # Drop unsuccessful probes: excluded data must not survive as unattached Evidence.
    used_evidence={r['end_uid'] for r in R['HAS_EVIDENCE'].values()}
    unused={u for u in N['Evidence'] if u not in original_n['Evidence'] and u not in used_evidence}
    for u in unused:del N['Evidence'][u]
    for kind,rs in R.items():
        for k in list(rs):
            if rs[k]['start_uid'] in unused or rs[k]['end_uid'] in unused:del rs[k]
    # All added assertion evidence quotes must be exact original substrings with valid offsets.
    qedges={r['start_uid']:r['end_uid'] for r in R['QUOTED_FROM'].values()}
    he=defaultdict(list)
    for r in R['HAS_EVIDENCE'].values():he[r['start_uid']].append(r['end_uid'])
    for au in set(new_assertions):
        assert he[au],('missing evidence',au)
        for eu in he[au]:
            ep=N['Evidence'][eu];par=N['Paragraph'][qedges[eu]]
            assert par['text'][ep['quote_start']:ep['quote_end']]==ep['quote']
    trace=[]
    for au in sorted(set(new_assertions)):
        ap=N['Assertion'][au]
        for eu in he[au]:
            ep=N['Evidence'][eu];par=N['Paragraph'][qedges[eu]];s=ep['quote_start'];e=ep['quote_end']
            trace.append({'assertion_id':ap['assertion_id'],'assertion_type':ap['assertion_type'],'subject_id':ap.get('subject_id',''),'predicate':ap['predicate'],'object_id':ap.get('object_id',''),'object_literal':ap.get('object_literal',''),'source_id':par['source_id'],'paragraph_id':par['paragraph_id'],'exact_original_quote':ep['quote'],'original_context':par['text'][max(0,s-80):min(len(par['text']),e+80)],'original_file':par['source_file'],'original_row':par['excel_row'],'quote_start':s,'quote_end':e,'status':ap['status'],'main_analysis':ap['main_analysis']})
    write(out/'supplemental/补充原文溯源清单.csv',trace)
    alluids={u for ns in N.values() for u in ns}
    for kind,rs in R.items():
        for r in rs.values():assert r['start_uid'] in alluids and r['end_uid'] in alluids,(kind,r)
    for label,ns in N.items():write(out/'nodes'/f'{label}.csv',[{'uid':u,'props_json':js(p)} for u,p in ns.items()],['uid','props_json'])
    for kind,rs in R.items():write(out/'relationships'/f'{kind}.csv',rs.values(),['uid','start_uid','end_uid','props_json'])
    # Preserve baseline analysis, parameterize new graph UID namespace, and clearly label its scope.
    for p in (out/'queries').glob('*'):
        if p.is_file():p.write_text(remap(p.read_text(encoding='utf-8')),encoding='utf-8')
    for p in (out/'analysis').glob('*'):
        if p.suffix in ['.csv','.json']:p.write_text(remap(p.read_text(encoding='utf-8-sig')),encoding='utf-8-sig' if p.suffix=='.csv' else 'utf-8')
    (out/'queries/08_补充链条溯源.cypher').write_text('MATCH (a:Assertion {dataset_id:$dataset_id})-[:HAS_EVIDENCE]->(e:Evidence)-[:QUOTED_FROM]->(p:Paragraph) WHERE a.enrichment_version IS NOT NULL RETURN a.assertion_id,a.assertion_type,p.source_id,p.paragraph_id,e.quote,a.status LIMIT 100;',encoding='utf-8')
    (out/'queries/09_补充时间与推理前提.cypher').write_text('MATCH (n:KGNode {dataset_id:$dataset_id})-[:HAS_TIME_HYPOTHESIS]->(a:Assertion)-[:INFERRED_BY]->(i:Inference)-[:PREMISE]->(p:Paragraph) RETURN n.uid,a.object_literal,a.time_target,i.source_time_text,p.paragraph_id,p.text LIMIT 100;',encoding='utf-8')
    write(out/'review/enrichment_changes.csv',changes);write(out/'review/enrichment_exclusions.csv',exclusions);write(out/'review/person_crosswalk.csv',person_mapping);write(out/'analysis/enrichment_chains.csv',chainrows)
    changed_original=[u for ns in N.values() for u,p in ns.items() if u in baseline_props and js(p)!=baseline_props[u]]
    summary={'dataset_id':ds,'baseline_dataset_id':old_ds,'source_item_matches':len(itemmap),'added_nodes':{k:len(set(v)-original_n.get(k,set())) for k,v in N.items() if len(set(v)-original_n.get(k,set()))},'added_relationships':{k:len(set(v)-original_r.get(k,set())) for k,v in R.items() if len(set(v)-original_r.get(k,set()))},'changed_existing_nodes':len(changed_original),'new_assertions_exact_original_evidence_verified':len(set(new_assertions)),'source_anchored_relation_chains':len(chainrows),'new_relation_candidates':sum(r['operation']=='add_missing_relation_candidate' for r in chainrows),'existing_relation_chain_supplements':sum(r['operation']=='reuse_incomplete_chain' for r in chainrows),'time_claims':len({u for vs in times.values() for u in vs}),'exclusion_reasons':dict(Counter(r['reason'] for r in exclusions)),'baseline_main_analysis_records':605,'new_main_analysis_records':0,'main_analysis_policy':'baseline preserved; supplementary relation and identity/time interpretations remain explicit candidates; no automatic independent corroboration','original_paragraphs_unchanged':True,'all_new_assertions_have_exact_original_quote':True,'all_edge_endpoints_exist':True,'neo4j_runtime_tested':False}
    (out/'enrichment_validation.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
    # Same import format and importer as v1, with the hard-coded assertion count made manifest-driven.
    text=(a/'import_graph.py').read_text(encoding='utf-8').replace("assert chain==1170","assert chain==pre['node_counts']['Assertion']")
    (out/'import_graph.py').write_text(text,encoding='utf-8')
    snapshot=out/'source_snapshot';snapshot.mkdir(exist_ok=True)
    shutil.copyfile(v1zip,snapshot/'baseline_v1.zip');shutil.copyfile(v3zip,snapshot/'v3_csv.zip')
    (out/'README.md').write_text('''# 张笃庆论文证据图谱 v1 原文溯源补充版

本版按v1节点与关系CSV、props_json及HTTP导入格式补充。独立dataset_id允许与旧版并存，原包不覆盖。

只补v1缺失的记录、缺少的属性或来源关联。所有新增论断均保存原文段号、具体转录原句和字串位置，并连接InformationItem、Evidence、Paragraph。原文指v1提供的转录文本，不代表本轮逐页核验古籍影像。

新增关系、人物身份、时间及作品关联中尚不能确证的解释均明确保留候选状态。时间候选不冒充确年；地点提及不冒充实会地点；作品候选不冒充确定创作。v3全部规则分级不自动变成独立互证。原等级、原文与既有主网未覆写。

analysis中原H1—H3及排名仍为605条原v1口径；enrichment_chains.csv提供补充链。补充候选可在同一图中查询，main_analysis=false，不自动进入论文事实主网。新旧两个来源快照保存在source_snapshot。排除原因和修改记录见review。

运行 python import_graph.py --validate-only 检查文件，然后使用原v1方式导入。查询08可从补充论断返回具体原文；查询09可查看时间目标和推理前提。数据库运行是否实测，以runtime_validation.json及enrichment_validation.json为准。

重建方式：python tools/enrich_v1_from_v3.py --rebuild-root 本包目录 --out 新目录。源快照和脚本足以重建，不依赖原电脑绝对路径。不要用旧v1硬编码1170条论断的测试脚本验证本版。
''',encoding='utf-8')
    manifest={'dataset_id':ds,'baseline_dataset_id':old_ds,'source_zip_sha256':sha(v1zip),'v3_zip_sha256':sha(v3zip),'node_counts':{k:len(v) for k,v in N.items()},'relationship_counts':{k:len(v) for k,v in R.items()},'nodes':[{'label':k,'path':f'nodes/{k}.csv','count':len(v)} for k,v in N.items()],'relationships':[{'type':k,'path':f'relationships/{k}.csv','count':len(v)} for k,v in R.items()],'files':{},'neo4j_target':'5.26 HTTP transactional endpoint','runtime_validation_file':'runtime_validation.json'}
    tools=out/'tools';tools.mkdir(exist_ok=True);shutil.copyfile(Path(__file__),tools/'enrich_v1_from_v3.py')
    for root in ['nodes','relationships','analysis','queries','review','tools','schema','supplemental','source_snapshot']:
        for p in (out/root).rglob('*'):
            if p.is_file():manifest['files'][p.relative_to(out).as_posix()]=sha(p)
    manifest['files']['import_graph.py']=sha(out/'import_graph.py');manifest['files']['README.md']=sha(out/'README.md')
    (out/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8');print(json.dumps(summary,ensure_ascii=False,indent=2))

def extract(z,root):
    with ZipFile(z) as f:
        for n in f.infolist():
            p=(root/n.filename).resolve()
            if not p.is_relative_to(root.resolve()):raise ValueError('unsafe archive')
            if not n.is_dir():p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(f.read(n))
    return next(root.iterdir())
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--rebuild-root',type=Path);p.add_argument('--out',type=Path,default=Path('outputs/张笃庆论文证据图谱_v1_原文溯源补充版_20261031'));args=p.parse_args()
    if args.rebuild_root:
        x=args.rebuild_root/'source_snapshot'
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);a=extract(x/'baseline_v1.zip',root/'v1');b=extract(x/'v3_csv.zip',root/'v3');build(a,b,args.out,x/'baseline_v1.zip',x/'v3_csv.zip')
    else:
        root=Path('work/package_comparison_20261031');a=next((root/'v1').iterdir());b=next((root/'v3').iterdir());build(a,b,args.out,Path('outputs/张笃庆论文证据图谱_v1_已实测Neo4j.zip'),Path('outputs/张笃庆集_全量CSV_推算时间补充_v3_20261028.zip'))
