"""Bounded retrieval over sealed views and a versioned literal lexical index."""
from dataclasses import replace
from contextlib import contextmanager,nullcontext
import json
from itertools import chain
import re
import sqlite3
import time
from uuid import uuid4

from .contracts import ReadResult, ArtifactRef
from .journal import encoded, plain, digest
from .temporal import qualify_time


def _bytes(value):
    return len(encoded(value).encode('utf-8'))


def _query(action):
    query=plain(replace(action,cursor_id=None))
    query.pop('why')
    if query.get('max_bytes') is None:query.pop('max_bytes',None)
    return query


class TRM:
    def __init__(self,journal,adapters,guard):
        self.journal,self.adapters,self.guard=journal,adapters,guard
        self._index_db=None
        self._row_checksums=None
        self._routing_manifest=None

    def _routing_metadata(self):
        # Only immutable routing scalars, never evidence or an authority check.
        # SourceJournal/refresh may replace views on an existing reader.
        raw=self.journal.views.manifest_bytes
        cached=self._routing_manifest
        if cached is None or cached[0] is not raw:
            manifest=json.loads(raw)
            cached=(raw,manifest.get('backend'),manifest['decoder_version'])
            self._routing_manifest=cached
        return cached[1:]

    def _generation(self):
        with (nullcontext(self._index_db) if self._index_db is not None else self.journal.connection()) as db:
            row=db.execute("SELECT payload FROM journal_entry WHERE kind IN ('INDEX_PUBLISHED','LIBRARY_BOUND') AND json_extract(payload,'$.vector')=? ORDER BY sequence DESC LIMIT 1",(self.journal.views.vector_id,)).fetchone()
        if row is None:
            return None
        publication=json.loads(row[0])
        if publication['vector']!=self.journal.views.vector_id:
            raise ValueError('Index publication belongs to a different view vector')
        return publication['generation']

    @contextmanager
    def _verified_index(self):
        # Compatibility reader for an already-published frozen-view cache.
        # Missing generations require operator maintenance, never a rebuild.
        from .history_library import ReturnedRows,LibraryGenerationUnavailable
        with self.journal.connection(index=True) as db:
            db.set_progress_handler(lambda:int(time.monotonic()>self._deadline()),1000)
            generation=self._generation()
            row=db.execute('SELECT generation FROM search_document LIMIT 1').fetchone()
            if row is not None and row[0]!=generation:
                raise LibraryGenerationUnavailable('Retained library generation unavailable')
            db.execute('PRAGMA query_only=ON')
            self._index_db,self._row_checksums=db,ReturnedRows(db,generation)
            try:yield
            finally:self._index_db=None;self._row_checksums=None

    def _order(self,action):
        decoder=json.loads(self.journal.views.manifest_bytes)['decoder_version']
        if action.mode=='TEXT' and decoder in ('lumen-research-3','lumen-research-4'):
            return 'exact-identity,salience-windows-32,exact-address-v'+decoder.rsplit('-',1)[1]
        if action.mode=='TEXT' and json.loads(self.journal.views.manifest_bytes)['decoder_version'] != 'lumen-research-1':
            return 'exact-identity,bm25,exact-address-v2'
        return 'bm25,exact-address' if action.mode=='TEXT' else ('directed-association-id' if action.mode=='RELATIONS' else 'exact-address')

    def _cursor(self,request,generation,position,span_offset,omitted,reasons):
        return {'id':str(uuid4()),'query':_query(request.action),'vector':self.journal.views.vector_id,
                'generation':generation,'position':position,'span_offset':span_offset,
                'scope':self.journal.config.scope,'selection_sha256':digest(encoded(self.journal.config.selection).encode()),
                'order':getattr(self,'_text_cursor_order',None) or self._order(request.action),'omitted_members':omitted,
                'gap_reasons':sorted(set(reasons)-{'CONTENT_REMAINS_IN_SEALED_VIEW'})[:12]}

    def _cursor_state(self,request):
        self._text_cursor_order=None
        if request.action.cursor_id is None:
            self._text_cursor_order=self._default_cursor_order(request.action)
            return {'position':0,'span_offset':0,'omitted_members':0,'gap_reasons':[]}
        from .cursor_recovery import cursor_binding
        cursor=cursor_binding(self.journal,request.action.cursor_id,request.operation_id)
        expected={'query':_query(request.action),'vector':self.journal.views.vector_id,'generation':self._generation(),
                  'scope':self.journal.config.scope,'selection_sha256':digest(encoded(self.journal.config.selection).encode()),
                  'order':self._order(request.action)}
        if self._supports_hit_discovery(request.action):
            if cursor.get('order') not in {self._order(request.action),self._default_cursor_order(request.action)}:
                raise ValueError('Cursor query/view/generation mismatch')
            expected['order']=cursor['order']
            self._text_cursor_order=cursor['order']
        if any(cursor.get(key)!=value for key,value in expected.items()):
            raise ValueError('Cursor query/view/generation mismatch')
        if type(cursor.get('position')) is not int or cursor['position']<0 or type(cursor.get('span_offset')) is not int or cursor['span_offset']<0:
            raise ValueError('Invalid cursor position')
        return cursor

    def _supports_hit_discovery(self,action):
        return (action.kind=='SEARCH' and action.mode=='TEXT' and
                json.loads(self.journal.views.manifest_bytes)['decoder_version'] in ('lumen-research-3','lumen-research-4'))

    def _default_cursor_order(self,action):
        legacy=self._order(action)
        return legacy+',hit-discovery-v1' if self._supports_hit_discovery(action) else legacy

    def _text_discovery(self,action):
        return self._supports_hit_discovery(action) and (getattr(self,'_text_cursor_order',None) or self._default_cursor_order(action)).endswith(',hit-discovery-v1')

    def validate_cursor(self,request):
        return self._cursor_state(request)['position']

    def _deadline(self):
        active=self.journal.active_attempt
        if active is None:
            raise ValueError('Retrieval requires active charged attempt')
        if time.monotonic()>active['deadline']:
            raise TimeoutError('Backend attempt deadline exceeded')
        return active['deadline']

    def _adapter(self,kind):
        for adapter in self.adapters:
            if adapter.capabilities().get('store_kind')==kind:
                return adapter
        raise ValueError('Store is not selected')

    def _qualified(self,record,action):
        self._deadline()
        try:ref=ArtifactRef(**record['ref'])
        except (TypeError,ValueError):
            raise ValueError('LIBRARY_CONTENT_MISMATCH: returned evidence reference malformed') from None
        if not any((ref.view_id,ref.store_kind,ref.store_id)==(b.view_id,b.store_kind,b.store_id) for b in self.journal.views.bindings):
            raise ValueError('LIBRARY_CONTENT_MISMATCH: returned evidence outside retained bindings')
        self.guard._selected(ref.store_kind,ref.kind,ref.object_id)
        if record['ref']['store_kind']=='CORE' and self._routing_metadata()[0]!='HISTORY_NATIVE_1':
            self._adapter('CORE').verify_evidence(record,self._deadline())
        if action.time_query is None:
            return True,record
        qualification=qualify_time(action.time_query,record,self.journal,connection=self._index_db)
        return qualification['eligible'],dict(record,temporal=qualification)

    def _candidate_records(self,request,position):
        action=request.action
        candidates=[]
        excluded=0
        skipped=0
        maximum=self.journal.policy.max_entries+1
        missing=[]
        generation=self._generation()
        if action.kind=='SEARCH' and action.mode=='TEXT':
            terms=action.target.split()
            expression=' OR '.join('"'+term.replace('"','""')+'"' for term in terms)
            with (nullcontext(self._index_db) if self._index_db is not None else self.journal.connection()) as db:
                db.set_progress_handler(lambda:int(time.monotonic()>self.journal.active_attempt['deadline']),100)
                from .cache_verification import checked_documents
                sql='SELECT d.address,d.generation,d.record,d.text,f.address,f.text FROM search_fts f JOIN search_document d ON d.address=f.address WHERE search_fts MATCH ? AND d.generation=? '
                decoder=self._routing_metadata()[1]
                modern=decoder != 'lumen-research-1'
                alias_count=None
                params=[expression,generation]
                if decoder in ('lumen-research-3','lumen-research-4'):
                    from .orientation import ranked_text_rows
                    rows=ranked_text_rows(db,generation,action.target,self._row_checksums,discovery=self._text_discovery(action))
                elif modern:
                    exact=checked_documents(db.execute("SELECT d.address,d.generation,d.record,d.text FROM search_document d WHERE d.generation=? AND EXISTS (SELECT 1 FROM json_each(d.record,'$.identity_aliases') WHERE value=?) ORDER BY d.address",(generation,action.target)),self._row_checksums)
                    sql+="AND NOT EXISTS (SELECT 1 FROM json_each(d.record,'$.identity_aliases') WHERE value=?) ORDER BY bm25(search_fts),d.address"
                    params.append(action.target)
                    rows=chain(exact,checked_documents(db.execute(sql,params),self._row_checksums,fts=True))
                else:
                    sql+='ORDER BY bm25(search_fts),d.address'
                    rows=checked_documents(db.execute(sql,params),self._row_checksums,fts=True)
                for row in rows:
                    self._deadline()
                    eligible,record=self._qualified(json.loads(row[0]),action)
                    if modern and action.target in record.get('identity_aliases',[]):
                        if alias_count is None:
                            alias_count=self._row_checksums.alias_count(generation,action.target)
                        record=dict(record,identity_match={'alias':action.target,'matches':alias_count,'qualification':'VIEW_SCOPED_ALIAS_MATCH'})
                    if not eligible:
                        excluded+=1
                        continue
                    if skipped<position:
                        skipped+=1
                        continue
                    candidates.append(record)
                    if len(candidates)>=maximum:
                        break
                db.set_progress_handler(None,0)
        elif action.kind=='INSPECT':
            record=self._adapter(action.target.store_kind)._inspect(action.target)
            if record is not None:
                if action.time_query is not None and action.time_query.basis=='OBSERVED_EXPOSURE':
                    record=dict(record,ref=plain(action.target))
                eligible,record=self._qualified(record,action)
                if eligible:
                    candidates=[record] if position==0 else []
                else:
                    excluded=1
        else:
            adapter=self._adapter(action.target.store_kind)
            options={'projected':True} if action.target.store_kind=='CORE' else {}
            records=adapter._records(deadline=self._deadline(),max_bytes=self.journal.policy.index_bytes,**options)
            if action.target.store_kind=='WORKSPACE' and self.journal.config.selection['workspace_notes']!='*':
                available={r['ref']['object_id'] for r in records}
                missing=[identifier for identifier in self.journal.config.selection['workspace_notes'] if identifier not in available]
            for record in records:
                self._deadline()
                if record['ref']['kind']!=action.target.domain:
                    continue
                eligible,record=self._qualified(record,action)
                if not eligible:
                    excluded+=1
                    continue
                if skipped<position:
                    skipped+=1
                    continue
                candidates.append(record)
                if len(candidates)>=maximum:
                    break
        return candidates,excluded,missing

    def _bounded_relation(self,relation):
        relation=plain(relation)
        if _bytes(relation)<=min(2048,self.journal.policy.metadata_bytes//2):
            return relation,False
        label=relation.get('label')
        label_raw=encoded(label).encode()
        qualification=encoded(relation.get('qualification')).encode()
        short={'source':relation['source'],'target':relation['target'],
               'label':label if isinstance(label,str) and len(label.encode())<=128 else None,
               'qualification':{'status':'RETAINED_METADATA_NOT_DELIVERED','sha256':digest(qualification),'byte_count':len(qualification)}}
        if relation.get('origin') is not None:
            short['origin']=relation['origin']
        if short['label'] is None:
            short['label_descriptor']={'sha256':digest(label_raw),'byte_count':len(label_raw)}
        return short,True

    def _chunk(self,raw,offset,maximum=None):
        maximum=(max(1,min(2048,self.journal.policy.content_bytes//8)) if maximum is None
                 else max(1,min(maximum,self.journal.policy.content_bytes//2)))
        end=min(len(raw),offset+maximum)
        while end>offset:
            try:
                raw[offset:end].decode('utf-8')
                return end-offset
            except UnicodeDecodeError:
                end-=1
        return 0

    def _span_ref(self,ref,raw,offset,length):
        return dict(ref,span_id='utf8:'+digest(raw)+':'+str(offset)+':'+str(length))

    def _binding_descriptor(self,descriptor,origin):
        value=plain(descriptor)
        binding=value.get('binding')
        if binding is not None and _bytes(binding)>min(512,self.journal.policy.metadata_bytes//16):
            raw=encoded(binding).encode('utf-8')
            value['binding']={'status':'RETAINED_BINDING_NOT_DELIVERED','sha256':digest(raw),
                'byte_count':len(raw),'origin':origin,'location':'HISTORY evidence coverage text'}
            return value,True
        return value,False

    def _normalize(self,record,offset,requested_span=None,*,compact=False,inspect_bytes=None):
        text=record.get('text',record.get('body',''))
        source=record.get('source')
        if isinstance(source,dict) and source.get('status')=='DECODING_GAP':
            # A binary registration is metadata plus a decoding gap. Its row's
            # base64 envelope is retained, not presented as semantic source text.
            text=''
        if not isinstance(text,str):
            text=encoded(text)
        raw=text.encode('utf-8')
        base=plain(record['ref'])
        length=self._chunk(raw,offset,inspect_bytes)
        if requested_span is not None:
            match=re.fullmatch(r'utf8:([0-9a-f]{64}):([0-9]+):([0-9]+)',requested_span)
            if match is None or match.group(1)!=digest(raw):
                raise ValueError('Offered span content binding mismatch')
            offset,length=int(match.group(2)),int(match.group(3))
            if length<=0 or offset+length>len(raw):
                raise ValueError('Offered span extent invalid')
            try:
                raw[offset:offset+length].decode('utf-8')
            except UnicodeDecodeError as exc:
                raise ValueError('Offered span is not a complete UTF-8 extent') from exc
        if offset>len(raw) or (len(raw)>offset and length==0):
            raise ValueError('Content span cannot fit a complete UTF-8 codepoint')
        end=offset+length
        partial=offset>0 or end<len(raw) or requested_span is not None
        ref=self._span_ref(base,raw,offset,length) if partial else dict(base,span_id=None)
        normalized={'ref':ref,'text':raw[offset:end].decode('utf-8'),
                    'span':{'text_sha256':digest(raw),'byte_offset':offset,'byte_length':length,'total_bytes':len(raw)},
                    'omitted_fields':['raw_record','exact_bytes','duplicated_body','unbounded_source_descriptors'],
                    'content_qualification':'VERSIONED_DERIVED_TEXT; ORIGINAL_BYTES_RETAINED_IN_SEALED_VIEW'}
        for key in ('recorded_at','sequence_no','occurred_at','authority','availability','decoder_version','current_metadata_qualification','temporal','qualification','salience','orientation'):
            if key in record:
                normalized[key]=plain(record[key])
        normalized['relations']=[]
        reasons=[]
        if record.get('identity_match'):
            normalized['identity_match']=plain(record['identity_match'])
            if record['identity_match']['matches']>1:
                reasons.append('AMBIGUOUS_IDENTITY_ALIAS')
        descriptor_keys=('status','source_ref','role','sha256','byte_count','decoder_version','gap','qualification','source_id','binding')
        if compact:
            # Search needs availability and evidence roles, not repeated locators
            # and bindings. Exact record refs retain the source navigation route.
            descriptor_keys=('status','role','sha256','byte_count','decoder_version','gap','qualification','source_id')
            normalized['omitted_fields']+=['source_locators','source_bindings','source_refs']
            if any(s.get('binding') for s in record.get('sources',[])):
                reasons.append('SOURCE_BINDING_METADATA_PARTIAL')
        if isinstance(source,dict):
            normalized['source_descriptor']={key:plain(source[key]) for key in descriptor_keys if key in source}
            if source.get('status')=='DECODING_GAP':
                reasons.append('SOURCE_DECODING_GAP')
        if record.get('sources'):
            normalized['source_descriptors']=[]
            for source in record['sources'][:2]:
                descriptor,partial_binding=self._binding_descriptor({key:plain(source[key]) for key in descriptor_keys if key in source},base)
                normalized['source_descriptors'].append(descriptor)
                if partial_binding:
                    reasons.append('SOURCE_BINDING_METADATA_PARTIAL')
            normalized['source_descriptor_count']=len(record['sources'])
            if len(record['sources'])>2:
                reasons.append('SOURCE_DESCRIPTOR_FRONTIER_PARTIAL')
        if record.get('source_refs'):
            normalized['source_refs']=[]
            for source_ref in (() if compact else record['source_refs'][:2]):
                descriptor,partial_binding=self._binding_descriptor(source_ref,base)
                normalized['source_refs'].append(descriptor)
                if partial_binding:
                    reasons.append('SOURCE_BINDING_METADATA_PARTIAL')
            normalized['source_ref_count']=len(record['source_refs'])
            if compact or len(record['source_refs'])>2:
                reasons.append('SOURCE_REFERENCE_FRONTIER_PARTIAL')
        relations=record.get('relations',[])
        if record.get('decoder_version')=='lumen-research-4':
            from .salience import TEMPORAL_FIELDS
            relations=sorted(relations,key=lambda r:r.get('label') not in TEMPORAL_FIELDS.values())
        if compact:
            # The linked change keeps its qualified edge. Generic associations
            # remain available through RELATIONS on the observed record.
            labels=('CORRECTS','SUPERSEDES','REVISES','RESOLVES')
            if record.get('orientation',{}).get('label')=='AUTHORED_LOCAL_LINK':
                labels+=('AUTHORED_LOCAL_LINK',)
                relations=sorted(relations,key=lambda r:r.get('label')!='AUTHORED_LOCAL_LINK')
            relations=[r for r in relations if r.get('label') in labels]
        for relation in relations[:1 if compact else 2]:
            bounded,omitted=self._bounded_relation(relation)
            normalized['relations'].append(bounded)
            if omitted:
                reasons.append('RELATION_METADATA_OMITTED')
        if len(record.get('relations',[]))>len(normalized['relations']):
            reasons.append('RELATION_FRONTIER_PARTIAL')
        if record.get('navigation_summary'):
            normalized['navigation_summary']=plain(record['navigation_summary'])
        if record.get('navigation_validation')=='NAVIGATION_TARGET_COMPLETENESS_NOT_REVERIFIED':
            normalized['navigation_validation']='NAVIGATION_TARGET_COMPLETENESS_NOT_REVERIFIED'
            reasons.append('NAVIGATION_TARGET_COMPLETENESS_NOT_REVERIFIED')
        if record.get('relation_gaps'):
            normalized['relation_gap_count']=len(record['relation_gaps'])
            if not compact:
                normalized['relation_gaps']=plain(record['relation_gaps'][:2])
            else:
                normalized['omitted_fields'].append('relation_gaps')
            reasons.append('RELATION_OR_SOURCE_GAPS')
        if end<len(raw):
            next_length=self._chunk(raw,end,inspect_bytes or 16384)
            if next_length:
                normalized['offered_refs']=[self._span_ref(base,raw,end,next_length)]
            reasons.append('CONTENT_REMAINS_IN_SEALED_VIEW')
        if record.get('source_navigation'):
            if compact:
                normalized['omitted_fields'].append('source_navigation')
                reasons.append('SOURCE_NAVIGATION_METADATA_OMITTED')
            else:
                normalized['source_navigation']=plain(record['source_navigation'])
                normalized['offered_refs']=normalized.get('offered_refs',[])+plain(record.get('offered_refs',[]))
        return normalized,end,len(raw),reasons

    def _compact_search(self,record,action):
        return (record.get('decoder_version')=='lumen-research-4'
                and record['ref']['kind']=='archive_event'
                and action.kind=='SEARCH' and action.mode in ('TEXT','ORIENTATION'))

    def _result(self,request,status,records,relations,cursor,complete,reasons,omitted=0,excluded=0,missing=(),extra_coverage=None):
        reasons=sorted(set(reasons))[:12]
        coverage={'enumeration_complete':complete,'member_delivery_complete':complete and not reasons and omitted==0,
                  'delivered_members':len(records),'gaps':reasons,'omitted_members':omitted,
                  'requirements_satisfied':False,'reasoner_sufficiency':'NOT_ASSESSED','temporal_excluded_seen':excluded,
                  'missing_inventory_count':len(missing),'missing_inventory_ids':list(missing)[:2]}
        if request.action.mode=='TEXT':
            coverage['lexical']={'original':request.action.target,'normalized_terms':request.action.target.split(),
                                 'tokenizer':'unicode61','mode':'QUOTED_LITERAL_OR'}
            if json.loads(self.journal.views.manifest_bytes)['decoder_version'] != 'lumen-research-1':
                coverage['lexical']['mode']='EXACT_VIEW_SCOPED_IDENTITY_THEN_QUOTED_LITERAL_OR'
        usage={'content_bytes':_bytes(records),'metadata_bytes':0,'entries':len(records)+len(relations)}
        if extra_coverage:
            coverage.update(extra_coverage)
        result=None
        for _ in range(8):
            result=ReadResult(request.operation_id,self.journal.views.bindings,status,tuple(records),tuple(relations),(),coverage,usage,cursor)
            metadata=plain(result)
            metadata['records']=[{key:value for key,value in record.items() if key!='text'} for record in plain(records)]
            cost=_bytes(metadata)
            if cost==usage['metadata_bytes']:
                break
            usage=dict(usage,metadata_bytes=cost)
        return result

    def _fits(self,result):
        policy=self.journal.policy
        return result.usage['content_bytes']<=policy.content_bytes and result.usage['metadata_bytes']<=policy.metadata_bytes and result.usage['entries']<=policy.max_entries

    def _relations(self,request,state,generation):
        position=state['position']
        skip_target=position
        relations=[]
        skipped=excluded=0
        reasons=list(state['gap_reasons'])
        omitted=state['omitted_members']
        more=False
        modern=json.loads(self.journal.views.manifest_bytes)['decoder_version'] != 'lumen-research-1'
        relation_target=plain(request.action.target)
        if modern:
            # An observed text span grants navigation on its exact containing record.
            relation_target['span_id']=None
        with (nullcontext(self._index_db) if self._index_db is not None else self.journal.connection()) as db:
            db.set_progress_handler(lambda:int(time.monotonic()>self.journal.active_attempt['deadline']),100)
            from .index import RELATION_QUERY
            address=encoded(relation_target)
            from .cache_verification import checked_documents,checked_relations
            rows=checked_relations(db.execute(RELATION_QUERY,(generation,address,generation,address)),self._row_checksums)
            for row in rows:
                self._deadline()
                relation={'source':json.loads(row[0]),'target':json.loads(row[1]),'label':row[2],'qualification':json.loads(row[3])}
                if modern:
                    metadata=relation['qualification']
                    if not isinstance(metadata,dict) or metadata.get('schema')!='LUMEN-RELATION-METADATA-2':
                        raise ValueError('INDEX_CORRUPT: missing versioned relation metadata')
                    relation['qualification']=metadata['qualification']
                    relation['origin']=metadata['origin']
                if request.action.time_query is not None:
                    endpoint=next(checked_documents(db.execute('SELECT address,generation,record,text FROM search_document WHERE address=? AND generation=?',(row[0],generation)),self._row_checksums),None)
                    endpoint_record=json.loads(endpoint[0]) if endpoint is not None else None
                    if (modern and endpoint_record is not None and request.action.time_query.basis=='OBSERVED_EXPOSURE'
                            and json.loads(row[0])==relation_target):
                        # Qualify only the actually observed span, never its unread whole.
                        endpoint_record=dict(endpoint_record,ref=plain(request.action.target))
                    if endpoint_record is None or not self._qualified(endpoint_record,request.action)[0]:
                        excluded+=1
                        continue
                if skipped<skip_target:
                    skipped+=1
                    continue
                if len(relations)>=self.journal.policy.max_entries:
                    more=True
                    break
                bounded,partial=self._bounded_relation(relation)
                new_reasons=reasons+(['RELATION_METADATA_OMITTED'] if partial else [])
                cursor=self._cursor(request,generation,position+1,0,omitted,new_reasons)
                candidate=self._result(request,'PARTIAL' if new_reasons else 'OK',[],relations+[bounded],cursor,False,new_reasons,omitted,excluded)
                if not self._fits(candidate):
                    if relations:
                        more=True
                        break
                    reasons.append('METADATA_LIMIT')
                    omitted+=1
                    position+=1
                    continue
                relations.append(bounded)
                reasons=new_reasons
                position+=1
            db.set_progress_handler(None,0)
        cursor=self._cursor(request,generation,position,0,omitted,reasons) if more else None
        status='PARTIAL' if reasons or omitted else ('OK' if relations else 'NO_MATCH')
        result=self._result(request,status,[],relations,cursor,not more,reasons,omitted,excluded)
        if not self._fits(result):
            raise ValueError('METADATA_LIMIT mandatory result metadata cannot fit')
        return result

    def retrieve(self,request):
        self.guard.authorize(request)
        if request.action.mode=='WORKSPACE':
            return self._result(request,'UNAVAILABLE',[],[],None,False,['WORKSPACE_NATIVE_READER_NOT_CONFIGURED'])
        state=self._cursor_state(request)
        generation=self._generation()
        action=request.action
        if action.mode in ('TEXT','RELATIONS','ORIENTATION') and generation is None:
            result=self._result(request,'INDEX_UNAVAILABLE',[],[],None,False,['INDEX_UNAVAILABLE'])
            if not self._fits(result):
                raise ValueError('METADATA_LIMIT')
            return result
        if action.mode in ('TEXT','RELATIONS','ORIENTATION'):
            from .history_library import LibraryGenerationUnavailable
            try:
                with self._verified_index():
                    return self._retrieve_verified(request,state,generation)
            except LibraryGenerationUnavailable:
                return self._result(request,'INDEX_UNAVAILABLE',[],[],None,False,
                    ['RETAINED_LIBRARY_GENERATION_UNAVAILABLE','OPERATOR_MAINTENANCE_REQUIRED'])
        return self._retrieve_verified(request,state,generation)

    def _retrieve_verified(self,request,state,generation):
        action=request.action
        if action.mode=='ORIENTATION':
            from .orientation import collect,passage_offset,paired_opening
            candidates,excluded,summary=collect(self,request,generation)
            records=[]; reasons=['ORIENTATION_SCOPE_BOUNDED']; omitted=0
            opening_pair=paired_opening(candidates)
            for ordinal,record in enumerate(candidates):
                compact=self._compact_search(record,action)
                # An exact ID names the typed record, not an incidental mention
                # in its audit coverage. Its opening includes the subject summary.
                offset=0 if compact and (action.target in record.get('identity_aliases',[]) or record.get('identity_match')) else passage_offset(
                    self,record,action.target,max(1,min(2048,self.journal.policy.content_bytes//8)))
                normalized,_,_,gaps=self._normalize(record,offset,compact=compact)
                if offset:
                    raw=record['text'].encode('utf-8')
                    opening=self._span_ref(plain(record['ref']),raw,0,self._chunk(raw,0))
                    normalized['offered_refs']=[opening]+normalized.get('offered_refs',[])
                    if compact:
                        normalized['offered_refs']=normalized['offered_refs'][:1]
                    gaps+=['CONTENT_BEFORE_SELECTED_SPAN','CONTENT_REMAINS_IN_SEALED_VIEW']
                proposed=self._result(request,'PARTIAL',records+[normalized],[],None,False,reasons+gaps,
                                      omitted,excluded,extra_coverage={'orientation':summary})
                if (not self._fits(proposed) and compact and
                        (record.get('identity_match') or (ordinal<2 and len(records)==ordinal and opening_pair))):
                    # Reclaim optional ranking hints before losing the subject
                    # or its linked change. Keep exact text, refs, qualifications
                    # and temporal edges; only accept this compaction if it fits.
                    tight=[]
                    for prior in records+[normalized]:
                        member=dict(prior)
                        if 'salience' in member:
                            hints=member['salience']
                            member['salience']={key:hints[key] for key in ('anchor_id','recorded_goal_state')
                                                if hints.get(key) is not None}
                            member['omitted_fields']=list(dict.fromkeys(member['omitted_fields']+['salience_ranking_hints']))
                        tight.append(member)
                    compacted=self._result(request,'PARTIAL',tight,[],None,False,
                        reasons+gaps+['ORIENTATION_METADATA_COMPACTED'],omitted,excluded,
                        extra_coverage={'orientation':summary})
                    if self._fits(compacted):
                        records,normalized=tight[:-1],tight[-1]
                        gaps+=['ORIENTATION_METADATA_COMPACTED']
                        proposed=compacted
                if not self._fits(proposed) and record.get('identity_match') and records:
                    # Prioritize requested content over verbose edge metadata.
                    # Exact addresses still offer RELATIONS; no edge is upgraded
                    # to delivered evidence by this compact representation.
                    normalized['relations']=[]
                    normalized['omitted_fields']+=['relations']
                    normalized.pop('salience',None)
                    normalized['omitted_fields']+=['salience']
                    gaps+=['RELATION_FRONTIER_PARTIAL','CONTENT_REMAINS_IN_SEALED_VIEW']
                    proposed=self._result(request,'PARTIAL',records+[normalized],[],None,False,reasons+gaps,
                                          omitted,excluded,extra_coverage={'orientation':summary})
                if not self._fits(proposed):
                    omitted+=1; summary['frontier_remaining']=True
                    continue
                records.append(normalized); reasons+=gaps
            result=self._result(request,'PARTIAL' if records else 'NO_MATCH',records,[],None,False,reasons,
                                omitted,excluded,extra_coverage={'orientation':summary})
            if not self._fits(result):
                raise ValueError('METADATA_LIMIT mandatory orientation metadata cannot fit')
            self.guard.authorize(request)
            return result
        if action.mode=='RELATIONS':
            result=self._relations(request,state,generation)
            self.guard.authorize(request)
            return result
        candidates,excluded,missing=self._candidate_records(request,state['position'])
        records=[]
        position=state['position']
        offset=state['span_offset']
        omitted=state['omitted_members']
        reasons=list(state['gap_reasons'])
        more=False
        for n,record in enumerate(candidates):
            self._deadline()
            if n>=self.journal.policy.max_entries:
                more=True
                break
            requested_span=action.target.span_id if action.kind=='INSPECT' else None
            discovery=self._text_discovery(action)
            selected_offset=offset
            if discovery:
                from .orientation import passage_offset
                selected_offset=passage_offset(self,record,action.target,2048,literal=True)
            normalized,end,total,new_reasons=self._normalize(record,selected_offset,requested_span,
                compact=self._compact_search(record,action),
                inspect_bytes=(action.max_bytes or 16384) if action.kind=='INSPECT' else None)
            if discovery and selected_offset:
                raw=record.get('text','').encode('utf-8')
                length=self._chunk(raw,0,16384)
                prefix=self._span_ref(plain(record['ref']),raw,0,min(length,selected_offset))
                normalized['offered_refs']=[prefix]+normalized.get('offered_refs',[])
                new_reasons+=['CONTENT_BEFORE_SELECTED_SPAN']
            partial=end<total and requested_span is None and not discovery
            next_position=position if partial else position+1
            next_offset=end if partial else 0
            next_more=partial or n+1<len(candidates)
            proposed_reasons=reasons+new_reasons
            cursor=self._cursor(request,generation,next_position,next_offset,omitted,proposed_reasons) if next_more else None
            candidate=self._result(request,'PARTIAL' if proposed_reasons else 'OK',records+[normalized],[],cursor,not next_more,proposed_reasons,omitted,excluded)
            if (not self._fits(candidate) and action.kind=='INSPECT'
                    and record.get('decoder_version')=='lumen-research-4'
                    and record['ref']['kind']=='archive_event'):
                # The address still names the same retained bytes. If verbose
                # source/edge metadata prevents all delivery, offer the bounded
                # passage with explicit metadata omissions and normal continuation.
                normalized,end,total,new_reasons=self._normalize(record,offset,requested_span,compact=True,inspect_bytes=action.max_bytes or 16384)
                proposed_reasons=reasons+new_reasons+['INSPECT_METADATA_COMPACTED']
                cursor=self._cursor(request,generation,next_position,next_offset,omitted,proposed_reasons) if next_more else None
                candidate=self._result(request,'PARTIAL',records+[normalized],[],cursor,not next_more,proposed_reasons,omitted,excluded)
            if not self._fits(candidate):
                if records:
                    more=True
                    break
                reasons.append('CONTENT_LIMIT' if candidate.usage['content_bytes']>self.journal.policy.content_bytes else 'METADATA_LIMIT')
                omitted+=1
                position+=1
                offset=0
                continue
            records.append(normalized)
            reasons=proposed_reasons
            position,offset=next_position,next_offset
            if partial:
                more=True
                break
        cursor=self._cursor(request,generation,position,offset,omitted,reasons) if more else None
        complete=not more
        if missing and complete:
            reasons.append('CONFIGURED_INVENTORY_MEMBER_UNAVAILABLE')
            omitted+=len(missing)
        status='PARTIAL' if reasons or omitted else ('OK' if records else ('UNAVAILABLE' if action.kind=='INSPECT' else 'NO_MATCH'))
        result=self._result(request,status,records,[],cursor,complete,reasons,omitted,excluded,missing)
        if not self._fits(result):
            raise ValueError('METADATA_LIMIT mandatory result metadata cannot fit')
        self.guard.authorize(request)
        return result
