"""The existing executive's bounded HISTORY and Workspace evidence reader."""
import json

from .history_native_trm import HistoryNativeTRM
from .trm import TRM
from .journal import plain


class SharedHistoryTRM(HistoryNativeTRM):
    def _result(self,*args,**kwargs):
        extra=dict(kwargs.get('extra_coverage') or {})
        extra.update(workspace='CAPTURED_REVISION_CATALOG; BOUNDED_ON_DEMAND_READS; NON_AUTHORITATIVE',
                     workspace_search='WORKSPACE_AND_SHARED_ORIENTATION; HISTORY_TEXT_UNCHANGED')
        kwargs['extra_coverage']=extra
        return super()._result(*args,**kwargs)

    def _qualified(self,record,action):
        if record['ref']['store_kind']=='WORKSPACE':return TRM._qualified(self,record,action)
        return super()._qualified(record,action)

    def _normalize(self,record,*args,**kwargs):
        if record['ref']['store_kind']!='WORKSPACE':return super()._normalize(record,*args,**kwargs)
        normalized,end,total,reasons=TRM._normalize(self,record,*args,**kwargs)
        normalized.update(content_qualification='HASH_VERIFIED_ACQUIRED_WORKSPACE_REVISION; NON_AUTHORITATIVE; NOT_ADMITTED_HISTORY',
                          retrieval_backend='WORKSPACE_NATIVE_1')
        return normalized,end,total,reasons

    def _context(self):
        with self.journal.connection() as db:
            row=db.execute("SELECT body FROM task_revision WHERE id=?",(self.journal.binding.task_id,)).fetchone()
        return bytes(row[0]).decode('utf-8')

    def _workspace_members(self,request,*,candidates=None):
        adapter=self._adapter('WORKSPACE')
        if candidates is None:candidates=adapter.search(request.action.target,self._context())
        records=[];excluded=0;reasons=list(adapter.gaps)
        for record in candidates:
            eligible,record=self._qualified(record,request.action)
            if not eligible:excluded+=1;continue
            raw=record['text'].encode('utf-8')
            for passage in record['selected_passages']:
                ref=self._span_ref(record['ref'],raw,passage['byte_offset'],passage['byte_length'])
                normalized,_,_,gaps=self._normalize(record,passage['byte_offset'],ref['span_id'])
                normalized['orientation']={'reason':'WORKSPACE_LOCAL_PASSAGE',
                    'matched_terms':passage['matched_terms'],'requested_detail_terms':passage['context_terms'],
                    'subject_heading_terms':passage['heading_terms'],
                    'qualification':'LEXICAL_SELECTION_HINT; NOT_SEMANTIC_COVERAGE_OR_AUTHORITY'}
                if passage['byte_offset']:
                    normalized['offered_refs']=[self._span_ref(record['ref'],raw,0,self._chunk(raw,0))]+normalized.get('offered_refs',[])
                    gaps+=['CONTENT_BEFORE_SELECTED_SPAN','CONTENT_REMAINS_IN_SEALED_VIEW']
                records.append(normalized);reasons+=gaps
        return records,excluded,reasons,len(candidates)

    @staticmethod
    def _delivery_metadata(record):
        """Omit optional discovery hints, never exact evidence or source identity."""
        member=dict(record);omitted=list(member.get('omitted_fields',[]))
        if 'salience' in member:
            member['salience']={k:v for k,v in member['salience'].items() if k in ('anchor_id','recorded_goal_state')}
            omitted.append('salience_ranking_hints')
        if 'orientation' in member:
            member['orientation']={k:v for k,v in member['orientation'].items() if k in ('reason','anchor','label','qualification')}
            omitted.append('orientation_ranking_hints')
        descriptors=member.get('source_descriptors',[])
        if descriptors and all(d.get('status')=='NOT_RETRIEVED' for d in descriptors):
            member['source_descriptor_count']=member.get('source_descriptor_count',len(descriptors))
            member.pop('source_descriptors');omitted.append('unretrieved_source_descriptors')
        member['omitted_fields']=list(dict.fromkeys(omitted))
        return member

    def _pack(self,request,candidates,reasons,*,excluded=0,extra=None):
        records=[];omitted=0
        seen=set()
        for record in candidates:
            key=json.dumps(record['ref'],sort_keys=True)
            if key in seen:continue
            seen.add(key)
            proposed=self._result(request,'PARTIAL',records+[record],[],None,False,reasons,
                omitted,excluded,extra_coverage=extra)
            if not self._fits(proposed):
                tight=[self._delivery_metadata(r) for r in records+[record]]
                compacted=self._result(request,'PARTIAL',tight,[],None,False,
                    list(reasons)+['SOURCE_DELIVERY_METADATA_COMPACTED'],omitted,excluded,extra_coverage=extra)
                if self._fits(compacted):
                    records=tight;reasons=list(reasons)+['SOURCE_DELIVERY_METADATA_COMPACTED'];continue
                # Broad discovery must not lose an entire configured source to
                # secondary context. Exact requested identities retain priority.
                if (request.action.mode=='ORIENTATION' and record['ref']['store_kind']=='WORKSPACE'
                        and len(records)>1 and all(r['ref']['store_kind']=='CORE' for r in records)
                        and not any(r.get('identity_match') for r in records)):
                    balanced=[self._delivery_metadata(records[0]),self._delivery_metadata(record)]
                    dropped=len(records)-1
                    candidate=self._result(request,'PARTIAL',balanced,[],None,False,
                        list(reasons)+['SOURCE_DELIVERY_BUDGET_LIMIT','SOURCE_DELIVERY_METADATA_COMPACTED'],
                        omitted+dropped,excluded,extra_coverage=extra)
                    if self._fits(candidate):
                        records=balanced;omitted+=dropped
                        reasons=list(reasons)+['SOURCE_DELIVERY_BUDGET_LIMIT','SOURCE_DELIVERY_METADATA_COMPACTED'];continue
                omitted+=1;continue
            records.append(record)
        if omitted:reasons=list(reasons)+['SOURCE_DELIVERY_BUDGET_LIMIT']
        unavailable=any(gap.startswith('WORKSPACE_SOURCE_') or gap=='CAPTURED_WORKSPACE_REVISION_UNAVAILABLE' for gap in reasons)
        # Final coverage can grow after selection (including omission counts
        # and their warning). Recheck the complete envelope, retaining exact
        # evidence and all disclosures rather than returning an oversized read.
        while True:
            status='PARTIAL' if records else 'UNAVAILABLE' if unavailable else 'NO_MATCH'
            result=self._result(request,status,records,[],None,False,reasons,
                omitted,excluded,extra_coverage=extra)
            if self._fits(result) or not records:break
            records.pop();omitted+=1
            reasons=list(reasons)+['SOURCE_DELIVERY_BUDGET_LIMIT']
        if not self._fits(result):raise ValueError('METADATA_LIMIT mandatory source coverage cannot fit')
        self.guard.authorize(request)
        return result

    def retrieve(self,request):
        action=request.action
        workspace_target=getattr(action.target,'store_kind',None)=='WORKSPACE'
        if action.mode!='WORKSPACE' and not workspace_target:return super().retrieve(request)
        self.guard.authorize(request)
        state=self._cursor_state(request);generation=self._generation()
        if action.mode=='WORKSPACE':
            return self._workspace_search(request,state,generation)
        if action.mode=='RELATIONS':return self._workspace_relations(request,state,generation)
        if action.mode=='INVENTORY':return self._workspace_inventory(request,state,generation)
        result=TRM._retrieve_verified(self,request,state,generation)
        gaps=self._adapter('WORKSPACE').gaps
        if gaps:
            return self._result(request,'PARTIAL' if result.records else 'UNAVAILABLE',plain(result.records),[],
                plain(result.cursor_proposal),False,list(result.coverage['gaps'])+gaps,
                result.coverage['omitted_members'],result.coverage['temporal_excluded_seen'])
        return result

    def _workspace_search(self,request,state,generation):
        adapter=self._adapter('WORKSPACE')
        data=adapter.snapshot_data(request.action.target,self._context())
        candidates=[dict(m,passages=[p]) for m in data['members'] for p in m['passages']]
        excluded=0;gaps=list(data['gaps']);count=len(data['members'])
        position=state['position'];omitted=state['omitted_members'];records=[]
        reasons=list(state['gap_reasons'])+gaps
        extra={'workspace_candidates_selected':count,'source_domain':
                    'WORKSPACE_NOTES_JOURNAL_SCRATCHPADS' if adapter.descriptor.get('schema_version')=='2' else 'WORKSPACE_NOTES',
               'workspace_search_snapshot':'RETAINED_QUERY_RESULTS; EXACT_ACQUIRED_REVISIONS'}
        while position<len(candidates) and len(records)<self.journal.policy.max_entries:
            self._deadline()
            selected,filtered,member_gaps,_=self._workspace_members(request,candidates=[adapter.snapshot_record(candidates[position])])
            excluded+=filtered
            if not selected:position+=1;continue
            member=selected[0];next_reasons=reasons+member_gaps
            cursor=self._cursor(request,generation,position+1,0,omitted,next_reasons) if position+1<len(candidates) else None
            proposed=self._result(request,'PARTIAL',records+[member],[],cursor,False,next_reasons,omitted,excluded,extra_coverage=extra)
            if not self._fits(proposed):
                member=self._delivery_metadata(member)
                compact_reasons=next_reasons+['SOURCE_DELIVERY_METADATA_COMPACTED']
                cursor=self._cursor(request,generation,position+1,0,omitted,compact_reasons) if position+1<len(candidates) else None
                proposed=self._result(request,'PARTIAL',records+[member],[],cursor,False,
                    compact_reasons,omitted,excluded,extra_coverage=extra)
                if not self._fits(proposed):
                    if records:break
                    reasons=next_reasons+['WORKSPACE_MEMBER_DELIVERY_LIMIT'];omitted+=1;position+=1;continue
                next_reasons=compact_reasons
            records.append(member);position+=1;reasons=next_reasons
        more=position<len(candidates)
        cursor=self._cursor(request,generation,position,0,omitted,reasons) if more else None
        unavailable=any(g.startswith('WORKSPACE_SOURCE_') or g=='CAPTURED_WORKSPACE_REVISION_UNAVAILABLE' for g in reasons)
        complete=not more and not gaps and not omitted
        status=('PARTIAL' if records and (more or reasons or omitted) else 'OK' if records
                else 'UNAVAILABLE' if unavailable else 'NO_MATCH')
        result=self._result(request,status,records,[],cursor,complete,reasons,omitted,excluded,extra_coverage=extra)
        if not self._fits(result):raise ValueError('METADATA_LIMIT mandatory source coverage cannot fit')
        self.guard.authorize(request)
        return result

    def _workspace_inventory(self,request,state,generation):
        adapter=self._adapter('WORKSPACE')
        metas=sorted((m for m in adapter.catalog.values() if adapter.visible(m)
                      and m.get('kind','NOTE')==request.action.target.domain),
                     key=lambda m:(m['note_id'],m['revision_no']))
        position=state['position'];offset=state['span_offset'];omitted=state['omitted_members']
        reasons=list(state['gap_reasons']);records=[];excluded=0
        while position<len(metas) and len(records)<self.journal.policy.max_entries:
            self._deadline();payload=adapter.acquire(metas[position])
            if payload is None:
                reasons+=adapter.gaps;position+=1;offset=0;omitted+=1;continue
            eligible,record=self._qualified(adapter._record(payload),request.action)
            if not eligible:position+=1;offset=0;excluded+=1;continue
            normalized,end,total,gaps=self._normalize(record,offset)
            next_position=position if end<total else position+1
            next_offset=end if end<total else 0
            cursor=self._cursor(request,generation,next_position,next_offset,omitted,reasons+gaps) if next_position<len(metas) else None
            proposed=self._result(request,'PARTIAL',records+[normalized],[],cursor,False,reasons+gaps,omitted,excluded)
            if not self._fits(proposed):
                if records:break
                reasons.append('WORKSPACE_MEMBER_DELIVERY_LIMIT');omitted+=1;position+=1;offset=0;continue
            records.append(normalized);reasons+=gaps;position,offset=next_position,next_offset
            if offset:break
        more=position<len(metas)
        cursor=self._cursor(request,generation,position,offset,omitted,reasons) if more else None
        status='PARTIAL' if reasons or more or omitted else ('OK' if records else 'NO_MATCH')
        result=self._result(request,status,records,[],cursor,not more,reasons,omitted,excluded)
        if not self._fits(result):raise ValueError('METADATA_LIMIT Workspace inventory coverage cannot fit')
        self.guard.authorize(request)
        return result

    def _retrieve_verified(self,request,state,generation):
        if request.action.mode!='ORIENTATION':return super()._retrieve_verified(request,state,generation)
        history=super()._retrieve_verified(request,state,generation)
        workspace,excluded,gaps,count=self._workspace_members(request)
        native=list(plain(history.records))
        # Exact requested HISTORY anchors and their ordered temporal neighbors
        # retain priority. For lexical openings, deliver the best note's focused
        # spans before general context, then alternate remaining source material.
        exact=any(r.get('identity_match') for r in native)
        if exact:candidates=native+workspace
        else:
            from ..workspace_retrieval import _terms,_matched
            terms=_terms(request.action.target)
            focused=bool(workspace and terms and (
                (_matched(workspace[0].get('qualification',{}).get('title') or '',terms)
                 and len(workspace[0].get('orientation',{}).get('matched_terms',[]))==len(terms))
                or len(workspace[0].get('orientation',{}).get('subject_heading_terms',[]))==len(terms)))
            # Passing mentions in omnibus/test notes cannot take the opening
            # budget from the existing HISTORY subject evidence. A titled or
            # headed report keeps its focused result/detail pair together.
            candidates=(workspace[:2]+native[:2]+workspace[2:]+native[2:] if focused or not native
                        else native[:2]+workspace[:2]+native[2:]+workspace[2:])
        extra={key:plain(value) for key,value in history.coverage.items()
               if key in ('orientation','retrieval_backend','text_search_domain','mutable_core','library_maintenance','library_integrity')}
        extra.update(workspace_candidates_selected=count,source_domain='HISTORY_AND_WORKSPACE',
                     source_coverage='BOUNDED_SELECTION; FOUND_ADDRESSES_DO_NOT_ESTABLISH_READ_CONTENT')
        return self._pack(request,candidates,list(history.coverage['gaps'])+gaps+['SHARED_SOURCE_ORIENTATION_BOUNDED'],
            excluded=excluded+history.coverage['temporal_excluded_seen'],extra=extra)

    def _workspace_relations(self,request,state,generation):
        adapter=self._adapter('WORKSPACE');record=adapter._inspect(request.action.target)
        relations=[];reasons=list(adapter.gaps);position=state['position']
        omitted=state['omitted_members'];excluded=0
        reasons+=state['gap_reasons']
        if record and request.action.time_query is not None and request.action.time_query.basis=='OBSERVED_EXPOSURE':
            record=dict(record,ref=plain(request.action.target))
        candidates=record['relations'] if record and self._qualified(record,request.action)[0] else []
        extra={'unresolved_reference_count':record['qualification']['unresolved_reference_count'] if record else 0}
        for edge in candidates[position:]:
            self._deadline()
            if len(relations)>=self.journal.policy.max_entries:break
            edge,partial=self._bounded_relation(edge)
            next_reasons=reasons+(['RELATION_METADATA_OMITTED'] if partial else [])
            cursor=self._cursor(request,generation,position+1,0,omitted,next_reasons) if position+1<len(candidates) else None
            candidate=self._result(request,'PARTIAL',[],relations+[edge],cursor,False,next_reasons,omitted,excluded,extra_coverage=extra)
            if not self._fits(candidate):
                if relations:break
                reasons.append('RELATION_MEMBER_DELIVERY_LIMIT');omitted+=1;position+=1;continue
            relations.append(edge)
            reasons=next_reasons;position+=1
        more=position<len(candidates)
        cursor=self._cursor(request,generation,position,0,omitted,reasons) if more else None
        result=self._result(request,'PARTIAL' if reasons or more or omitted else ('OK' if relations else 'NO_MATCH'),[],relations,cursor,not more,reasons,
            omitted,excluded,extra_coverage=extra)
        if not self._fits(result):raise ValueError('METADATA_LIMIT Workspace relationships cannot fit')
        self.guard.authorize(request)
        return result
