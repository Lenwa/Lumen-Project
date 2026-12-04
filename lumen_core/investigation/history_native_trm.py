"""Use the existing bounded TRM delivery/ranking on compact HISTORY data."""
from contextlib import contextmanager,ExitStack
import json
import time
from .trm import TRM


class HistoryNativeTRM(TRM):
    def _order(self,action):
        if action.mode=='TEXT':return 'exact-identity,exact-address,finite-salience-window-native-v1'
        return super()._order(action)
    def _result(self,*args,**kwargs):
        extra=dict(kwargs.get('extra_coverage') or {})
        if getattr(self,'_event_date_filter',None):
            extra['event_date_filter']=dict(zip(('from','through','status'),self._event_date_filter))
            extra['event_date_semantics']='INCLUSIVE_CALENDAR_DAY_OVERLAP; RETAINED_VIEW_HEAD; NO_ADMISSION_FALLBACK'
        extra.update(retrieval_backend='HISTORY_NATIVE_1',text_search_domain='ADMITTED_HISTORY',
                     mutable_core='RETAINED_FROZEN_INSPECT_AND_INVENTORY; NOT_INCLUDED_IN_HISTORY_TEXT_SEARCH',
                     library_maintenance='EXTERNAL_OPERATOR_ONLY',library_integrity='NOT_AUDITED_BY_CONTROLLER')
        kwargs['extra_coverage']=extra
        return super()._result(*args,**kwargs)

    @contextmanager
    def _verified_index(self):
        from .history_library import connection
        with connection(self.journal,self.journal.views,self._deadline(),getattr(self,'_event_date_filter',None)) as (db,rows):
            with ExitStack() as readers:
                self._index_db,self._row_checksums=db,rows
                self._native_read_stack,self._history_reader=readers,None
                try:yield
                finally:
                    self._index_db=None;self._row_checksums=None
                    self._native_read_stack=None;self._history_reader=None

    def retrieve(self,request):
        from ..event_dates import validate_filter
        q=request.action.time_query
        selected=(getattr(q,'event_date_from',None),getattr(q,'event_date_through',None),getattr(q,'event_date_status',None))
        self._event_date_filter=selected if validate_filter(*selected) else None
        self.guard.authorize(request);state=self._cursor_state(request);generation=self._generation()
        if request.action.mode=='WORKSPACE':
            return self._result(request,'UNAVAILABLE',[],[],None,False,['WORKSPACE_NOT_CONFIGURED_FOR_THIS_RUN'])
        if request.action.mode=='INVENTORY' and request.action.target.domain!='archive_event' and not json.loads(self.journal.views.manifest_bytes).get('frozen_core'):
            return self._result(request,'UNAVAILABLE',[],[],None,False,['FROZEN_CORE_ACQUISITION_REQUIRED'])
        if generation is None:return self._result(request,'INDEX_UNAVAILABLE',[],[],None,False,['INDEX_UNAVAILABLE'])
        with self._verified_index():return self._retrieve_verified(request,state,generation)

    def _retrieve_verified(self,request,state,generation):
        from .adapters.history_native import SourceRouteUnavailable
        from .journal import plain
        try:
            return super()._retrieve_verified(request,state,generation)
        except SourceRouteUnavailable as unavailable:
            if request.action.kind!='INSPECT' or unavailable.ref!=request.action.target:
                raise
            route=dict(unavailable.source,requested_ref=plain(unavailable.ref),
                       content_qualification='ORIGINAL_SOURCE_CONTENT_NOT_RETRIEVED')
            reasons=['SOURCE_ROUTE_UNRESOLVED',route.get('qualification','SOURCE_ROUTE_QUALIFICATION_UNAVAILABLE')]
            result=self._result(request,'UNAVAILABLE',[],[],None,False,reasons,
                                extra_coverage={'source_route':route})
            if not self._fits(result):
                raise ValueError('METADATA_LIMIT mandatory source-gap metadata cannot fit')
            self.guard.authorize(request)
            return result

    def _qualified(self,record,action):
        if record['ref']['kind']=='archive_event':
            from .history_native import read_history_event,history_event_reader,authorized_source_config
            from .adapters.history_native import project_event
            readers=getattr(self,'_native_read_stack',None)
            if readers is None:
                original=read_history_event(self.journal.views,authorized_source_config(self.journal,self.journal.views),record['ref']['object_id'],deadline=self._deadline())
            else:
                if self._history_reader is None:
                    self._history_reader=readers.enter_context(history_event_reader(self.journal.views,
                        authorized_source_config(self.journal,self.journal.views),deadline=self._deadline()))
                original=self._history_reader(record['ref']['object_id'])
            projected=project_event(original,self.journal.views) if original is not None else None
            source=projected[0] if projected else None
            if projected and getattr(self,'_event_date_filter',None):
                from ..event_dates import project_date,matches
                metadata=project_date(projected[1]['history_record'].get('fields',{}),original.get('occurred_at'))
                indexed=self._index_db.execute('SELECT source_sha256,metadata FROM history_event_date WHERE event_id=?',(original['event_id'],)).fetchone()
                if not indexed or indexed[0]!=source['ref']['content_sha256'] or json.loads(indexed[1])!=metadata:
                    raise ValueError('EVENT_DATE_CONTENT_MISMATCH')
                record=dict(record,event_date=metadata)
                if not matches(metadata,*self._event_date_filter):return False,record
            if source is None or source['ref']['content_sha256']!=record['ref']['content_sha256']:
                raise ValueError('History evidence differs from compact projection')
            if not record.get('text','').startswith(source['text']):
                raise ValueError('History evidence text differs from original admitted record')
        return super()._qualified(record,action)

    def _candidate_records(self,request,position):
        action=request.action
        if action.mode=='INVENTORY' and action.target.domain=='archive_event':
            maximum=self.journal.policy.max_entries+1
            sql='SELECT record FROM search_document ORDER BY event_id'
            args=()
            if action.time_query is None:
                sql+=' LIMIT ? OFFSET ?';args=(maximum,position)
            records=[];excluded=0;skipped=0
            for row in self._index_db.execute(sql,args):
                eligible,record=self._qualified(json.loads(row[0]),action)
                if not eligible:excluded+=1;continue
                if action.time_query is not None and skipped<position:
                    skipped+=1;continue
                records.append(record)
                if len(records)>=maximum:break
            return records,excluded,[]
        if action.mode=='INVENTORY' and action.target.domain!='archive_event':
            records=self._adapter('CORE').frozen_records(action.target.domain,self._deadline())
            qualified=[];excluded=0
            for record in records:
                eligible,record=self._qualified(record,action)
                if eligible:qualified.append(record)
                else:excluded+=1
            return qualified[position:position+self.journal.policy.max_entries+1],excluded,[]
        return super()._candidate_records(request,position)

    def _normalize(self,*args,**kwargs):
        normalized,end,total,reasons=super()._normalize(*args,**kwargs)
        normalized['content_qualification']=('MUTABLE_CORE_FROM_RETAINED_FROZEN_ACQUISITION' if normalized.get('current_metadata_qualification') else 'VERSIONED_DERIVED_TEXT; ORIGINAL_BYTES_IN_ADMITTED_HISTORY; RETAINED_HEAD_BOUND')
        normalized['retrieval_backend']='HISTORY_NATIVE_1'
        record=args[0] if args else kwargs['record']
        if record.get('authority')=='DECLARED_HASH_BOUND_REGISTERED_SOURCE':
            normalized['content_qualification']='HASH_VERIFIED_REGISTERED_SOURCE; DECLARED_BY_HISTORY; SOURCE_BYTES_OUTSIDE_ADMITTED_EVENT'
        if record.get('frozen_acquisition'):
            normalized['frozen_acquisition']=record['frozen_acquisition']
            normalized['frozen_origin_ref']=record['frozen_origin_ref']
            normalized['content_qualification']='DERIVED_NATIVE_REFERENCE; CONTENT_FROM_EXPLICIT_RETAINED_FROZEN_ACQUISITION'
        if 'event_date' in record:normalized['event_date']=record['event_date']
        return normalized,end,total,reasons
