"""Standalone Workspace-only MCP adapter. No History retrieval or admission imports."""
import json
import logging
import time
from datetime import datetime, timezone
from .workspace_controller import TOOLS as NAMES
from uuid import uuid4
MAX_FRAME = 1024*1024
TEXT = {'type':'string','minLength':1}
log = logging.getLogger('lumen.workspace_read')


def _read_event(arguments, value, started):
    args = arguments if isinstance(arguments,dict) else {}
    result = value if isinstance(value,dict) else {}
    records = result.get('notes',result.get('entries'))
    records = records if isinstance(records,list) else ([result] if result else [])
    metadata = []
    characters = 0
    for record in records:
        if not isinstance(record,dict):
            continue
        body = record.get('body')
        if isinstance(body,str):
            characters += len(body)
        item = {}
        identifier = record.get('note_id',record.get('entry_id'))
        if isinstance(identifier,str):
            item['record_id'] = identifier
        revision = record.get('revision_no')
        if type(revision) is int:
            item['revision'] = revision
        if item:
            metadata.append(item)
    event = dict(event='workspace_read',timestamp=datetime.now(timezone.utc).isoformat(),
                 operation=args.get('operation') if args.get('operation') in ('get','search') else 'unknown',
                 collection=args.get('collection') if args.get('collection') in ('journal','note','scratchpad') else 'unknown',
                 records=metadata,body_characters=characters,
                 elapsed_ms=round((time.perf_counter()-started)*1000,3),caller='unknown')
    if type(result.get('truncated')) is bool:
        event['truncated'] = result['truncated']
    log.info(json.dumps(event,ensure_ascii=True,allow_nan=False,separators=(',',':')))


def _schema(properties, required):
    return dict(type='object',properties=properties,required=required,additionalProperties=False)


def _reference_schema():
    text = {'type':['string','null'], 'minLength':1, 'maxLength':4000,
            'description':'Nonblank when supplied; backend bound is 4000 UTF-8 bytes, not characters.'}
    number = {'type':['integer','null'], 'minimum':1}
    item = _schema({
        'role':{'enum':['SOURCE','SUBJECT']},
        'target_kind':{'enum':['HISTORY_EVENT','BATCH','COMPONENT','OPEN_LOOP','NOTE','EXTERNAL_SOURCE']},
        'target_id':dict(text, type='string'),
        'target_store_id':dict(text, description=text['description']+' NOTE defaults to this store when null or omitted.'),
        'target_revision':dict(number), 'target_sequence':dict(number),
        'target_sha256':dict(text, description=text['description']+' Foreign digest is a caller claim; local NOTE digests are verified.'),
        'qualification':dict(text),
    }, ['role','target_kind','target_id'])
    item['allOf'] = [{'if':{'properties':{'target_kind':{'const':'NOTE'}},'required':['target_kind']},
                      'then':{'required':['target_revision'],
                              'properties':{'target_revision':{'type':'integer','minimum':1}}}}]
    return {'type':'array','maxItems':100,'items':item,
            'description':'Ordered structural references, not semantic support or permission. Omission on update preserves them; [] clears them.'}


def _read_schema(properties):
    """Advertise the same operation/view combinations accepted by the dispatcher."""
    choices = []
    for journal in (True, False):
        collection = {'const':'journal'} if journal else {'enum':['note','scratchpad']}
        identity = 'entry_id' if journal else 'identifier'
        base = {'collection':collection, 'operation':{'const':'get'}, identity:properties[identity]}
        if not journal:
            base.update({key:properties[key] for key in ('revision','include_deleted')})
        required = ['collection','operation',identity]
        choices.append(_schema(dict(base, view={'const':'metadata'}), required+['view']))
        content = dict(base, view={'const':'content'}, **{key:properties[key] for key in ('body_offset','body_limit')})
        if not journal:
            content.update({key:properties[key] for key in ('if_revision','if_sha256')})
        branch = _schema(content, required)
        if not journal:
            branch['allOf'] = [{'if':{'required':['body_offset'],'properties':{'body_offset':{'minimum':1}}},
                                'then':{'required':['revision']}}]
        choices.append(branch)
        if not journal:
            refs = dict(base, view={'const':'references'}, **{key:properties[key] for key in
                       ('reference_offset','reference_limit','reference_bytes')})
            branch = _schema(refs, required+['view'])
            branch['allOf'] = [{'if':{'required':['reference_offset'],
                                    'properties':{'reference_offset':{'minimum':1}}},
                                'then':{'required':['revision']}}]
            choices.append(branch)
        search = {'collection':collection, 'operation':{'const':'search'}, 'view':{'const':'metadata'}}
        search.update({key:properties[key] for key in ('query','limit','offset')})
        if not journal:
            search['include_trash'] = properties['include_trash']
        choices.append(_schema(search, ['collection','operation']))
    return dict(_schema(properties, ['collection','operation']), oneOf=choices)


def _tools():
    tools = []
    for name in NAMES:
        diary = name == 'workspace_journal'
        choices = []
        for operation in (('append','get','search') if diary else ('create','get','search','update','trash','restore')):
            props = {'operation':{'const':operation}}
            required = ['operation']
            if operation not in {'get','search'}:
                props.update(operation_id=TEXT,author=TEXT)
                required += ['operation_id','author']
            if operation in {'append','create','update'}:
                props.update(body=TEXT,title=TEXT)
                if operation != 'update':
                    required.append('body')
                if diary:
                    props['corrects_entry_id'] = TEXT
                else:
                    props.update(references=_reference_schema(),assessment=TEXT)
                    if name == 'workspace_scratchpad':
                        props['expires_at'] = TEXT
                    elif operation == 'create':
                        props['note_type'] = {'enum':['hypothesis','interpretation','question','observation_candidate',
                                                     'design_note','reflection','todo','investigation']}
                    if operation == 'update':
                        props['status'] = {'enum':['OPEN','RESOLVED','ARCHIVED']}
            if operation in {'get','update','trash','restore'}:
                key = 'entry_id' if diary else 'identifier'
                props[key] = TEXT
                required.append(key)
                if operation != 'get':
                    props['expected_revision'] = {'type':'integer','minimum':1}
                    required.append('expected_revision')
                elif not diary:
                    props.update(revision={'type':'integer','minimum':1},include_deleted={'type':'boolean'})
            if operation == 'search':
                props.update(query={'type':'string','maxLength':500},limit={'type':'integer','minimum':1,'maximum':100},
                             offset={'type':'integer','minimum':0})
                if not diary:
                    props['include_trash'] = {'type':'boolean'}
            choices.append(_schema(props,required))
        properties = {}
        for choice in choices:
            for key,value in choice['properties'].items():
                if key != 'operation':
                    properties[key] = value
        properties['operation'] = {'enum':[c['properties']['operation']['const'] for c in choices]}
        tools.append(dict(name=name,description=(
            'Non-authoritative Workspace only. Append-only diary with linked corrections.' if diary else
            'Non-authoritative mutable scratchpad with revision history.' if name.endswith('scratchpad') else
            'Non-authoritative persistent revisioned notes.')+
            ' Workspace writes do not require TAM admission. Reuse operation IDs on uncertainty.',
            inputSchema={'type':'object','properties':properties,'required':['operation'],
                         'additionalProperties':False,'oneOf':choices},
            annotations={'readOnlyHint':False,'destructiveHint':False,'openWorldHint':False}))
    return tools


TOOLS = _tools() + [dict(
    name='workspace_read',
    description='Use this to read or search Workspace journal entries, notes or scratchpads. '
                'Prefer view=metadata first to check IDs, revisions, hashes and body lengths without content. '
                'For get use if_revision and/or if_sha256 for content you already hold; matching conditions return '
                'NOT_MODIFIED without a body. Use view=content for bounded reads (default 8000, max 32000 '
                'body characters); pass returned continuation arguments unchanged for exact-revision paging. '
                'Metadata/content include reference_count when known. For note/scratchpad get, view=references '
                'delivers whole exact reference items separately (default 5 items, 4096 UTF-8 compact JSON array bytes; '
                'caps 20 items/32768 bytes). This cap excludes the enclosing response and is not a token cap. '
                'References are structural links, not semantic support. A blocked page reports the required bytes; '
                'retry the same offset/revision with a larger budget if within the 32768 maximum. '
                'reference_item_exceeds_maximum marks an indivisible item unavailable under this cap; '
                'a deliberate legacy full get remains possible but unbounded. Body conditions do not apply to references. '
                'Omitting all read options preserves legacy full reads. Only get and search; non-authoritative, no History.',
    inputSchema=_read_schema({
        'collection':{'type':'string','enum':['journal','note','scratchpad']},
        'operation':{'type':'string','enum':['get','search']},
        'entry_id':dict(TEXT,description='Required for journal get.'),
        'identifier':dict(TEXT,description='Required for note or scratchpad get.'),
        'revision':{'type':'integer','minimum':1,'description':'Optional exact note/scratchpad revision.'},
        'include_deleted':{'type':'boolean','description':'Optional for note/scratchpad get.'},
        'query':{'type':'string','maxLength':500,'description':'Search keywords; omit for recent entries.'},
        'limit':{'type':'integer','minimum':1,'maximum':100},
        'offset':{'type':'integer','minimum':0},
        'include_trash':{'type':'boolean','description':'Optional for note/scratchpad search.'},
        'view':{'enum':['metadata','content','references'],'description':'Metadata for get/search; bounded content or separate references for get.'},
        'if_revision':{'type':'integer','minimum':1,'description':'Get: revision already held for this note in this store. Matching conditions omit the body.'},
        'if_sha256':{'type':'string','pattern':'^[0-9a-f]{64}$','description':'Get: content hash already held. If both conditions are supplied, both must match.'},
        'body_offset':{'type':'integer','minimum':0,'description':'Get: Unicode character offset; nonzero note offsets require an exact revision.'},
        'body_limit':{'type':'integer','minimum':1,'maximum':32000,'description':'Get: body character limit, defaults to 8000 when read options are supplied.'},
        'reference_offset':{'type':'integer','minimum':0,'description':'References only: item offset; nonzero requires exact revision.'},
        'reference_limit':{'type':'integer','minimum':1,'maximum':20,'default':5,'description':'References only: maximum whole items.'},
        'reference_bytes':{'type':'integer','minimum':512,'maximum':32768,'default':4096,
                           'description':'References only: UTF-8 compact JSON array bytes, including brackets/commas; excludes response envelope.'},
    }),
    annotations={'readOnlyHint':True,'destructiveHint':False,'openWorldHint':False}), dict(
    name='workspace_read_log',
    description='Read the latest 20–50 existing Workspace read-log metadata entries, newest first. '
                'Returns record IDs, revisions, body character counts and timing, not file bytes or content. '
                'No writes, History access or caller-selected paths.',
    inputSchema=_schema({'limit':{'type':'integer','minimum':20,'maximum':50,'default':20}},[]),
    annotations={'readOnlyHint':True,'destructiveHint':False,'openWorldHint':False})]


class WorkspaceDispatcher:
    def __init__(self, controller, *, owner, read_log_path=None):
        if not isinstance(owner,str) or not owner.strip() or len(owner)>500:
            raise ValueError('One fixed Workspace owner required')
        self.controller, self.owner = controller, owner.strip().casefold()
        self.read_log_path = read_log_path

    def call(self, name, arguments, metadata=None):
        if name == 'workspace_read_log':
            if not isinstance(arguments,dict) or set(arguments)-{'limit'}:
                raise ValueError('Log query accepts only an optional limit')
            if self.read_log_path is None:
                raise ValueError('Workspace read log unavailable')
            from .workspace_read_log import read_log
            return read_log(self.read_log_path,limit=arguments.get('limit',20))
        if name != 'workspace_read':
            return self._call(name,arguments,metadata)
        value = None
        started = time.perf_counter()
        try:
            from .workspace_read_projection import OPTIONS, validate, project
            compact = validate(arguments) if isinstance(arguments,dict) else False
            forwarded = {key:item for key,item in arguments.items() if key not in OPTIONS} if compact else arguments
            raw = self._call(name,forwarded,metadata)
            value = project(raw,arguments) if compact else raw
            return value
        finally:
            try:
                _read_event(arguments,value,started)
            except Exception:
                # Operational logging must never alter responses or read errors.
                pass

    def _call(self, name, arguments, metadata=None):
        if name == 'workspace_read':
            if (not isinstance(arguments,dict)
                    or arguments.get('collection') not in ('journal','note','scratchpad')
                    or arguments.get('operation') not in ('get','search')):
                raise ValueError('Workspace read requires a known collection and get or search')
            name = 'workspace_' + arguments['collection']
            arguments = {key:value for key,value in arguments.items() if key != 'collection'}
        if name not in NAMES:
            raise ValueError('Unknown Workspace content tool')
        if metadata is None:
            metadata = {}
        if not isinstance(metadata,dict):
            raise ValueError('Object metadata required')
        chat = metadata.get('openai/session','workspace-connector')
        if not isinstance(chat,str) or not chat or len(chat)>500:
            raise ValueError('Invalid conversation correlation')
        # Session metadata is attribution only, never a claim of human consent.
        event = arguments.get('operation_id') if isinstance(arguments,dict) else None
        context = dict(principal=self.owner,chat_id=chat,event_id=event or str(uuid4()),origin='CONNECTOR')
        return self.controller.call(name,arguments,context)


def _pairs(items):
    result = {}
    for key,value in items:
        if key in result:
            raise ValueError('Duplicate JSON field')
        result[key] = value
    return result


def serve_stdio(dispatcher, incoming, outgoing):
    for frame in iter(lambda:incoming.readline(MAX_FRAME+1),b''):
        ident = None
        modern = False
        try:
            if len(frame)>MAX_FRAME:
                while not frame.endswith(b'\n'):
                    frame = incoming.readline(MAX_FRAME+1)
                    if not frame:
                        break
                raise ValueError('Frame exceeds bound')
            request = json.loads(frame.decode('utf-8'),object_pairs_hook=_pairs,
                                 parse_constant=lambda v:(_ for _ in ()).throw(ValueError('Non-finite number')))
            if not isinstance(request,dict) or request.get('jsonrpc')!='2.0':
                raise ValueError('JSON-RPC object required')
            if 'id' not in request:
                continue
            ident = request['id']
            if type(ident) not in (str,int):
                ident = None
                raise ValueError('Invalid RPC ID')
            method,params = request.get('method'),request.get('params',{})
            if not isinstance(params,dict) or not isinstance(method,str):
                raise ValueError('Object parameters required')
            meta = params.get('_meta',{})
            if not isinstance(meta,dict):
                raise ValueError('Object metadata required')
            modern = meta.get('io.modelcontextprotocol/protocolVersion')=='2026-07-28'
            if method in {'initialize','server/discover'}:
                result = {'protocolVersion':'2025-11-25','supportedVersions':['2026-07-28'],
                          'capabilities':{'tools':{'listChanged':False}},
                          'serverInfo':{'name':'lumen-workspace','version':'1.3'},
                          'instructions':'Use workspace_read for Workspace get/search. '
                                         'Prefer view=metadata, then conditional or bounded content get. '
                                         'NOT_MODIFIED is useful only if you still hold that record revision. '
                                         'Pass continuation arguments unchanged to avoid mixing revisions. '
                                         'Use view=references for separately bounded note/scratchpad structural links; '
                                         'body conditions cannot suppress unseen references. '
                                         'Use workspace_read_log for 20–50 recent read-size/timing metadata entries. '
                                         'Workspace-only non-authoritative tools. Writes do not require TAM. '
                                         'History admission is a separate Lumen Look/TAM path. '
                                         'Reuse operation IDs for exact retries; author is an attribution label.'}
            elif method == 'ping':
                result = {}
            elif method == 'tools/list':
                result = {'tools':TOOLS}
            elif method == 'tools/call':
                if set(params)-{'name','arguments','_meta'}:
                    raise ValueError('Unexpected tool call fields')
                value = dispatcher.call(params.get('name'),params.get('arguments'),meta)
                result = {'content':[{'type':'text','text':json.dumps(value,ensure_ascii=True,allow_nan=False)}],
                          'structuredContent':value,'isError':False}
            else:
                raise ValueError('Unsupported method')
            if modern:
                result.update(resultType='complete')
            response = {'jsonrpc':'2.0','id':ident,'result':result}
        except Exception as exc:
            response = {'jsonrpc':'2.0','id':ident,'error':{
                'code':-32001 if isinstance(exc,PermissionError) else -32602,
                'message':'Workspace request refused: '+str(exc)[:300]}}
        outgoing.write(json.dumps(response,ensure_ascii=True,allow_nan=False).encode()+b'\n')
        outgoing.flush()
