"""Three Workspace content families. Trusted invocation enforcement belongs to its dispatcher."""
import json
from uuid import uuid4
from .workspace_store import Conflict, TYPES, text

TOOLS = ('workspace_journal','workspace_note','workspace_scratchpad')
READS = {'get','search'}


def encoded(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)


class WorkspaceController:
    def __init__(self, store):
        self.store = store

    def call(self, name, args, context):
        if name not in TOOLS or not isinstance(args,dict):
            raise ValueError('Known Workspace tool and object arguments required')
        operation = args.get('operation')
        if operation in READS:
            with self.store.connection() as db:
                return self._result(self._execute(db,name,args,context,None))
        text(args.get('operation_id'),'operation_id',200)
        scope = {key:context[key] for key in ('principal','chat_id')}
        request = encoded(dict(tool=name,arguments=args,context=scope))
        # Replay precedes clock sampling, preserving availability and original timestamps.
        with self.store.connection() as db:
            row = db.execute('SELECT request,result FROM workspace_controller_operation WHERE operation_id=?',
                             (args['operation_id'],)).fetchone()
            if row:
                if row['request'] != request:
                    raise Conflict('Operation ID is bound to different arguments or invocation')
                return json.loads(row['result'])
        stamp = self.store.host_clock.sample()
        with self.store.mutation(stamp) as db:
            row = db.execute('SELECT request,result FROM workspace_controller_operation WHERE operation_id=?',
                             (args['operation_id'],)).fetchone()
            if row:
                if row['request'] != request:
                    raise Conflict('Operation ID conflict')
                return json.loads(row['result'])
            result = self._result(self._execute(db,name,args,context,stamp))
            result.update(operation_id=args['operation_id'], clock_id=stamp.clock_id,
                          sync_status=stamp.sync_status,invocation_id=context['event_id'],origin=context['origin'])
            db.execute('INSERT INTO workspace_controller_operation VALUES(?,?,?,?,?,?)',
                       (args['operation_id'],request,encoded(result),stamp.recorded_at,
                        stamp.clock_id,stamp.sync_status))
        return result

    def _result(self, value):
        return dict(value,authority='NON_AUTHORITATIVE',store_id=self.store.store_id)

    @staticmethod
    def _fields(args, required, optional=()):
        expected = set(required)|set(optional)
        if set(args)-expected or set(required)-set(args):
            raise ValueError('Arguments must match the advertised operation exactly')
        for key in ('include_deleted','include_trash'):
            if key in args and type(args[key]) is not bool:
                raise ValueError(key+' must be boolean')
        for key in ('revision','expected_revision'):
            if key in args and (type(args[key]) is not int or args[key]<1):
                raise ValueError(key+' must be a positive integer')

    def _execute(self, db, name, args, context, stamp):
        operation = args.get('operation')
        if name == 'workspace_journal':
            return self._diary(db,args,context,stamp)
        scratch = name == 'workspace_scratchpad'
        if operation == 'search':
            self._fields(args,('operation',),('query','limit','offset','include_trash'))
            query, limit, offset = args.get('query',''), args.get('limit',50), args.get('offset',0)
            self._page(query,limit,offset)
            matches = []
            for row in db.execute('SELECT * FROM workspace_current_note WHERE (note_type=?)=? '
                                  'ORDER BY recorded_at DESC,note_id',('scratch',int(scratch))):
                if row['deleted_at'] and not args.get('include_trash',False):
                    continue
                if not all(term in ((row['title'] or '')+' '+row['body']).casefold() for term in query.casefold().split()):
                    continue
                if offset:
                    offset -= 1
                    continue
                matches.append(self.store._get(db,row['note_id'],include_deleted=args.get('include_trash',False)))
                if len(matches)>limit:
                    break
            return dict(notes=matches[:limit],has_more=len(matches)>limit)
        if operation == 'create':
            self._fields(args,('operation','operation_id','body','author'),
                         ('title','note_type','references','assessment','expires_at'))
            kind = 'scratch' if scratch else args.get('note_type','reflection')
            if kind not in TYPES or not scratch and kind == 'scratch' or scratch and 'note_type' in args:
                raise ValueError('Note type must match the tool family')
            fields = {key:value for key,value in args.items()
                      if key not in {'operation','operation_id','note_type'}}
            return self.store.create(note_type=kind,**fields)
        if operation in {'get','update','trash','restore'}:
            if operation == 'get':
                self._fields(args,('operation','identifier'),('revision','include_deleted'))
            elif operation == 'update':
                self._fields(args,('operation','operation_id','identifier','expected_revision','author'),
                             ('body','title','assessment','status','references','expires_at'))
            else:
                self._fields(args,('operation','operation_id','identifier','expected_revision','author'))
            current = self.store.get(args['identifier'],revision=args.get('revision'),include_deleted=True)
            if current['result'] != 'OK':
                if operation == 'get':
                    return current
                raise ValueError('Note is unavailable')
            if (current['note_type'] == 'scratch') != scratch:
                raise ValueError('Note belongs to the other tool family')
            if operation == 'get':
                return self.store.get(args['identifier'],revision=args.get('revision'),
                                      include_deleted=args.get('include_deleted',False))
            fields = {key:value for key,value in args.items() if key not in {'operation','operation_id'}}
            method = self.store.delete if operation == 'trash' else getattr(self.store,operation)
            return method(**fields)
        raise ValueError('Unsupported Workspace operation')

    @staticmethod
    def _page(query, limit, offset):
        if (not isinstance(query,str) or len(query)>500 or len(query.split())>20
                or type(limit) is not int or not 1<=limit<=100
                or type(offset) is not int or offset<0):
            raise ValueError('Invalid query or page')

    def _diary(self, db, args, context, stamp):
        operation = args.get('operation')
        if operation == 'append':
            self._fields(args,('operation','operation_id','body','author'),('title','corrects_entry_id'))
            text(args['body'],'body',256*1024)
            text(args['author'],'author',500)
            text(args.get('title'),'title',500,True)
            correction = args.get('corrects_entry_id')
            if correction is not None and db.execute('SELECT 1 FROM workspace_diary_entry WHERE entry_id=?',
                                                      (correction,)).fetchone() is None:
                raise ValueError('Correction target does not exist in this Workspace')
            entry = dict(entry_id='J-'+str(uuid4()),title=args.get('title'),body=args['body'],
                         author=args['author'],**stamp.as_dict(),principal=context['principal'],
                         chat_id=context['chat_id'],invocation_id=context['event_id'],
                         corrects_entry_id=correction)
            db.execute('INSERT INTO workspace_diary_entry VALUES('+','.join('?' for _ in entry)+')',
                       tuple(entry.values()))
            return entry
        if operation == 'get':
            self._fields(args,('operation','entry_id'))
            row = db.execute('SELECT * FROM workspace_diary_entry WHERE entry_id=?',(args['entry_id'],)).fetchone()
            return dict(row) if row else dict(result='UNAVAILABLE',entry_id=args['entry_id'])
        if operation == 'search':
            self._fields(args,('operation',),('query','limit','offset'))
            query,limit,offset = args.get('query',''),args.get('limit',50),args.get('offset',0)
            self._page(query,limit,offset)
            matches = []
            for row in db.execute('SELECT * FROM workspace_diary_entry ORDER BY recorded_at DESC,entry_id'):
                if all(term in ((row['title'] or '')+' '+row['body']).casefold() for term in query.casefold().split()):
                    if offset:
                        offset -= 1
                    else:
                        matches.append(dict(row))
                        if len(matches)>limit:
                            break
            return dict(entries=matches[:limit],has_more=len(matches)>limit)
        raise ValueError('Diary permits only append, get and search')
