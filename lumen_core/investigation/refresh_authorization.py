"""Bound per-request human refresh approval: explicit chat or local owner receipt."""
from .journal import encoded, digest
from .paths import safe_id


def authorize_refresh(journal, request, author, *, channel='LOCAL_OWNER_CONTROL'):
    if author == 'USER_ENABLED_AUTOMATIC_HISTORY_REFRESH':
        raise ValueError('Refresh requires explicit human approval; automatic refresh is disabled')
    safe_id(request['request_id'])
    expected={'mode','run_id','request_id','expected_view_vector_id','reason'}
    if 'approval_text' in request: expected.add('approval_text')
    if (set(request)!=expected
            or request['mode']!='refresh' or request['run_id']!=journal.config.run_id
            or request['expected_view_vector_id']!=journal.views.vector_id
            or not isinstance(request['reason'],str) or not request['reason'].strip()
            or len(request['reason'].encode())>4096 or not author.strip()):
        raise ValueError('Approval must name the exact run, current view and refresh request')
    if channel not in {'LOCAL_OWNER_CONTROL','EXPLICIT_CHAT_APPROVAL'}:
        raise ValueError('Unknown approval channel')
    if 'approval_text' in request and (not isinstance(request['approval_text'],str)
            or not request['approval_text'].strip() or len(request['approval_text'].encode())>4096):
        raise ValueError('A bounded explicit human approval quotation is required')
    if channel=='EXPLICIT_CHAT_APPROVAL' and 'approval_text' not in request:
        raise ValueError('Explicit human approval quotation required')
    with journal.writer():
        journal.event('USER_REFRESH_AUTHORIZED',{
            'request_id':request['request_id'],'request_sha256':digest(encoded({k:v for k,v in request.items() if k!='approval_text'}).encode()),
            'view_vector_id':request['expected_view_vector_id'],'author':author,
            'channel':channel,'reason':request['reason'],
            **({'approval_text':request['approval_text'],
                'qualification':'CALLER_ATTESTED_HUMAN_APPROVAL; NOT_INDEPENDENT_IDENTITY_VERIFICATION'}
               if 'approval_text' in request else {})})


def require_refresh_authorization(journal, request):
    import json
    wanted=digest(encoded({k:v for k,v in request.items() if k!='approval_text'}).encode())
    with journal.connection() as db:
        for row in db.execute("SELECT payload FROM journal_entry WHERE kind='USER_REFRESH_AUTHORIZED'"):
            approval=json.loads(row[0])
            if (approval.get('request_sha256')==wanted
                    and approval.get('request_id')==request['request_id']
                    and approval.get('author')!='USER_ENABLED_AUTOMATIC_HISTORY_REFRESH'
                    and approval.get('channel') in {'LOCAL_OWNER_CONTROL','EXPLICIT_CHAT_APPROVAL'}):
                return approval
    raise ValueError('REFRESH_USER_AUTHORIZATION_REQUIRED: provide explicit human chat approval for this exact refresh')
