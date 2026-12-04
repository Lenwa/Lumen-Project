"""Structural addresses into hash-bound public captures; never evidence delivery."""
import hashlib
import json
import re
import time
from collections import deque

UUID=r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
LOCATOR=re.compile(r'(?<![A-Za-z0-9_.-])conversations-[0-9]+\.json::('+UUID+r')::('+UUID+r')(?![A-Za-z0-9_-])')

def locator(provenance):
    found=locators(provenance)
    return next(iter(found)) if len(found)==1 else None

def locators(provenance):
    return tuple(dict.fromkeys(LOCATOR.findall(provenance))) if isinstance(provenance,str) else ()

def provenance_text(fields):
    values=[fields[k] for k in ('Provenance','Current_Attribution') if isinstance(fields.get(k),str)]
    declared=[set(locators(v)) for v in values if locators(v)]
    if declared and any(v!=declared[0] for v in declared[1:]):return ''
    return '\n'.join(values)

def attachment_metadata(part):
    if not isinstance(part,dict) or set(part)-{'asset_pointer','content_type','fovea','height','metadata','mime_type','size_bytes','width'}:return False
    pointer=part.get('asset_pointer')
    if not isinstance(pointer,str) or len(pointer)>1024 or not pointer.startswith(('sediment://','file-service://')):return False
    if part.get('content_type') not in (None,'image_asset_pointer') or part.get('fovea') is not None:return False
    if any(part.get(k) is not None and (type(part[k]) is not int or part[k]<0) for k in ('height','width','size_bytes')):return False
    if part.get('mime_type') is not None and (not isinstance(part['mime_type'],str) or len(part['mime_type'])>100 or not part['mime_type'].startswith('image/')):return False
    metadata=part.get('metadata')
    keys={'asset_pointer_link','container_pixel_height','container_pixel_width','dalle','emu_omit_glimpse_image','emu_patches_override','generation','gizmo','is_no_auth_placeholder','lpe_delta_encoding_channel','lpe_keep_patch_ijhw','sanitized','segmentation','watermarked_asset_pointer'}
    return metadata is None or (isinstance(metadata,dict) and not set(metadata)-keys and all(v is None or type(v) in (bool,int) for v in metadata.values()))

def public(message):
    kind=message.get('content_type')
    content=message.get('content')
    metadata_only=(isinstance(content,dict) and not set(content)-{'content_type','parts'} and content.get('content_type')=='multimodal_text'
                   and isinstance(content.get('parts'),list) and all(isinstance(p,str) or attachment_metadata(p) for p in content['parts']))
    textual=kind=='text' or (kind=='multimodal_text' and message.get('role')=='user' and isinstance(message.get('text'),str) and metadata_only)
    return (message.get('role') in ('user','assistant') and textual
            and message.get('channel') in (None,'final'))

def unique_object(pairs):
    result={}
    for key,value in pairs:
        if key in result:raise ValueError('DUPLICATE_CAPTURE_KEY')
        result[key]=value
    return result

class Capture:
    def check_deadline(self):
        if self.deadline is not None and time.monotonic()>=self.deadline:
            raise TimeoutError('Source navigation deadline')

    def __init__(self,raw,expected_sha,*,deadline=None):
        self.deadline=deadline;self.check_deadline()
        if hashlib.sha256(raw).hexdigest()!=expected_sha:raise ValueError('SOURCE_HASH_MISMATCH')
        self.raw,self.sha=raw,expected_sha
        try:
            text=raw.decode('utf-8')
            document=json.loads(text,object_pairs_hook=unique_object)
        except (UnicodeError,ValueError,RecursionError):raise ValueError('UNSUPPORTED_CAPTURE') from None
        if (not isinstance(document,dict) or document.get('capture_kind')!='PUBLIC_MESSAGE_PROJECTION_WITH_EXACT_CONTENT_VALUES'
                or not isinstance(document.get('messages'),list)):
            raise ValueError('UNSUPPORTED_CAPTURE')
        singular=document.get('conversation_id');plural=document.get('conversation_ids')
        if plural is not None:
            if not isinstance(plural,list) or len(plural)!=1 or not isinstance(plural[0],str) or not plural[0]:raise ValueError('UNSUPPORTED_CAPTURE')
            if singular is not None and singular!=plural[0]:raise ValueError('CONVERSATION_MISMATCH')
            singular=plural[0]
        if not isinstance(singular,str) or not singular:raise ValueError('UNSUPPORTED_CAPTURE')
        self.conversation=singular;self.nodes={};self.children={}
        # Parse actual top-level keys, rather than looking for matching words in strings.
        decoder=json.JSONDecoder(object_pairs_hook=unique_object)
        index=len(text)-len(text.lstrip())+1;byte_index=0;byte_offset=0
        def whitespace(index):
            while text[index].isspace():index+=1
            return index
        while True:
            self.check_deadline();index=whitespace(index)
            if text[index]==',':index=whitespace(index+1)
            key,index=decoder.raw_decode(text,index);index=whitespace(index)+1;index=whitespace(index)
            if key!='messages':_,index=decoder.raw_decode(text,index);continue
            index+=1
            while True:
                self.check_deadline();index=whitespace(index)
                if text[index]==',':index=whitespace(index+1)
                if text[index]==']':
                    self._validate_graph()
                    return
                start=index;message,index=decoder.raw_decode(text,index)
                if (not isinstance(message,dict) or not isinstance(message.get('node_id'),str)
                        or message.get('parent') is not None and not isinstance(message['parent'],str)):
                    raise ValueError('UNSUPPORTED_CAPTURE')
                node=message['node_id']
                if message.get('conversation_id',self.conversation)!=self.conversation:raise ValueError('CONVERSATION_MISMATCH')
                if 'address' in message and locators(message['address'])!=((self.conversation,node),):raise ValueError('MESSAGE_ADDRESS_MISMATCH')
                if node in self.nodes:raise ValueError('DUPLICATE_MESSAGE_ID')
                # Incremental UTF-8 offset conversion avoids quadratic prefix encoding.
                byte_offset+=len(text[byte_index:start].encode('utf-8'));begin=byte_offset
                byte_offset+=len(text[start:index].encode('utf-8'));byte_index=index
                self.nodes[node]=(message,begin,byte_offset)
                self.children.setdefault(message.get('parent'),[]).append(node)

    def _validate_graph(self):
        checked=set()
        for node in self.nodes:
            trail=set()
            while node in self.nodes and node not in checked:
                self.check_deadline()
                if node in trail:raise ValueError('PARENT_CYCLE')
                trail.add(node);node=self.nodes[node][0].get('parent')
            checked.update(trail)

    def resolve(self,provenance,window_bytes=16384):
        if not isinstance(window_bytes,int) or window_bytes<4:raise ValueError('WINDOW_CANNOT_HOLD_CODEPOINT')
        addresses=locators(provenance)
        if not addresses:return {'status':'EXACT_LOCATOR_UNAVAILABLE'}
        if len(addresses)>96:return {'status':'SOURCE_ANCHOR_LIMIT'}
        if any(conversation!=self.conversation for conversation,_ in addresses):return {'status':'CONVERSATION_MISMATCH'}
        if len(addresses)==1:return self._resolve_one(addresses[0],window_bytes)
        answers=[self._resolve_one(address,window_bytes) for address in addresses]
        selected={node for answer in answers for node in answer.get('selected_message_ids',[])}
        spans={(s['byte_offset'],s['byte_length']):s for answer in answers for s in answer.get('spans',[])}
        gaps={g for answer in answers for g in answer.get('gaps',[])}
        gaps.update(answer['status'] for answer in answers if answer['status'] not in ('LOCATED','PARTIAL'))
        return dict(status='PARTIAL' if gaps else 'LOCATED',selected_message_ids=[node for node in self.nodes if node in selected],
                    gaps=sorted(gaps),spans=[spans[k] for k in sorted(spans)],declared_anchor_count=len(addresses),
                    resolved_anchor_count=sum(answer['status'] in ('LOCATED','PARTIAL') for answer in answers),
                    qualification='EXACT_DECLARED_ANCHOR_UNION; PUBLIC_TEXT_AND_USER_ATTACHMENT_METADATA_ONLY; IMAGE_BYTES_NOT_READ; NOT_AUTHORITY')

    def _resolve_one(self,address,window_bytes):
        conversation,node=address
        if conversation!=self.conversation:return {'status':'CONVERSATION_MISMATCH'}
        if node not in self.nodes:return {'status':'MESSAGE_UNAVAILABLE'}
        if not public(self.nodes[node][0]):return {'status':'ANCHOR_NOT_PUBLIC_TEXT'}
        selected=[];gaps=[];parent=self.nodes[node][0].get('parent');seen={node}
        for _ in range(32):
            self.check_deadline()
            if parent not in self.nodes:
                if parent not in (None,'client-created-root'):gaps.append('PARENT_UNAVAILABLE')
                break
            if parent in seen:raise ValueError('PARENT_CYCLE')
            seen.add(parent);message=self.nodes[parent][0]
            if public(message):selected.append(parent);break
            parent=message.get('parent')
        else:gaps.append('PARENT_HOP_LIMIT')
        selected.append(node)
        frontier=deque((child,1) for child in self.children.get(node,[]));seen={node};replies=[]
        while frontier:
            self.check_deadline();child,depth=frontier.popleft()
            if child in seen:raise ValueError('CHILD_CYCLE')
            seen.add(child)
            if public(self.nodes[child][0]):replies.append(child);continue
            if depth==32:gaps.append('REPLY_HOP_LIMIT');continue
            frontier.extend((value,depth+1) for value in self.children.get(child,[]))
        if len(replies)==1:selected+=replies
        elif len(replies)>1:gaps.append('AMBIGUOUS_PUBLIC_REPLY_BRANCH')
        else:gaps.append('PUBLIC_REPLY_UNAVAILABLE')
        spans=[]
        for ident in selected:
            message,start,end=self.nodes[ident]
            while start<end:
                self.check_deadline();stop=min(end,start+window_bytes)
                while stop>start:
                    try:self.raw[start:stop].decode('utf-8');break
                    except UnicodeDecodeError:stop-=1
                if stop==start:raise ValueError('WINDOW_CANNOT_HOLD_CODEPOINT')
                spans.append(dict(node_id=ident,role=message['role'],byte_offset=start,byte_length=stop-start,
                                  span_id='utf8:'+self.sha+':'+str(start)+':'+str(stop-start)))
                start=stop
        return dict(status='LOCATED' if not gaps else 'PARTIAL',selected_message_ids=selected,
                    gaps=sorted(set(gaps)),spans=spans,reply_alternative_count=len(replies) if len(replies)>1 else 0,
                    qualification='EXACT_SOURCE_NAVIGATION_ONLY; NOT_MODEL_SUFFICIENCY_OR_AUTHORITY')
