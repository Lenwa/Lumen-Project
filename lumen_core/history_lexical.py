"""Literal retrieval over record values; context is a hint, never evidence."""
import re

STOP_WORDS=frozenset('a an the and or of to for in on at by with from is are was were be been do does did what which who when where why how i me my we our you your it its this that these those about please tell find remember know name names named called information details question'.split())


def word(value):
    return value.casefold()


def words(text):
    return {word(v) for v in re.findall(r'\w+',text.casefold())}


def contains_word(text,root):
    # str.find skips unrelated text in C; a lookbehind regex scans every character.
    offset=0
    while True:
        start=text.find(root,offset)
        if start<0:return False
        end=start+len(root)
        left=start==0 or not (text[start-1].isalnum() or text[start-1]=='_')
        right=end==len(text) or not (text[end].isalnum() or text[end]=='_')
        if left and right:return True
        offset=start+1


def record_text(record,include_structural=False):
    """Exclude keys and structural IDs; exact aliases resolve separately."""
    result=[]
    def visit(value):
        if isinstance(value,str):result.append(value)
        elif isinstance(value,dict):
            for key,child in value.items():
                structural=(key in ('schema','record_type','temporal_links') or key.casefold().endswith(('_id','_ids')))
                if include_structural or not structural:visit(child)
        elif isinstance(value,list):
            for child in value:visit(child)
    visit(record)
    return '\n'.join(result)


def validate_context(value):
    if value is not None and (not isinstance(value,str) or not value.strip() or len(value)>1000
            or len(value.split())>80 or any(ord(c)<32 or ord(c)==127 for c in value)):
        raise ValueError('search_context must be nonblank text up to 1000 characters and 80 words without controls')
    return value.strip() if value is not None else None


class LexicalQuery:
    def __init__(self,query,search_context=None,match_mode='words'):
        if match_mode not in ('words','substring'):
            raise ValueError('match_mode must be words or substring')
        self.mode=match_mode;self.context=validate_context(search_context)
        self.terms=query.casefold().split()
        self.patterns=[]
        for term in self.terms:
            root=word(term) if re.fullmatch(r'\w+',term) else term
            self.patterns.append(root)
        self.context_words=words(self.context or '')-{word(v) for v in STOP_WORDS}-words(query)

    def text_context_score(self,text):
        return sum(contains_word(text,root) for root in self.context_words)

    def score(self,record):
        text=record_text(record,include_structural=self.mode=='substring').casefold()
        if self.mode=='substring':matches=all(t in text for t in self.terms)
        else:matches=all(contains_word(text,root) for root in self.patterns)
        if not matches:return 0
        return 1+self.text_context_score(text)

    def context_score(self,record):
        return self.text_context_score(record_text(record).casefold())
