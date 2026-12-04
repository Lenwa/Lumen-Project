"""Stable lexical discovery preference; never changes evidence or authority."""
import re
import unicodedata
from .salience import rank_key

def words(value):
    text=''.join(c for c in unicodedata.normalize('NFD',str(value).casefold()) if not unicodedata.combining(c))
    return re.findall(r'[^\W_]+',text)

def headline_rank(record,query):
    hints=record.get('salience',{})
    headline=words(str(hints.get('topic',''))+' '+str(hints.get('content_summary','')))
    terms=list(dict.fromkeys(words(query)))
    overlap=sum(term in headline for term in terms)
    phrase=bool(terms and ' '.join(terms) in ' '.join(headline))
    return (query not in record.get('identity_aliases',[]),-overlap,-int(phrase))+rank_key(record,query)

def sql_order(query,*,native=True):
    """Prefer headline coverage before bounded candidate/window selection.

    All values remain SQL parameters. No mutable corpus statistics enter order.
    Python ranking handles full Unicode; this cheap SQL preference normalizes
    common word separators and leaves exact FTS matching authoritative.
    """
    value="lower(coalesce(json_extract(d.record,'$.salience.topic'),'')||' '||coalesce(json_extract(d.record,'$.salience.content_summary'),''))"
    for separator in ('-','‐','‑','–','—','_',',','.',';',':','/','(',')'):
        value="replace("+value+",'"+separator+"',' ')"
    terms=list(dict.fromkeys(words(query)))[:12]
    if not terms:return 'd.address',()
    score='+'.join("(instr(' '||"+value+"||' ',?)>0)" for _ in terms)
    tie='d.address' if native else 'bm25(search_fts),d.address'
    return '('+score+') DESC,'+tie,tuple(' '+term+' ' for term in terms)
