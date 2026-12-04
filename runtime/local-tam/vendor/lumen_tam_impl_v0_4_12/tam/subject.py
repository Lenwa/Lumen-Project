import unicodedata

def canonical_subject_id(raw_subject:str, *, namespace:str='lumen', alias_map:dict[str,str]|None=None):
    if raw_subject is None: raise ValueError('subject required')
    normalized=unicodedata.normalize('NFC', str(raw_subject).strip())
    if alias_map and normalized in alias_map:
        normalized=alias_map[normalized]
    return f'{namespace}:{normalized}'
