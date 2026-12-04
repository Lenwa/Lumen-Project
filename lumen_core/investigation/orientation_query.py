"""Small, deterministic query decomposition; no library preparation or writes."""
from collections import Counter, deque
import json
import re
import unicodedata

from .salience import CONTENT_FIELDS, content_cues, rank_key

TERM_LIMIT = 12

# Task scaffolding can match many unrelated episodes. Retain these words in
# discovery, but give concrete subject evidence precedence when ranking.
SCAFFOLD = frozenset(('kinds of steps explore explored exploring alternatives '
    'constraints affected choices ideas remained proposals confirmed describe '
    'described description correct corrected explanation discussed discuss '
    'become while preserving work what how why which did does on he she they '
    'their our every separate still rather before after').split())

STOP = frozenset(('the a an and or of to in for with is are please investigate '
    'how did does do why when where what which who can could would should '
    'was were has have had it its s we our their they from into using move '
    'moved repeatedly then that this these those about after before during').split())
CAPTURE_INDEX = re.compile(
    r'\b(?:timestamp[- ]order|(?:original\s+)?(?:public|source|capture|node)(?:\s+capture|\s+node)?)'
    r'\s+index(?:es)?\s*\d+(?:[\s,-]+\d+)*', re.IGNORECASE)
ANNOTATION_DIRECTIVE = re.compile(
    r':codex-annotation\{(?:[ \t]|\\t)*index(?:[ \t]|\\t)*='
    r'(?:[ \t]|\\t)*\\*"[0-9]+\\*"(?:[ \t]|\\t)*\}')


def annotation_byte_ranges(text):
    """Locate UI metadata in original UTF-8 bytes without rewriting evidence."""
    previous = offset = 0
    for match in ANNOTATION_DIRECTIVE.finditer(text):
        offset += len(text[previous:match.start()].encode('utf-8'))
        end = offset + len(match.group().encode('utf-8'))
        yield offset, end
        previous, offset = match.end(), end


def question_terms(task):
    # The task's first question/sentence is the subject. Later instructions
    # about evidence, permissions and reporting are not extra search terms.
    subject = re.split(r'[?!.](?:\s|$)', task, maxsplit=1)[0]
    reporting = re.match(r'^\s*(?:find|locate|recover)\s+(?:what|which)\s+(?:we|you|I)\s+(?:implemented|added|changed|built|agreed(?:\s+on)?)\s+(?:for|during)\s+(.+)',subject,re.IGNORECASE)
    if reporting:
        subject=re.split(r',?\s+and\s+(?:(?:the\s+)?(?:incident|reason|cause)|why)\b',reporting[1],maxsplit=1,flags=re.IGNORECASE)[0]
        if len(re.findall(r'\w+',subject))>2:
            subject=re.sub(r'\s+sessions?\s*$','',subject,flags=re.IGNORECASE)
    subject = re.split(r',?\s+and\s+(?:what|which|why)\b', subject, maxsplit=1,
                       flags=re.IGNORECASE)[0]
    # In a reporting question, the speech verb is task scaffolding rather
    # than a subject cue. Keep literal titles and direct search strings intact.
    subject = re.sub(r'^(\s*(?:what|which|how|why|where|when)\s+(?:did|does)\s+\w+\s+)say\b',
                     r'\1', subject, flags=re.IGNORECASE)
    words = list(dict.fromkeys(w for w in re.findall(r'\w+', subject)
                              if w.casefold() not in STOP))
    # A short question such as "upgrades discussed ..." must not require the
    # reporting verb as literal evidence. Longer questions retain route context.
    if len(words) <= 5:
        words = [w for w in words if w.casefold() not in SCAFFOLD]
    return ' '.join(words[:TERM_LIMIT]).encode()[:500].decode('utf-8', errors='ignore').strip()


def stem(word):
    word = ''.join(c for c in unicodedata.normalize('NFD', word.casefold()) if not unicodedata.combining(c))
    for suffix in ('ing', 'ed'):
        if len(word) >= 7 and word.endswith(suffix):
            return word[:-len(suffix)]
    return word[:-1] if len(word) > 3 and word.endswith('s') else word


def broad_terms(query):
    words = re.findall(r'[^\W_]+', query.casefold())
    return tuple(dict.fromkeys(stem(w) for w in words if w not in STOP))[:TERM_LIMIT] if len(words) > 5 else ()


def hint_cues(record, hints):
    values = {key: str(hints.get(key, '')) for key in ('topic', 'trigger', 'content_summary')}
    truncated = [key for key, value in values.items()
                 if ':codex-annotation{' in ANNOTATION_DIRECTIVE.sub(' ', value)]
    if truncated:
        # Hints may end inside a directive. Recover only their original window
        # from retained text; never change stored salience or rebuild the index.
        text = record.get('text', '')
        text = text.partition('\n')[2] if text.startswith('{"event_id":') else text
        try:
            history, _ = json.JSONDecoder().raw_decode(text.lstrip())
            fields = history.get('fields', {})
            if history.get('record_type') == hints.get('record_type') and isinstance(fields, dict):
                originals = {'topic': str(fields.get('Topic', fields.get('Component', ''))),
                             'trigger': str(fields.get('Retrieval_Trigger', '')),
                             'content_summary': str(history.get('summary', ''))}
                for key in truncated:
                    if originals[key].startswith(values[key]):
                        for match in ANNOTATION_DIRECTIVE.finditer(originals[key]):
                            if match.start() < len(values[key]) < match.end():
                                values[key] = values[key][:match.start()]
                                break
        except (ValueError, TypeError, AttributeError):
            pass
    return ' '.join(values.values())


def semantic_cues(record):
    hints = record.get('salience', {})
    cues = hint_cues(record, hints)
    body = content_cues(record, hints)
    if not hints.get('content_fields') and (hints.get('schema') != 'LUMEN-SALIENCE-2'
            or hints.get('record_type') not in CONTENT_FIELDS):
        text = record.get('text', '')
        text = text.partition('\n')[2] if text.startswith('{"event_id":') else text
        try:
            history, _ = json.JSONDecoder().raw_decode(text.lstrip())
            history = {k:v for k,v in history.items() if k not in ('record_type','temporal_links')}
            if isinstance(history.get('fields'), dict):
                history['fields'] = {k:v for k,v in history['fields'].items() if not k.endswith('_ID')}
            body = json.dumps(history, ensure_ascii=False)
        except (ValueError, TypeError, AttributeError):
            body = text
    # Source capture positions remain in the packet and exact references.
    # They are not subject evidence about a search index.
    return CAPTURE_INDEX.sub('', ANNOTATION_DIRECTIVE.sub(' ', cues + ' ' + body))


def matches(record, terms):
    cues = ''.join(c for c in unicodedata.normalize('NFD', semantic_cues(record).casefold()) if not unicodedata.combining(c))
    words = re.findall(r'[^\W_]+', cues)
    return sum(any(term_match(w,t) for w in words) for t in terms)


def broad_subject_match(record, terms):
    """Require substantive coverage before a broad discovery can anchor."""
    concrete = tuple(t for t in terms if t not in {stem(w) for w in SCAFFOLD})
    # Two incidental words can describe an entirely different subject. Require
    # three distinct concrete cues when available; reporting scaffolding cannot
    # supply the missing evidence. A two-cue subject still requires both cues.
    return matches(record, concrete) >= max(2, min(3, len(concrete)))


def term_match(word, term):
    return word.startswith(term) if len(term) >= 4 else stem(word) == term


def term_expression(term):
    if len(term) >= 4:
        return '"' + term + '"*'
    return '("' + term + '" OR "' + term + 's")'


def _word_spans(text):
    """Keep decomposed accents inside their original semantic word span."""
    start = end = None
    for match in re.finditer(r'[^\W_]+', text):
        if end is not None and all(unicodedata.combining(c) for c in text[end:match.start()]):
            end = match.end()
            continue
        if end is not None:
            yield start, end
        start, end = match.span()
    if end is not None:
        yield start, end


def passage_coverage(record, terms):
    """Distinct subject cues within one delivery-sized semantic text window.

    Positions are UTF-8 bytes used only for ranking. Evidence text, exact refs
    and the existing original-byte passage selection remain untouched.
    """
    cues = semantic_cues(record).casefold()
    window = deque()
    counts = Counter()
    previous = offset = best = 0
    for start, end in _word_spans(cues):
        while end < len(cues) and unicodedata.combining(cues[end]):
            end += 1
        offset += len(cues[previous:start].encode('utf-8'))
        previous = start
        word = ''.join(c for c in unicodedata.normalize('NFD', cues[start:end])
                       if not unicodedata.combining(c))
        found = tuple(term for term in terms if term_match(word, term))
        if not found:
            continue
        end_offset = offset + len(cues[start:end].encode('utf-8'))
        while window and end_offset - window[0][0] > 2048:
            _, expired = window.popleft()
            for term in expired:
                counts[term] -= 1
                if not counts[term]:
                    del counts[term]
        if end_offset - offset > 2048:
            continue
        window.append((offset, found))
        counts.update(found)
        best = max(best, len(counts))
    return best


def broad_rank(record, query, terms):
    concrete = tuple(t for t in terms if t not in {stem(w) for w in SCAFFOLD})
    headline = str(record.get('salience', {}).get('content_summary', ''))
    headline = CAPTURE_INDEX.sub('', ANNOTATION_DIRECTIVE.sub(' ', headline))
    words = tuple(stem(w) for w in re.findall(r'[^\W_]+', headline))
    named = sum(any(term_match(w,t) for w in words) for t in concrete)
    # Episodic records can put the answer after the short summary. Prefer the
    # strongest local passage; preserve the existing stable order for ties.
    return (-passage_coverage(record, concrete), -named,
            -matches(record, concrete), -matches(record, terms)) + rank_key(record, query)


def prefix_expression(terms):
    return ' OR '.join(term_expression(term) for term in terms)


def pair_rows(db, generation, terms, checksums, limit=16):
    """Interleave bounded pair routes; duplicate/rejected hits do not fill a route.

    The caller caps distinct lexical candidates at sixteen, leaving sixteen
    for related evidence. Each pair offers at most two substantive candidates.
    Ranking uses retained metadata, never statistics from newer admissions.
    """
    from .cache_verification import checked_documents
    seen = set(); routes = deque()
    topic = ("lower(coalesce(json_extract(d.record,'$.salience.topic'),'')||' '||"
             "coalesce(json_extract(d.record,'$.salience.content_summary'),''))")
    for left, right in zip(terms, terms[1:]):
        expression = term_expression(left) + ' AND ' + term_expression(right)
        # Rank each discovery route by the complete subject, not only the pair
        # that opened that route ("Operator choices" otherwise outranks car evidence).
        weighted = tuple(t for t in terms if t not in {stem(w) for w in SCAFFOLD}) or terms
        score = '+'.join('(instr(' + topic + ',?)>0)' for _ in weighted)
        cursor = iter(db.execute('SELECT d.address,d.generation,d.record,d.text,f.address,f.text '
            'FROM search_fts f JOIN search_document d ON d.address=f.address '
            'WHERE search_fts MATCH ? AND d.generation=? ORDER BY (' + score + ') DESC,d.address LIMIT ?',
            (expression, generation, *weighted, limit+1)))
        routes.append((cursor, 0))
    while routes and len(seen) < limit+1:
        cursor, accepted = routes.popleft()
        for raw in cursor:
            if raw[0] in seen:
                continue
            seen.add(raw[0])
            row = next(checked_documents(iter((raw,)), checksums, fts=True))
            record = json.loads(row[0])
            accepted += broad_subject_match(record, terms)
            yield row
            if accepted < 2:
                routes.append((cursor, accepted))
            break


def broad_anchors(pool, query, terms, limit):
    ranked = sorted(pool, key=lambda record: broad_rank(record, query, terms))
    focus = tuple(stem(w) for w in re.findall(r'[^\W_]+', query.casefold())
                  if len(w) >= 7 and w.endswith('ing') and w not in SCAFFOLD)
    # Multiple stated activities distinguish an actual transition from a
    # concept merely naming its objects. One incidental -ing word must not
    # discard the rest of a question (e.g. "breaking traction").
    focused = [r for r in ranked if matches(r,focus)>=2] if len(focus)>=2 else []
    preferred = focused or ranked
    # Anchor count is a ceiling, not a quota. When the primary result supports
    # the leading subject cue, do not fill spare slots with fragments that omit
    # it ("car upgrades" must not anchor on upgrading an interpretation).
    # Transition routes retain their separate old-activity/destination anchors.
    concrete = tuple(t for t in terms if t not in {stem(w) for w in SCAFFOLD})
    if not focused and preferred and concrete and matches(preferred[0], concrete[:1]):
        preferred = [r for r in preferred if matches(r, concrete[:1])]
    # The destination of a change ("... to a shared index") can correctly omit
    # the old activities. Reserve a complementary slot for that final phrase.
    def destination(record):
        words = [stem(w) for w in re.findall(r'[^\W_]+', semantic_cues(record).casefold())]
        return any(all(term_match(word,term) for word,term in zip(words[i:i+2],terms[-2:]))
                   for i in range(len(words)-1))
    final = next((record for record in ranked if destination(record)), None) if focused else None
    if final is not None:
        chosen = [r for r in preferred if r['ref'] != final['ref']][:max(0,limit-1)] + [final]
        return sorted(chosen, key=lambda record: broad_rank(record, query, terms))
    return preferred[:limit]


def topic_order(query):
    topic = ("lower(coalesce(json_extract(d.record,'$.salience.topic'),'')||' '||"
             "coalesce(json_extract(d.record,'$.salience.content_summary'),''))")
    return '(instr('+topic+',?)>0) DESC,d.address', (' '.join(query.casefold().split()),)
