"""Small per-view routes to already-published native document versions."""
import json
import time

from .contracts import artifact_from_dict
from .journal import encoded


def exact_endpoint_query(sql,args):
    """Narrow the compatibility layer's fixed point-read SQL, never its address.

    The rebound JSON address is not indexed in library readers. Its validated
    object ID can use history_version_lookup, while the original full address,
    generation and retained-version predicates still determine the result.
    These are the two endpoint call forms and highlight's scalar subquery.
    """
    for clause,address_offset in (
        ('FROM search_document WHERE generation=? AND address=?',-1),
        ('FROM search_document WHERE address=? AND generation=?',-2),
        ('FROM search_document WHERE address=?',-1)):
        start=sql.find(clause)
        if start<0:continue
        end=start+len(clause)
        count=sql[:end].count('?')
        address=args[count+address_offset]
        try:
            ref=artifact_from_dict(json.loads(address))
            if encoded(ref)!=address:raise ValueError('Noncanonical exact address')
        except (TypeError,ValueError):
            # Invalid input cannot turn a point read into discovery or a scan.
            return sql[:end]+' AND 0'+sql[end:],args
        return (sql[:end]+' AND event_id=?'+sql[end:],
                (*args[:count],ref.object_id,*args[count:]))
    return sql,args


def bound_record(raw,views):
    # history_version stores canonical encoded() JSON. Replace the exact JSON
    # member, not bare text: quoted examples in text are escaped and unchanged.
    # This has bind_record's recursive placeholder semantics without decoding
    # and reserializing the entire record on each cold verification scan.
    return raw.replace('"view_id":"history-content"','"view_id":'+encoded(views.bindings[0].view_id))


def document_rows(db,views,deadline):
    """Resolve every physical route, including broken links, for verification."""
    sql=('SELECT p.address,p.generation,p.event_id,p.version_id,v.event_id,v.record,v.text '
         'FROM search_cache.native_prepared_lookup p LEFT JOIN history_version v ON v.id=p.version_id ORDER BY p.address')
    for row in db.execute(sql):
        if time.monotonic()>deadline:
            raise TimeoutError('Native preparation verification deadline')
        if row[4] is None or row[2]!=row[4]:
            raise ValueError('Native prepared version route is missing or mismatched')
        record=bound_record(row[5],views)
        yield row[:4],(row[0],row[1],record,row[6])


class BoundDocumentCursor:
    """Bind only returned records; SQL discovery reads the canonical JSON."""
    def __init__(self,cursor,views):
        self.cursor,self.views=cursor,views
        self.records=tuple(i for i,column in enumerate(cursor.description or ()) if column[0]=='record')

    def _bind(self,row):
        if row is None or not self.records:
            return row
        values=list(row)
        for index in self.records:
            values[index]=bound_record(values[index],self.views)
        return tuple(values)

    def __iter__(self):
        for row in self.cursor:
            yield self._bind(row)

    def fetchone(self):
        return self._bind(self.cursor.fetchone())

    def fetchall(self):
        return list(self)

    def fetchmany(self,size=None):
        rows=self.cursor.fetchmany() if size is None else self.cursor.fetchmany(size)
        return [self._bind(row) for row in rows]

    def __getattr__(self,name):
        return getattr(self.cursor,name)
