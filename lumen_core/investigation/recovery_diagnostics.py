"""Bounded runtime observations; no SQL, paths, retry loop or integrity audit."""
import json
import re
import sqlite3


SCHEMA = 'LUMEN-RESEARCH-RECOVERY-1'


def describe_action_failure(error):
    """Only allowlisted categories; the exception body may contain source data."""
    prefix = str(error).split(':', 1)[0].split(' ', 1)[0]
    category = {
        'METADATA_LIMIT':'READ_METADATA_LIMIT',
        'CONTENT_LIMIT':'READ_CONTENT_LIMIT',
        'INDEX_LIMIT':'READ_INDEX_LIMIT',
        'WORKSPACE_CACHE_OR_CONTENT_MISMATCH':'READ_SOURCE_INTEGRITY',
        'WORKSPACE_SEARCH_SNAPSHOT_MISMATCH':'READ_SOURCE_INTEGRITY',
        'LIBRARY_CONTENT_MISMATCH':'READ_SOURCE_INTEGRITY',
        'WORKSPACE_SEARCH_SNAPSHOT_BODY_UNAVAILABLE':'READ_SOURCE_UNAVAILABLE',
    }.get(prefix, 'ACTION_EXECUTION_FAILED') if type(error) is ValueError else 'ACTION_EXECUTION_FAILED'
    issue = describe_failure(error, 'ACCEPT_CAPTURED_ACTION', 'RESEARCH_CONTROLLER')
    if isinstance(error, sqlite3.Error):reason = 'READ_DATABASE_ERROR'
    elif isinstance(error, TimeoutError):reason = 'READ_TIMEOUT'
    elif isinstance(error, OSError):reason = 'READ_IO_ERROR'
    else:
        reason = category
        issue.update(category=category,
                     resume_next_step='REPAIR_READER_THEN_RETRY_EXACT' if category.startswith('READ_') else 'INSPECT_JOURNAL')
    # Named reader-boundary failures precede acceptance. An arbitrary runtime,
    # database or I/O exception can occur while returning an already committed
    # receipt, so the exception alone cannot prove commitment either way.
    issue['request_committed'] = False if category != 'ACTION_EXECUTION_FAILED' else None
    return reason, issue


def describe_failure(error, stage, component):
    code = getattr(error, 'sqlite_errorcode', None) if isinstance(error, sqlite3.Error) else None
    if type(code) is not int or not 0 < code < 2 ** 31:
        code = None
    name = getattr(error, 'sqlite_errorname', None) if code is not None else None
    if not isinstance(name, str) or not re.fullmatch(r'SQLITE_[A-Z0-9_]{1,64}', name):
        name = None
    primary = code & 255 if code is not None else None
    next_step = 'INSPECT_JOURNAL'
    category = 'UNCLASSIFIED_FAILURE'
    if isinstance(error, sqlite3.Error):
        category = {5:'DATABASE_CONTENTION', 6:'DATABASE_CONNECTION_CONFLICT',
                    1:'DATABASE_SCHEMA_OR_QUERY', 8:'DATABASE_ACCESS', 14:'DATABASE_ACCESS',
                    13:'DATABASE_CAPACITY', 10:'DATABASE_IO',
                    11:'DATABASE_FORMAT_OR_INTEGRITY', 26:'DATABASE_FORMAT_OR_INTEGRITY',
                    7:'DATABASE_RESOURCE'}.get(primary, 'DATABASE_ERROR_UNCLASSIFIED')
        if primary == 5:
            next_step = 'RETRY_RESUME'
    elif isinstance(error, TimeoutError):
        category, next_step = 'TIMEOUT', 'RETRY_RESUME'
    elif isinstance(error, OSError):
        # Preserve the existing non-SQLite I/O continuation contract. A retry
        # suggestion does not certify that the underlying cause is transient.
        category, next_step = 'IO_AVAILABILITY_UNCLASSIFIED', 'RETRY_RESUME'
    return dict(schema=SCHEMA, stage=stage, component=component,
                exception_type=type(error).__name__[:80], category=category,
                sqlite_errorcode=code, sqlite_primary_code=primary, sqlite_errorname=name,
                resume_next_step=next_step,
                qualification='CAUGHT_RUNTIME_EXCEPTION; NO_INTEGRITY_AUDIT; NO_AUTOMATIC_RETRY')


def bounded_diagnostic(value):
    """Project a recorded diagnostic without publishing raw exception contents."""
    if not isinstance(value, dict) or value.get('schema') != SCHEMA:
        return None
    out = {}
    for key in ('schema', 'stage', 'component', 'exception_type', 'category', 'sqlite_errorname',
                'resume_next_step', 'qualification', 'run_id', 'view_vector_id'):
        item = value.get(key)
        if item is not None and (not isinstance(item, str) or len(item) > 256):
            return None
        out[key] = item
    for key in ('sqlite_errorcode', 'sqlite_primary_code'):
        item = value.get(key)
        if item is not None and (type(item) is not int or not 0 < item < 2 ** 31):
            return None
        out[key] = item
    committed = value.get('request_committed')
    if committed is not None and type(committed) is not bool:
        return None
    out['request_committed'] = committed
    if len(json.dumps(out).encode('utf-8')) > 2048:
        return None
    return out
