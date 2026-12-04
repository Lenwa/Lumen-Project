"""Immutable research contracts and strict JSON wire boundaries."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, fields, is_dataclass
from datetime import datetime
import json
import math
from pathlib import Path
import re
from types import MappingProxyType
from typing import Protocol
from uuid import UUID

CORE_TABLES = ('archive_event', 'evidence', 'interpretation', 'interpretation_evidence',
               'candidate', 'candidate_evidence', 'candidate_interpretation', 'decision',
               'governance_record', 'current_projection', 'lineage', 'authority_grant',
               'operational_journal', 'schema_meta')

CLAIM_SCOPES = ('HISTORICAL_REPORT', 'RETAINED_VIEW', 'CURRENT_DEPLOYMENT')


def _text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(name + ' must be nonblank text')
    return value


def _positive(value, name):
    if type(value) is not int or value <= 0:
        raise ValueError(name + ' must be a positive integer, never bool')
    return value


def _hash(value, name):
    if not isinstance(value, str) or re.fullmatch('[0-9a-f]{64}', value) is None:
        raise ValueError(name + ' must be a lowercase SHA-256 digest')


def _exact(raw, required, optional=()):
    if not isinstance(raw, Mapping):
        raise ValueError('Expected a JSON object')
    if any(not isinstance(key, str) for key in raw):
        raise ValueError('JSON object keys must be strings')
    if set(raw) - set(required) - set(optional) or set(required) - set(raw):
        raise ValueError('Missing or unknown keys: ' + ', '.join(sorted(set(raw) ^ set(required))))


def freeze(value):
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise ValueError('JSON object keys must be strings')
        return MappingProxyType({key: freeze(item) for key, item in value.items()})
    if isinstance(value, (tuple, list)):
        return tuple(freeze(item) for item in value)
    if value is None or type(value) in (str, int, bool):
        return value
    if type(value) is float and math.isfinite(value):
        return value
    raise ValueError('Only finite JSON values are allowed')


def encode(value):
    """Thaw contracts for persistence; bytes require explicit BLOB custody."""
    if is_dataclass(value) and not isinstance(value, type):
        return {field.name: encode(getattr(value, field.name)) for field in fields(value)
                if field.name not in {'max_bytes','event_date_from','event_date_through','event_date_status'} or getattr(value,field.name) is not None}
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, Mapping):
        return {key: encode(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [encode(item) for item in value]
    if value is None or type(value) in (str, int, bool):
        return value
    if type(value) is float and math.isfinite(value):
        return value
    raise ValueError('Bytes/non-JSON objects need explicit custody encoding')


def _json(raw: bytes, *, max_bytes: int):
    _positive(max_bytes, 'max_bytes')
    if not isinstance(raw, bytes):
        raise ValueError('Raw input must be exact bytes')
    if len(raw) > max_bytes:
        raise ValueError('CAPTURE_LIMIT')

    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('Duplicate JSON key: ' + key)
            result[key] = value
        return result

    def constant(value):
        raise ValueError('Nonfinite JSON number: ' + value)

    try:
        return json.loads(raw.decode('utf-8'), object_pairs_hook=pairs, parse_constant=constant)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError('One strict UTF-8 JSON object is required') from exc


@dataclass(frozen=True)
class Policy:
    max_model_reservations: int = 8
    max_logical_reads: int = 6
    max_backend_attempts: int = 8
    max_entries: int = 8
    content_bytes: int = 16 * 1024
    metadata_bytes: int = 8 * 1024
    context_bytes: int = 48 * 1024
    raw_response_bytes: int = 256 * 1024
    backend_seconds: float | None = 5
    bootstrap_seconds: float = 120
    index_bytes: int = 256 * 1024 * 1024
    allow_note_publication: bool = False
    allow_live_pin: bool = False

    def __post_init__(self):
        for field in fields(self):
            value = getattr(self, field.name)
            if field.name.startswith('allow_'):
                if type(value) is not bool:
                    raise ValueError(field.name + ' must be bool')
            elif field.name == 'backend_seconds' and value is None:
                continue  # Explicit operator setting: no per-retrieval deadline.
            elif field.name.endswith('_seconds'):
                if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                    raise ValueError(field.name + ' must be a positive finite number')
            else:
                _positive(value, field.name)


@dataclass(frozen=True)
class TrustedConfig:
    profile: str
    run_id: str
    task_path: Path
    core_path: Path
    core_domain_id: str
    core_file_identity: str
    workspace_path: Path | None
    workspace_uuid: str | None
    scope: str
    selection: Mapping
    approved_roots: tuple[Path, ...]
    output_parent: Path
    policy: Policy

    def __post_init__(self):
        from .paths import local_path, safe_id, within_roots
        if self.profile != 'RESEARCH':
            raise ValueError('Only explicit RESEARCH profile is supported')
        for name in ('run_id', 'core_domain_id', 'scope'):
            safe_id(getattr(self, name))
        _text(self.core_file_identity, 'core_file_identity')
        if not isinstance(self.policy, Policy):
            raise ValueError('An explicit Policy is required')
        if not isinstance(self.approved_roots, (tuple, list)) or not self.approved_roots:
            raise ValueError('Explicit approved_roots required')
        roots = tuple(local_path(path) for path in self.approved_roots)
        object.__setattr__(self, 'approved_roots', roots)
        paths = []
        for name in ('task_path', 'core_path', 'output_parent'):
            path = local_path(getattr(self, name))
            within_roots(path, roots)
            object.__setattr__(self, name, path)
            paths.append(path)
        if (self.workspace_path is None) != (self.workspace_uuid is None):
            raise ValueError('Workspace path and expected UUID are both required or both null')
        if self.workspace_path is not None:
            path = local_path(self.workspace_path)
            within_roots(path, roots)
            object.__setattr__(self, 'workspace_path', path)
            try:
                UUID(_text(self.workspace_uuid, 'workspace_uuid'))
            except (ValueError, TypeError, AttributeError) as exc:
                raise ValueError('Expected Workspace UUID is invalid') from exc
            paths.append(path)
        elif self.policy.allow_note_publication or self.policy.allow_live_pin:
            raise ValueError('Notebook authority requires explicit Workspace identity')
        sources = [self.task_path, self.core_path] + ([self.workspace_path] if self.workspace_path else [])
        if len(set(sources)) != len(sources):
            raise ValueError('Input files cannot alias each other')
        if any(source == self.output_parent or source.is_relative_to(self.output_parent) for source in sources):
            raise ValueError('Output directory cannot alias or contain inputs')
        _exact(self.selection, ('core_tables', 'workspace_notes'))
        tables = self.selection['core_tables']
        notes = self.selection['workspace_notes']
        if (not isinstance(tables, (list, tuple)) or not tables
                or any(not isinstance(table, str) or table not in CORE_TABLES for table in tables)
                or len(set(tables)) != len(tables)):
            raise ValueError('Selection must explicitly allowlist Core tables')
        if notes != '*' and (not isinstance(notes, (tuple, list)) or any(not isinstance(note, str) or not note.strip() for note in notes)):
            raise ValueError('Workspace selection must be * or exact note IDs')
        object.__setattr__(self, 'selection', freeze(self.selection))


def config_from_dict(raw, *, validate_paths=False, history_only=False) -> TrustedConfig:
    _exact(raw, tuple(field.name for field in fields(TrustedConfig)))
    if not isinstance(raw['policy'], Mapping):
        raise ValueError('Explicit policy object required')
    _exact(raw['policy'], tuple(field.name for field in fields(Policy)))
    config = TrustedConfig(**(dict(raw) | {'policy': Policy(**raw['policy'])}))
    if history_only:
        require_history_only(config)
    if validate_paths:
        from .paths import open_checked, hold_directory
        # All lexical authorization is complete before any input is opened.
        with hold_directory(config.output_parent, roots=config.approved_roots):
            pass
        for path in (config.task_path, config.workspace_path):
            if path is not None:
                with open_checked(path, mode='rb', roots=config.approved_roots):
                    pass
        # Validate the live database identity without excluding SQLite writers.
        # Sealed task/Workspace byte inputs above retain their locked reads.
        with open_checked(config.core_path, mode='sqlite_shared', roots=config.approved_roots,
                          expected_identity=config.core_file_identity):
            pass
    return config


decode_config = config_from_dict


def load_config(path: Path, *, history_only=False) -> TrustedConfig:
    from .paths import local_path, open_checked
    path = local_path(path)
    # The explicitly supplied config itself grants no arbitrary source authority.
    with open_checked(path, mode='rb', roots=(path.parent,)) as checked:
        raw = checked.file.read(256 * 1024 + 1)
    return config_from_dict(_json(raw, max_bytes=256 * 1024), validate_paths=True,history_only=history_only)


@dataclass(frozen=True)
class ArtifactRef:
    view_id: str
    store_kind: str
    store_id: str
    kind: str
    object_id: str
    revision: int | None = None
    content_sha256: str | None = None
    span_id: str | None = None

    def __post_init__(self):
        for name in ('view_id', 'store_id', 'kind', 'object_id'):
            _text(getattr(self, name), name)
        if self.store_kind == 'CORE':
            if self.kind not in CORE_TABLES or self.revision is not None:
                raise ValueError('Core reference requires allowlisted table and null revision')
        elif self.store_kind == 'WORKSPACE':
            if self.kind not in ('NOTE','JOURNAL'):
                raise ValueError('Workspace reference kind must be NOTE or JOURNAL')
            _positive(self.revision, 'revision')
            if self.kind=='JOURNAL' and self.revision!=1:
                raise ValueError('Append-only Workspace journal entries have revision 1')
        else:
            raise ValueError('Unknown store kind')
        if self.content_sha256 is not None:
            _hash(self.content_sha256, 'content_sha256')
        if self.span_id is not None:
            _text(self.span_id, 'span_id')


def artifact_from_dict(raw) -> ArtifactRef:
    _exact(raw, tuple(field.name for field in fields(ArtifactRef)))
    return ArtifactRef(**raw)


@dataclass(frozen=True)
class InventoryHandle:
    view_id: str
    store_kind: str
    store_id: str
    domain: str

    def __post_init__(self):
        if self.store_kind not in ('CORE', 'WORKSPACE'):
            raise ValueError('Unknown inventory store kind')
        for name in ('view_id', 'store_id', 'domain'):
            _text(getattr(self, name), name)


def inventory_from_dict(raw):
    _exact(raw, ('view_id', 'store_kind', 'store_id', 'domain'))
    return InventoryHandle(**raw)


@dataclass(frozen=True)
class TimeQuery:
    question_class: str
    basis: str
    recorded_before: str | None = None
    sequence_through: int | None = None
    invocation_id: str | None = None
    event_date_from: str | None = None
    event_date_through: str | None = None
    event_date_status: str | None = None

    def __post_init__(self):
        if self.question_class not in ('NOW', 'THEN_AS_KNOWN', 'THEN_INTERPRETED_NOW', 'SINCE_CONTINUATION'):
            raise ValueError('Unknown temporal question class')
        if self.basis not in ('RECORDED_STATE', 'OBSERVED_EXPOSURE'):
            raise ValueError('Unknown temporal basis')
        from ..event_dates import validate_filter
        validate_filter(self.event_date_from,self.event_date_through,self.event_date_status)
        if self.recorded_before is not None:
            try:
                timestamp = datetime.fromisoformat(_text(self.recorded_before, 'recorded_before'))
                if timestamp.tzinfo is None or timestamp.utcoffset() is None:
                    raise ValueError('Timezone required')
            except (TypeError, ValueError) as exc:
                raise ValueError('recorded_before must have an explicit timezone') from exc
        if self.sequence_through is not None:
            _positive(self.sequence_through, 'sequence_through')
        if self.invocation_id is not None:
            _text(self.invocation_id, 'invocation_id')
        elif self.basis == 'OBSERVED_EXPOSURE':
            raise ValueError('Observed exposure requires an explicit invocation_id')


def time_query_from_dict(raw):
    _exact(raw, ('question_class', 'basis'), ('recorded_before', 'sequence_through', 'invocation_id', 'event_date_from', 'event_date_through', 'event_date_status'))
    return TimeQuery(**raw)


@dataclass(frozen=True)
class Action:
    kind: str
    why: str
    mode: str | None = None
    target: str | ArtifactRef | InventoryHandle | None = None
    scope: str | None = None
    cursor_id: str | None = None
    max_bytes: int | None = None
    time_query: TimeQuery | None = None
    question: str | None = None
    answer: str | None = None
    support: tuple[ArtifactRef, ...] = ()
    gaps: tuple[str, ...] = ()

    def __post_init__(self):
        _text(self.why, 'why')
        if self.kind not in ('SEARCH', 'INSPECT', 'ASK_USER', 'HOLD', 'DECIDE'):
            raise ValueError('Unknown research action kind')
        if self.kind == 'SEARCH':
            _text(self.scope, 'scope')
            if self.mode in ('TEXT','ORIENTATION','WORKSPACE'):
                _text(self.target, 'lexical target')
                if len(self.target.encode('utf-8')) > 500 or len(self.target.split()) > 20:
                    raise ValueError('Lexical target exceeds 500 bytes/20 terms')
                if self.mode == 'ORIENTATION' and self.cursor_id is not None:
                    raise ValueError('Bounded source search has no pagination cursor; inspect offered spans')
            elif self.mode == 'RELATIONS':
                if not isinstance(self.target, ArtifactRef):
                    raise ValueError('RELATIONS target requires ArtifactRef')
            elif self.mode == 'INVENTORY':
                if not isinstance(self.target, InventoryHandle):
                    raise ValueError('INVENTORY target requires InventoryHandle')
            else:
                raise ValueError('Unknown research search mode')
        elif self.kind == 'INSPECT':
            if not isinstance(self.target, ArtifactRef) or self.mode is not None or self.scope is not None:
                raise ValueError('INSPECT requires only an exact target')
        elif self.kind == 'ASK_USER':
            _text(self.question, 'question')
        else:
            _text(self.answer, 'answer')
        allowed = {'kind', 'why'}
        if self.kind == 'SEARCH':
            allowed.update(('mode', 'target', 'scope', 'cursor_id', 'time_query'))
        elif self.kind == 'INSPECT':
            allowed.update(('target', 'cursor_id', 'time_query', 'max_bytes'))
        elif self.kind == 'ASK_USER':
            allowed.add('question')
        else:
            allowed.update(('answer', 'support', 'gaps'))
        for field in fields(self):
            if field.name not in allowed and getattr(self, field.name) not in (None, ()):
                raise ValueError('Unused internal action field: ' + field.name)
        if self.max_bytes is not None and (type(self.max_bytes) is not int or not 1<=self.max_bytes<=65536):
            raise ValueError('max_bytes must be an integer from 1 through 65536')
        if self.cursor_id is not None:
            _text(self.cursor_id, 'cursor_id')
        if self.time_query is not None and not isinstance(self.time_query, TimeQuery):
            raise ValueError('time_query requires TimeQuery')
        if not isinstance(self.support, (tuple, list)) or len(self.support) > 100 or any(not isinstance(ref, ArtifactRef) for ref in self.support):
            raise ValueError('support requires at most 100 ArtifactRefs')
        if not isinstance(self.gaps, (tuple, list)) or len(self.gaps) > 100:
            raise ValueError('gaps requires at most 100 strings')
        for gap in self.gaps:
            _text(gap, 'gap')
        object.__setattr__(self, 'support', tuple(self.support))
        object.__setattr__(self, 'gaps', tuple(self.gaps))


def action_to_wire(action: Action):
    if not isinstance(action, Action):
        raise ValueError('Action required')
    action.__post_init__()
    wire = {'kind': action.kind, 'why': action.why}
    required = {'SEARCH': ('mode', 'target', 'scope'), 'INSPECT': ('target',),
                'ASK_USER': ('question',), 'HOLD': ('answer', 'support', 'gaps'),
                'DECIDE': ('answer', 'support', 'gaps')}[action.kind]
    for key in required:
        wire[key] = encode(getattr(action, key))
    if action.kind in ('SEARCH', 'INSPECT'):
        for key in ('cursor_id', 'time_query', 'max_bytes'):
            value = getattr(action, key)
            if value is not None:
                wire[key] = encode(value)
    return wire


def action_from_dict(raw, *, internal=False):
    if not isinstance(raw, Mapping):
        raise ValueError('Action must be an object')
    if internal:
        _exact(raw, tuple(field.name for field in fields(Action) if field.name!='max_bytes'), ('max_bytes',))
        data = dict(raw)
    else:
        kind = raw.get('kind')
        per_kind = {'SEARCH': (('mode', 'target', 'scope'), ('cursor_id', 'time_query')),
                    'INSPECT': (('target',), ('cursor_id', 'time_query', 'max_bytes')),
                    'ASK_USER': (('question',), ()), 'HOLD': (('answer', 'support', 'gaps'), ()),
                    'DECIDE': (('answer', 'support', 'gaps'), ())}
        if not isinstance(kind, str) or kind not in per_kind:
            raise ValueError('Unknown research action kind')
        required, optional = per_kind[kind]
        _exact(raw, ('kind', 'why') + required, optional)
        if any(raw.get(key, 1) is None for key in optional):
            raise ValueError('Optional wire fields require a value when present')
        if kind in ('HOLD', 'DECIDE') and (not isinstance(raw['support'], list) or not isinstance(raw['gaps'], list)):
            raise ValueError('Wire support and gaps must be lists')
        data = dict(raw)
    target = data.get('target')
    if isinstance(target, Mapping):
        data['target'] = inventory_from_dict(target) if data.get('mode') == 'INVENTORY' else artifact_from_dict(target)
    if data.get('time_query') is not None:
        data['time_query'] = time_query_from_dict(data['time_query'])
    if 'support' in data:
        if not isinstance(data['support'], (tuple, list)):
            raise ValueError('support must be a list')
        data['support'] = tuple(artifact_from_dict(ref) for ref in data['support'])
    if 'gaps' in data:
        if not isinstance(data['gaps'], (tuple, list)):
            raise ValueError('gaps must be a list')
        data['gaps'] = tuple(data['gaps'])
    return Action(**data)


def decode_action(raw):
    return action_from_dict(raw, internal=True)


def parse_action(raw: bytes, *, max_bytes: int = 256 * 1024) -> Action:
    return action_from_dict(_json(raw, max_bytes=max_bytes))


@dataclass(frozen=True)
class ViewBinding:
    view_id: str
    store_kind: str
    store_id: str
    schema_version: str
    acquired_at: str
    manifest_sha256: str


@dataclass(frozen=True)
class CompletedViews:
    directory: Path
    vector_id: str
    manifest_bytes: bytes
    bindings: tuple[ViewBinding, ...]

    def __post_init__(self):
        if not isinstance(self.manifest_bytes, bytes):
            raise ValueError('Manifest custody requires exact bytes')
        if not isinstance(self.bindings, (tuple, list)) or any(not isinstance(value, ViewBinding) for value in self.bindings):
            raise ValueError('Completed views require typed ViewBindings')
        object.__setattr__(self, 'directory', Path(self.directory))
        object.__setattr__(self, 'bindings', tuple(self.bindings))


@dataclass(frozen=True)
class RunBinding:
    run_id: str
    task_id: str
    task_sha256: str
    view_vector_id: str
    policy_revision: int


@dataclass(frozen=True)
class ReadRequest:
    operation_id: str
    binding: RunBinding
    action: Action

    def __post_init__(self):
        _text(self.operation_id, 'operation_id')
        if not isinstance(self.binding, RunBinding) or not isinstance(self.action, Action):
            raise ValueError('Typed RunBinding and Action required')
        self.action.__post_init__()


@dataclass(frozen=True)
class ReadResult:
    operation_id: str
    views: tuple[ViewBinding, ...]
    status: str
    records: tuple[Mapping, ...]
    relations: tuple[Mapping, ...]
    sources: tuple[Mapping, ...]
    coverage: Mapping
    usage: Mapping
    cursor_proposal: Mapping | None

    def __post_init__(self):
        for name in ('records', 'relations', 'sources', 'coverage', 'usage', 'cursor_proposal'):
            object.__setattr__(self, name, freeze(getattr(self, name)))
        object.__setattr__(self, 'views', tuple(self.views))


@dataclass(frozen=True)
class Checkpoint:
    checkpoint_id: str
    binding: RunBinding
    state: str
    committed_step: int
    pending_operations: tuple[str, ...]
    usage: Mapping

    def __post_init__(self):
        object.__setattr__(self, 'usage', freeze(self.usage))
        object.__setattr__(self, 'pending_operations', tuple(self.pending_operations))


@dataclass(frozen=True)
class ContextPacket:
    packet_id: str
    binding: RunBinding
    input_bytes: bytes
    included_spans: tuple
    omissions: tuple

    def __post_init__(self):
        _text(self.packet_id, 'packet_id')
        if not isinstance(self.binding, RunBinding) or not isinstance(self.input_bytes, bytes):
            raise ValueError('Context requires a typed binding and exact immutable bytes')
        if (not isinstance(self.included_spans, (tuple, list))
                or any(not isinstance(value, (ArtifactRef, InventoryHandle)) for value in self.included_spans)):
            raise ValueError('Included spans require exact typed references/handles')
        if not isinstance(self.omissions, (tuple, list)):
            raise ValueError('Context omissions must be a sequence')
        object.__setattr__(self, 'included_spans', tuple(self.included_spans))
        object.__setattr__(self, 'omissions', freeze(self.omissions))


@dataclass(frozen=True)
class InvocationReceipt:
    operation_id: str
    packet_id: str
    input_sha256: str
    surface_id: str
    state: str
    reservation_no: int


@dataclass(frozen=True)
class NoteProposal:
    operation_id: str
    checkpoint_id: str
    body: str
    title: str
    references: tuple[ArtifactRef, ...]
    note_id: str | None
    expected_revision: int | None
    author: str

    def __post_init__(self):
        if not isinstance(self.references, (tuple, list)) or any(not isinstance(value, ArtifactRef) for value in self.references):
            raise ValueError('Notebook proposal requires typed exact references')
        object.__setattr__(self, 'references', tuple(self.references))


@dataclass(frozen=True)
class PublicationReceipt:
    operation_id: str
    store_id: str
    note_id: str
    revision_no: int
    content_sha256: str
    state: str


class StorageAdapter(Protocol):
    def capabilities(self) -> dict: ...
    def read(self, request: ReadRequest) -> ReadResult: ...


class RouteGuard(Protocol):
    def validate_request(self, request: ReadRequest) -> None: ...
    def authorize(self, request: ReadRequest) -> None: ...


def require_history_only(config):
    """Active prototype boundary; notebook integration is deferred."""
    if config.workspace_path is not None or config.workspace_uuid is not None or config.policy.allow_note_publication or config.policy.allow_live_pin:
        raise ValueError('WORKSPACE_EXCLUDED: active prototype requires history-only configuration')


def require_research_read_only(config):
    """Workspace evidence is explicit owner scope, never publication authority."""
    if config.policy.allow_note_publication or config.policy.allow_live_pin:
        raise ValueError('RESEARCH_READ_ONLY: note publication and live pins are excluded')
    if (config.workspace_path is None) != (config.workspace_uuid is None):
        raise ValueError('Explicit Workspace path and identity are both required')


def history_config(config):
    """Project the same read-only HISTORY authority for existing library readers."""
    from dataclasses import replace
    require_research_read_only(config)
    return replace(config,workspace_path=None,workspace_uuid=None)
