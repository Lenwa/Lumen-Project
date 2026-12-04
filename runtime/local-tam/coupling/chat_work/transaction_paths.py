"""Direct-child names for immutable transaction objects.

Drive's current host boundary creates files, not folders. Keep each governed
object directly under its already selected Pending or Reconciled parent.
"""
import hashlib
import re
from pathlib import PurePosixPath


def transition_key(handoff_id: str, transition_id: str) -> str:
    # Historical Drive scopes used content-derived IDs. Keep their lookup names;
    # local transport scopes carry safe opaque IDs and use the transition directly.
    if re.fullmatch(r'[0-9a-f]{64}', handoff_id) is None:
        if re.fullmatch(r'[A-Za-z0-9_-]{1,80}',handoff_id) is None or re.fullmatch(r'[A-Za-z0-9_-]{1,80}',transition_id) is None:
            raise ValueError('Local transaction identities must be bounded path components')
        return f'{handoff_id}-{transition_id}'
    return f"{handoff_id}-{hashlib.sha256(transition_id.encode('utf-8')).hexdigest()}"


def pending_effect_path(transactions_root: str, handoff_id: str,
                        transition_id: str, filename: str) -> str:
    root = transactions_root.rstrip("/")
    if filename == "checkpoint.json":
        name = f"checkpoint-{transition_key(handoff_id, transition_id)}.json"
    else:
        stem, dot, suffix = filename.partition(".")
        name = f"{stem}-{transition_key(handoff_id, transition_id)}{dot}{suffix}"
    return f"{root}/Pending/{name}"


def related_effect_path(checkpoint_path: str, filename: str) -> str:
    path = PurePosixPath(checkpoint_path)
    name = path.name
    if name.startswith("checkpoint-") and name.endswith(".json"):
        key = name[len("checkpoint-"):-len(".json")]
        stem, dot, suffix = filename.partition(".")
        return str(path.with_name(f"{stem}-{key}{dot}{suffix}"))
    # Read compatibility for pre-flat transaction checkpoints.
    return str(path.parent / filename)


def dispatch_attempt_path(checkpoint_path: str, attempt: int) -> str:
    path = PurePosixPath(checkpoint_path)
    name = path.name
    if name.startswith("checkpoint-") and name.endswith(".json"):
        key = name[len("checkpoint-"):-len(".json")]
        return str(path.with_name(f"dispatch-attempt-{key}-{attempt:04d}.json"))
    return str(path.parent / f"dispatch-attempt-{attempt:04d}.json")


def dispatch_attempt_prefix(checkpoint_path: str) -> str:
    path = PurePosixPath(checkpoint_path)
    name = path.name
    if name.startswith("checkpoint-") and name.endswith(".json"):
        key = name[len("checkpoint-"):-len(".json")]
        return str(path.with_name(f"dispatch-attempt-{key}-"))
    return str(path.parent / "dispatch-attempt-")


def dispatch_absence_path(checkpoint_path: str, attempt: int) -> str:
    path = PurePosixPath(checkpoint_path)
    name = path.name
    if name.startswith("checkpoint-") and name.endswith(".json"):
        key = name[len("checkpoint-"):-len(".json")]
        return str(path.with_name(f"authoritative-absence-{key}-{attempt:04d}.json"))
    return str(path.parent / f"authoritative-absence-{attempt:04d}.json")


def reconciled_checkpoint_path(transactions_root: str, handoff_id: str,
                               transition_id: str) -> str:
    return f"{transactions_root.rstrip('/')}/Reconciled/reconciled-{transition_key(handoff_id, transition_id)}.json"
