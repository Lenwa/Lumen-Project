"""Durable metadata queue. A scan checkpoint is never a note-writing receipt."""
import copy
import json
import os
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path


def now():
    return datetime.now(timezone.utc).isoformat()


def load_state(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def atomic_json(path, value, *, compact=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            options = {'sort_keys':True, 'separators':(',', ':'), 'allow_nan':False} if compact else {'indent':2}
            json.dump(value, stream, ensure_ascii=False, **options)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        # An otherwise valid Windows reader can briefly omit FILE_SHARE_DELETE.
        # Retry the same prepared file; never regenerate or partially write state.
        delays=(0,.025,.05,.1,.2,.25)
        for attempt,delay in enumerate(delays):
            if delay:time.sleep(delay)
            try:
                os.replace(temporary,path)
                break
            except PermissionError as error:
                if getattr(error,'winerror',None) not in (5,32,33) or attempt==len(delays)-1:raise
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def metadata(turn):
    if not isinstance(turn.get("id"), str) or not turn["id"] or not isinstance(turn.get("status"), str):
        raise ValueError("Invalid turn metadata; coverage was not advanced")
    return {key: turn.get(key) for key in ("id", "status", "startedAt", "completedAt")}


class Tracker:
    def __init__(self, path, workspace):
        self.path = Path(path)
        self.lock = threading.Lock()
        if self.path.exists():
            self.state = load_state(self.path)
            if (self.state.get("version") != 1 or self.state.get("workspace") != workspace
                    or not isinstance(self.state.get("threads"), dict)):
                raise ValueError("State version or workspace mismatch; existing state was left intact")
        else:
            self.state = {"version": 1, "workspace": workspace, "created_at": now(),
                          "threads": {}, "scan": {}, "last_success_at": None}

    def snapshot(self):
        with self.lock:
            return copy.deepcopy(self.state)

    def scan(self, reader):
        state = self.snapshot()
        report = {"started_at": now(), "finished_at": None, "read": 0, "skipped": 0,
                  "enrolled": 0, "added": 0, "errors": 0, "error": None}
        try:
            inventory = reader.list_threads()
            ids = [item["id"] for item in inventory]
            if len(ids) != len(set(ids)):
                raise ValueError("Duplicate chat IDs in inventory; retrying next scan")
            for identity, chat in state["threads"].items():
                chat["in_scope"] = identity in ids
            for item in inventory:
                identity = item["id"]
                chat = state["threads"].setdefault(identity, {
                    "id": identity, "anchor": None, "baseline_at": None,
                    "waiting": [], "pending": [], "checked_updated_at": None,
                    "checked_at": None, "error": None,
                })
                chat.update(title=item.get("name") or "Untitled chat", in_scope=True,
                            observed_updated_at=item.get("updatedAt"))
                # An empty or unconfirmed chat cannot be declared unchanged solely by timestamp.
                if (chat["baseline_at"] and chat["anchor"] and not chat["pending"] and not chat["error"]
                        and chat.get("timestamp_settled", False)
                        and item.get("updatedAt") is not None
                        and chat["checked_updated_at"] == item["updatedAt"]):
                    report["skipped"] += 1
                    continue
                report["read"] += 1
                try:
                    read_started = time.time()
                    rows = [metadata(row) for row in reader.turns_since(
                        identity, chat["anchor"], enrolling=not bool(chat["baseline_at"]))]
                    completed = [row for row in rows if row["status"] == "completed"]
                    if not chat["baseline_at"]:
                        chat["baseline_at"] = now()
                        report["enrolled"] += 1
                    else:
                        known = {row["id"] for row in chat["waiting"]}
                        for row in reversed(completed):
                            if row["id"] not in known:
                                chat["waiting"].append(row | {"detected_at": now()})
                                known.add(row["id"])
                                report["added"] += 1
                    if completed:
                        chat["anchor"] = completed[0]["id"]
                    # Older interrupted turns behind a newer completed turn are historical.
                    # All unconfirmed turns newer than the latest completion remain eligible.
                    pending = []
                    for row in rows:
                        if row["status"] == "completed":
                            break
                        pending.append(row)
                    chat.update(pending=pending, error=None, checked_at=now(),
                                checked_updated_at=item.get("updatedAt"),
                                timestamp_settled=isinstance(item.get("updatedAt"), (int, float))
                                and read_started >= item["updatedAt"] + 2)
                except Exception as error:
                    chat["error"] = str(error)
                    report["errors"] += 1
            if not report["errors"]:
                state["last_success_at"] = now()
        except Exception as error:
            report["error"] = str(error)
            report["errors"] += 1
        report["finished_at"] = now()
        state["scan"] = report
        # Commit to disk before publishing the matching in-memory checkpoint.
        atomic_json(self.path, state)
        with self.lock:
            self.state = state
        return report
