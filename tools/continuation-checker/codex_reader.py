"""Read-only Codex app-server client: no turn generation, transcript items or writes."""
import json
import os
import queue
import shutil
import subprocess
import threading
import time
from pathlib import Path

ALLOWED_METHODS = frozenset({"initialize", "thread/list", "thread/turns/list"})
CONTROLS = {"features.hooks": False, "features.memories": False,
            "features.apps": False, "features.plugins": False,
            "features.multi_agent": False, "features.shell_tool": False,
            "features.skip_host_skill_discovery": True}


def find_codex(explicit=None):
    if explicit:
        path = Path(explicit)
        if not path.is_file():
            raise FileNotFoundError("Configured Codex executable is missing: " + str(path))
        return str(path)
    # Desktop updates install a new versioned binary. Resolve afresh on each scan.
    directory = Path(os.environ.get("LOCALAPPDATA", "")) / "OpenAI" / "Codex" / "bin"
    candidates = list(directory.glob("*/codex.exe"))
    if candidates:
        return str(max(candidates, key=lambda path: path.stat().st_mtime_ns))
    executable = shutil.which("codex")
    if executable:
        return executable
    raise FileNotFoundError("Codex executable was not found; supply --codex")


class CodexReader:
    def __init__(self, workspace, runtime, executable=None, timeout=30, *, all_local=False):
        self.workspace = str(Path(workspace).resolve())
        self.runtime = Path(runtime)
        self.executable = executable
        self.timeout = timeout
        self.all_local = all_local
        self.process = None
        self.events = queue.Queue()
        self.sequence = 0

    def __enter__(self):
        self.runtime.mkdir(parents=True, exist_ok=True)
        arguments = [find_codex(self.executable)]
        for key, value in CONTROLS.items():
            arguments.extend(["-c", key + "=" + json.dumps(value)])
        arguments.extend(["app-server", "--listen", "stdio://"])
        self.process = subprocess.Popen(arguments, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.DEVNULL, text=True, encoding="utf-8",
                                        bufsize=1, cwd=self.runtime,
                                        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        self.reader_thread = threading.Thread(target=self._read, daemon=True)
        self.reader_thread.start()
        try:
            self.rpc("initialize", {"clientInfo": {"name": "lumen_continuation_checker",
                     "title": "Lumen continuation checker", "version": "1.0"},
                     "capabilities": {"experimentalApi": True}})
            self._send({"method": "initialized"})
            return self
        except BaseException:
            self.close()
            raise

    def _read(self):
        try:
            for line in self.process.stdout:
                try:
                    self.events.put(json.loads(line))
                except ValueError:
                    continue
        finally:
            self.events.put(None)

    def _send(self, message):
        if self.process.poll() is not None:
            raise RuntimeError("Codex reader is no longer running")
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def rpc(self, method, params):
        if method not in ALLOWED_METHODS:
            raise ValueError("Checker forbids API method: " + method)
        self.sequence += 1
        identity = self.sequence
        self._send({"id": identity, "method": method, "params": params})
        deadline = time.monotonic() + self.timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Codex read timed out: " + method)
            try:
                message = self.events.get(timeout=remaining)
            except queue.Empty:
                raise TimeoutError("Codex read timed out: " + method) from None
            if message is None:
                raise RuntimeError("Codex reader closed during " + method)
            if "method" in message and "id" in message:
                self._send({"id": message["id"], "error": {"code": -32601,
                            "message": "Checker accepts no tool or approval requests"}})
                raise RuntimeError("Unexpected server request; scan stopped")
            if message.get("id") == identity:
                if "error" in message:
                    raise RuntimeError("Codex read failed: " + str(message["error"]))
                return message["result"]

    def _pages(self, method, params):
        cursor = None
        seen = set()
        for _ in range(200):
            request = dict(params)
            if cursor is not None:
                request["cursor"] = cursor
            page = self.rpc(method, request)
            if not isinstance(page.get("data"), list):
                raise ValueError("Codex returned invalid metadata page")
            yield page["data"]
            cursor = page.get("nextCursor")
            if not cursor:
                return
            if cursor in seen:
                raise RuntimeError("Codex repeated a pagination cursor; coverage was not advanced")
            seen.add(cursor)
        raise RuntimeError("Codex pagination limit exceeded; coverage was not advanced")

    def list_threads(self):
        rows = []
        params = {"limit": 100, "archived": False,
                  "sortKey": "updated_at", "sortDirection": "desc", "useStateDbOnly": True,
                  "sourceKinds": ["vscode", "cli", "appServer"]}
        if not self.all_local:params['cwd']=self.workspace
        for page in self._pages("thread/list", params):
            for row in page:
                # Validate scope independently of the server filter; do not store previews.
                if self.all_local:
                    if (not isinstance(row.get('cwd'),str) or not Path(row['cwd']).is_absolute()
                            or row.get('source') not in ('vscode','cli','appServer')
                            or row.get('parentThreadId') or row.get('parent_thread_id')):continue
                elif os.path.normcase(os.path.abspath(row.get("cwd", ""))) != os.path.normcase(self.workspace):
                    continue
                rows.append({key: row.get(key) for key in ("id", "name", "updatedAt")})
        return rows

    def turns_since(self, identity, anchor, enrolling=False):
        rows = []
        params = {"threadId": identity, "limit": 50, "sortDirection": "desc", "itemsView": "notLoaded"}
        for page in self._pages("thread/turns/list", params):
            for row in page:
                if row.get("items"):
                    raise RuntimeError("Codex returned transcript items despite metadata-only request")
                if row["id"] == anchor:
                    return rows
                rows.append(row)
                # Enrollment only needs the latest completion and any newer unfinished turns.
                if enrolling and row["status"] == "completed":
                    return rows
        if anchor is not None:
            raise RuntimeError("Prior completed turn missing; queue and coverage were preserved")
        return rows

    def close(self):
        if self.process:
            try:
                self.process.stdin.close()
            except OSError:
                pass
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                self.process.wait(timeout=5)
            self.reader_thread.join(timeout=2)
            self.process.stdout.close()
            self.process = None

    def __exit__(self, *_):
        self.close()
