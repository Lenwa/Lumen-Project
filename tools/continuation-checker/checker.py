"""Independent, deterministic Lumen chat checker and read-only local waiting room."""
import argparse
import json
import os
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
import webbrowser
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from codex_reader import CodexReader
from tracker import Tracker, atomic_json, load_state, now
from instance_lock import InstanceLock

HERE = Path(__file__).resolve().parent
WORKSPACE = HERE.parent.parent
DEFAULT_RUNTIME = WORKSPACE / "runtime" / "continuation-checker"
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def enabled(runtime, workspace):
    path = Path(runtime) / "control.json"
    if not path.exists():
        return True  # Existing installations predate persistent manual stops.
    if path.is_symlink() or path.stat().st_size > 4096:
        raise ValueError("CHECKER_CONTROL_CUSTODY")
    value = load_state(path)
    if (value.get("schema") != "LUMEN-CHECKER-CONTROL-1"
            or value.get("workspace") != str(workspace)
            or type(value.get("enabled")) is not bool):
        raise ValueError("CHECKER_CONTROL_BINDING")
    return value["enabled"]


def set_enabled(runtime, workspace, value):
    enabled(runtime, workspace)  # Refuse a malformed or foreign existing control.
    atomic_json(Path(runtime) / "control.json", {
        "schema": "LUMEN-CHECKER-CONTROL-1", "workspace": str(workspace), "enabled": value})


def make_server(tracker, service):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            allowed_hosts = {"127.0.0.1:" + str(self.server.server_port),
                             "localhost:" + str(self.server.server_port)}
            if (self.headers.get("Host") not in allowed_hosts
                    or self.headers.get("Sec-Fetch-Site") == "cross-site"):
                self.send_error(403)
                return
            if self.path == "/":
                data = (HERE / "dashboard.html").read_bytes()
                mime = "text/html; charset=utf-8"
            elif self.path == "/api/status":
                data = json.dumps(tracker.snapshot() | {"service": dict(service)}, ensure_ascii=False).encode("utf-8")
                mime = "application/json; charset=utf-8"
            elif self.path == "/favicon.ico":
                self.send_response(204)
                self.end_headers()
                return
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    return server


def all_local_inventory(workspace):
    config = workspace / 'config' / 'continuity-handoffs.json'
    if not config.is_file():return False
    if str(WORKSPACE) not in sys.path:sys.path.insert(0,str(WORKSPACE))
    from lumen_core.continuity_membership import bounded, validate_policy, all_local_codex
    reg=bounded(config,65536)
    if not reg.get('enabled') or not reg.get('hub_policy'):return False
    policy=validate_policy(reg['hub_policy'],reg)
    if Path(reg['live_root']).resolve()!=workspace.resolve():raise ValueError('WATCHER_REGISTRY_ROOT')
    return all_local_codex(policy)


def scan(tracker, args):
    try:
        with CodexReader(args.workspace, args.runtime / "reader", args.codex,
                         all_local=all_local_inventory(args.workspace)) as reader:
            report = tracker.scan(reader)
    except Exception as error:
        # Startup/connection failures must also become visible without losing coverage.
        message = str(error)
        class FailedReader:
            def list_threads(self):
                raise RuntimeError(message)
        report = tracker.scan(FailedReader())
    # Optional native observation is independent from completion detection. It
    # must not acknowledge this queue or turn its own error into a failed scan.
    return dict(report,packet_delivery=verify_packet_delivery(tracker,args))


def verify_packet_delivery(tracker, args):
    config = args.workspace / 'config' / 'continuity-handoffs.json'
    if not config.is_file():return {'status':'NOT_CONFIGURED'}
    try:
        import importlib.util
        if str(WORKSPACE) not in sys.path:sys.path.insert(0,str(WORKSPACE))
        from lumen_core.continuity_membership import bounded
        path = WORKSPACE / 'tools' / 'continuity-handoffs' / 'delivery_coverage.py'
        spec = importlib.util.spec_from_file_location('checker_delivery_coverage', path)
        module = importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        return module.tick(bounded(config,65536),tracker.snapshot())
    except Exception as error:
        return {'status':'INSPECTION_UNAVAILABLE','reason':type(error).__name__}


def current_service(runtime):
    try:
        connection = load_state(runtime / "connection.json")
        port = connection["port"]
        if not isinstance(port, int) or not 1 <= port <= 65535:
            return None
        address = "http://127.0.0.1:" + str(port)
        with OPENER.open(address + "/api/status", timeout=2) as response:
            status = json.load(response)
        if status["service"]["instance"] == connection["instance"]:
            return address, status
    except (OSError, ValueError, KeyError):
        pass
    return None


def serve(args):
    with InstanceLock(args.runtime / "worker.lock"):
        if not enabled(args.runtime, args.workspace):
            return
        tracker = Tracker(args.runtime / "state.json", str(args.workspace))
        service = {"instance": str(uuid.uuid4()), "pid": os.getpid(), "started_at": now(),
                   "interval_seconds": args.interval, "scanning": False,
                   "next_scan_at": None, "error": None}
        server = make_server(tracker, service)
        web_thread = threading.Thread(target=server.serve_forever, daemon=True)
        web_thread.start()
        connection = args.runtime / "connection.json"
        stop_file = args.runtime / "stop-request.json"
        atomic_json(connection, {"instance": service["instance"], "pid": os.getpid(),
                                 "port": server.server_port})
        try:
            while True:
                if not enabled(args.runtime, args.workspace):
                    return
                service.update(scanning=True, next_scan_at=None)
                try:
                    report = scan(tracker, args)
                    service['packet_delivery'] = report.get('packet_delivery')
                    service["error"] = None
                except Exception as error:
                    service["error"] = "Could not save scan: " + str(error)
                service["scanning"] = False
                deadline = time.monotonic() + args.interval
                service["next_scan_at"] = (datetime.now(timezone.utc) + timedelta(seconds=args.interval)).isoformat()
                while time.monotonic() < deadline:
                    if not enabled(args.runtime, args.workspace):
                        return
                    if stop_file.exists():
                        request = load_state(stop_file)
                        if request.get("instance") == service["instance"]:
                            return
                    time.sleep(min(0.5, max(0, deadline - time.monotonic())))
        finally:
            server.shutdown()
            server.server_close()
            web_thread.join(timeout=3)
            if connection.exists() and load_state(connection).get("instance") == service["instance"]:
                connection.unlink()
            if stop_file.exists() and load_state(stop_file).get("instance") == service["instance"]:
                stop_file.unlink()


def launch(args):
    if getattr(args, "automatic", False):
        if not enabled(args.runtime, args.workspace):
            raise RuntimeError("Watcher is manually stopped")
    else:
        # Validate the queue before changing manual intent. Neither operation
        # creates a new queue or advances its checkpoint.
        Tracker(args.runtime / "state.json", str(args.workspace))
        set_enabled(args.runtime, args.workspace, True)
    running = current_service(args.runtime)
    if running:
        if running[1]["workspace"] != str(args.workspace):
            raise ValueError("The runtime belongs to a different workspace")
        return running[0]
    # Fail safely before detaching if the saved state is malformed or scope differs.
    Tracker(args.runtime / "state.json", str(args.workspace))
    args.runtime.mkdir(parents=True, exist_ok=True)
    executable = Path(sys.executable)
    if os.name == "nt" and executable.with_name("pythonw.exe").is_file():
        executable = executable.with_name("pythonw.exe")
    command = [str(executable), "-B", str(HERE / "checker.py"), "serve", "--runtime", str(args.runtime),
               "--workspace", str(args.workspace), "--interval", str(args.interval)]
    if args.codex:
        command.extend(["--codex", args.codex])
    with (args.runtime / "worker.log").open("ab") as log:
        process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                   cwd=HERE, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                                   start_new_session=os.name != "nt")
    for _ in range(60):
        running = current_service(args.runtime)
        if running:
            return running[0]
        if process.poll() is not None:
            raise RuntimeError("Checker did not start; inspect " + str(args.runtime / "worker.log"))
        time.sleep(0.5)
    raise RuntimeError("Startup confirmation timed out; inspect worker.log before retrying")


def stop(args):
    # Persist intent before observing/signalling a process. A late automatic
    # launch sees this in serve(), even if its preflight raced this stop.
    set_enabled(args.runtime, args.workspace, False)
    running = current_service(args.runtime)
    if not running:
        print("No responsive checker found. No process was killed and saved work is unchanged.")
        return
    atomic_json(args.runtime / "stop-request.json", {"instance": running[1]["service"]["instance"]})
    for _ in range(80):
        if not (args.runtime / "connection.json").exists():
            print("Checker stopped. Saved queue and checkpoints retained.")
            return
        time.sleep(0.5)
    raise RuntimeError("Stop is queued; the worker will finish its current read before exiting")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["start", "serve", "once", "status", "stop", "open"])
    parser.add_argument("--runtime", type=Path, default=DEFAULT_RUNTIME)
    parser.add_argument("--workspace", type=Path, default=WORKSPACE)
    parser.add_argument("--interval", type=int, default=120)
    parser.add_argument("--codex")
    parser.add_argument("--automatic", action="store_true", help="Respect persistent manual stop; never enable the watcher")
    args = parser.parse_args()
    args.runtime = args.runtime.resolve()
    args.workspace = args.workspace.resolve()
    if args.interval < 10:
        parser.error("--interval must be at least 10 seconds")
    if args.command == "serve":
        serve(args)
    elif args.command == "once":
        with InstanceLock(args.runtime / "worker.lock"):
            tracker = Tracker(args.runtime / "state.json", str(args.workspace))
            report = scan(tracker, args)
            print(json.dumps(report, indent=2))
            return 1 if report["errors"] else 0
    elif args.command in {"start", "open"}:
        address = launch(args)
        print(address + "/")
        if args.command == "open":
            webbrowser.open(address + "/")
    elif args.command == "stop":
        stop(args)
    else:
        running = current_service(args.runtime)
        if running:
            print(json.dumps({"url": running[0], **running[1]}, indent=2, ensure_ascii=False))
        else:
            print("Checker is not responding. Saved queue: " + str(args.runtime / "state.json"))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, ValueError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)
