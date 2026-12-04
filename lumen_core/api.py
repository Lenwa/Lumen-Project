"""Loopback transport into durable intake; every effect goes through the TAM pipeline."""
from __future__ import annotations

from contextlib import closing
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import logging
from pathlib import Path
import re
import threading
from urllib.parse import unquote, urlsplit

from .database import check_schema, connect_database
from .intake import IntakeStore, MAX_SUBMISSION_BYTES, ReceiptConflict, validate_batch_id
from .pipeline import LocalPipeline

MAX_REQUEST_BYTES=MAX_SUBMISSION_BYTES
log=logging.getLogger('lumen.api')


def _send_json(handler,status,body):
    raw=json.dumps(body,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode('utf-8')
    try:
        handler.send_response(int(status))
        handler.send_header('Content-Type','application/json; charset=utf-8')
        handler.send_header('Content-Length',str(len(raw)))
        handler.send_header('Cache-Control','no-store')
        handler.end_headers()
        handler.wfile.write(raw)
    except (BrokenPipeError,ConnectionResetError,ConnectionAbortedError):
        log.info('Client disconnected; retained submissions can be retried with the same ID')


def public_receipt(receipt):
    return {key:value for key,value in receipt.items() if key not in {'actor','scope_id'}}


def create_api_server(database_path:Path,host='127.0.0.1',port=8765,allowed_tailscale_users=None,*,intake=None,start_worker=True,library_updater=None):
    try:
        address=ipaddress.ip_address(host)
    except ValueError:
        raise ValueError('API bind host must be a loopback IP address') from None
    if not address.is_loopback:
        raise ValueError('API server must bind to a loopback IP address')
    target=Path(database_path).resolve()
    if not target.is_file():
        raise FileNotFoundError(target)
    with closing(connect_database(target)) as db:
        issues=check_schema(db)
        if issues:
            raise RuntimeError('Database schema check failed: '+', '.join(issues))
    allowed={user.strip().casefold() for user in (allowed_tailscale_users or set()) if user.strip()}
    intake=intake or IntakeStore(target.parent/'ingress')
    pipeline=LocalPipeline(target,intake)
    stop=threading.Event()
    wake=threading.Event()
    indexer=library_updater if start_worker else None
    class Handler(BaseHTTPRequestHandler):
        server_version='LumenLocalAPI/0.2'

        def setup(self):
            super().setup()
            self.connection.settimeout(10)

        def identity(self):
            values=self.headers.get_all('Tailscale-User-Login',[])
            login=values[0].strip().casefold() if len(values)==1 else ''
            return login if login in allowed else None

        def forbidden(self):
            _send_json(self,403,{'status':'forbidden','receipt_recorded':False,'error':'Caller identity is missing or not allowed'})

        def do_POST(self):
            if urlsplit(self.path).path!='/v1/batches':
                _send_json(self,404,{'status':'not_found'})
                return
            actor=self.identity()
            if actor is None:
                self.forbidden()
                return
            batch_id=None
            try:
                ids=self.headers.get_all('X-Lumen-Batch-ID',[])
                if len(ids)!=1:
                    raise ValueError('Exactly one X-Lumen-Batch-ID header is required')
                batch_id=validate_batch_id(ids[0])
                types=self.headers.get_all('Content-Type',[])
                if len(types)!=1 or types[0].split(';',1)[0].strip().lower()!='application/json':
                    raise ValueError('Content-Type must be application/json')
                lengths=self.headers.get_all('Content-Length',[])
                if self.headers.get_all('Transfer-Encoding') or len(lengths)!=1 or re.fullmatch(r'[0-9]+',lengths[0]) is None:
                    raise ValueError('Exactly one decimal Content-Length and no Transfer-Encoding are required')
                size=int(lengths[0])
                if size>MAX_REQUEST_BYTES:
                    raise OverflowError('Request exceeds the 8 MiB limit')
                if size==0:
                    raise ValueError('Submission body must not be empty')
                raw=self.rfile.read(size)
                if len(raw)!=size:
                    raise ValueError('Request ended before all declared bytes arrived')
            except (ValueError,OverflowError,OSError) as error:
                self.close_connection=True
                _send_json(self,413 if isinstance(error,OverflowError) else 400,
                           {'status':'rejected','receipt_recorded':False,'error':str(error)})
                return
            try:
                receipt=intake.submit(batch_id,raw,actor)
            except ReceiptConflict as error:
                _send_json(self,409,{'batch_id':batch_id,'status':'conflict','receipt_recorded':False,'error':str(error)})
                return
            except Exception as error:
                log.exception('Could not acknowledge batch %s',batch_id)
                try:
                    retained=intake.get(batch_id)['actor']==actor
                except Exception:
                    retained=False
                _send_json(self,503,{'batch_id':batch_id,'status':'unacknowledged','receipt_recorded':retained,'error':type(error).__name__})
                return
            wake.set()
            code=200 if receipt['status']=='complete' else 422 if receipt['status']=='rejected' else 202
            _send_json(self,code,public_receipt(receipt))

        def do_GET(self):
            path=urlsplit(self.path).path
            if path=='/health':
                try:
                    with closing(connect_database(target)) as db:
                        issues=check_schema(db)
                        if issues:
                            raise RuntimeError('Schema mismatch')
                        mode=db.execute('PRAGMA journal_mode').fetchone()[0]
                    try:
                        pipeline.history.deployment()
                        ready=True
                    except RuntimeError:
                        ready=False
                    _send_json(self,200,{'status':'ok','journal_mode':mode,'ingress_ready':True,'processing_ready':ready,'retention_enabled':False,'pause_control_ready':True,
                        'automatic_library_updates':bool(indexer and indexer.thread.is_alive())})
                except Exception as error:
                    log.warning('Listener health check failed: %s: %s',type(error).__name__,error)
                    _send_json(self,503,{'status':'error','ingress_ready':False,'processing_ready':False})
                return
            if path.startswith('/v1/batches/'):
                actor=self.identity()
                if actor is None:
                    self.forbidden()
                    return
                try:
                    receipt=intake.get(unquote(path[len('/v1/batches/'):]))
                    if receipt['actor']!=actor:
                        raise KeyError('Owner mismatch')
                except (KeyError,ValueError):
                    _send_json(self,404,{'status':'not_found'})
                    return
                _send_json(self,200,public_receipt(receipt))
                return
            _send_json(self,404,{'status':'not_found'})

        def log_message(self,format,*args):
            log.info(format,*args)

    class Server(ThreadingHTTPServer):
        daemon_threads=True
        allow_reuse_address=True
        def server_close(self):
            stop.set()
            wake.set()
            super().server_close()
            if getattr(self,'worker',None):
                self.worker.join(timeout=2)
            if indexer is not None:
                indexer.close()

    server=Server((str(address),port),Handler)
    server.intake,server.pipeline=intake,pipeline
    server.library_updater=indexer
    def worker():
        from .pipeline_control import PipelineControl
        while not stop.is_set():
            wake.wait(30)
            wake.clear()
            if stop.is_set():
                break
            try:
                PipelineControl(Path(target).parent).recover_idle()
                while not stop.is_set():
                    receipt=pipeline.process_next()
                    if receipt is None or receipt['status'] not in {'complete','rejected'}:
                        break
                    if indexer is not None:
                        indexer.batch_completed(receipt)
            except Exception:
                log.exception('Processing owner failed; all input remains durable')
    if start_worker:
        if indexer is not None:
            indexer.start()
        server.worker=threading.Thread(target=worker,name='LumenProcessingOwner',daemon=True)
        server.worker.start()
        wake.set()
    return server
