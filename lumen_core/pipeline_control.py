"""Durable owner-controlled admission pause; current work finishes normally."""
import json
from pathlib import Path
from .durable_files import publish_bytes
from .processing_lock import ProcessingLock, ProcessingBusy
from .intake import strict_json


class PipelineControl:
    def __init__(self,data):
        self.data=Path(data)
        self.path=self.data/'pipeline-control.json'
        self.lock=self.data/'pipeline-control.lock'

    def _read(self):
        if not self.path.exists():
            return {'schema':'LUMEN-PIPELINE-CONTROL-1','paused':False,'active_batch':None}
        try:
            value=strict_json(self.path.read_bytes())
            if (set(value)!={'schema','paused','active_batch'} or value['schema']!='LUMEN-PIPELINE-CONTROL-1'
                or type(value['paused']) is not bool or
                (value['active_batch'] is not None and not isinstance(value['active_batch'],str))):
                raise ValueError('Invalid admission control state')
            return value
        except (TypeError,KeyError,json.JSONDecodeError) as error:
            raise ValueError('Invalid admission control state') from error

    def _write(self,value):
        publish_bytes(self.path,(json.dumps(value)+'\n').encode(),replace=True)

    def status(self):
        value=self._read()
        state=('pausing' if value['active_batch'] else 'paused') if value['paused'] else 'running'
        text={'pausing':'Admissions: pausing — finishing current batch',
              'paused':'Admissions: paused','running':'Admissions: running'}[state]
        return {**value,'state':state,'text':text}

    def set_paused(self,paused):
        if type(paused) is not bool:raise ValueError('Pause must be a boolean')
        with ProcessingLock(self.lock):
            value=self._read();value['paused']=paused;self._write(value)
        return self.status()

    def begin(self,batch):
        with ProcessingLock(self.lock):
            value=self._read()
            if value['paused']:return False
            value['active_batch']=batch;self._write(value)
        return True

    def finish(self,batch):
        with ProcessingLock(self.lock):
            value=self._read()
            if value['active_batch']==batch:
                value['active_batch']=None;self._write(value)

    def recover_idle(self):
        # Only clear a crashed worker's marker when no processing owner exists.
        try:
            with ProcessingLock(self.data/'processing.lock'),ProcessingLock(self.lock):
                value=self._read()
                if value['active_batch'] is not None:
                    value['active_batch']=None;self._write(value)
        except ProcessingBusy:
            pass
