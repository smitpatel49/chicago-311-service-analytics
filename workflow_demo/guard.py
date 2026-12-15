"""Cross-process local server/maintenance exclusion; never deletes lock targets."""
from contextlib import contextmanager
from functools import wraps
import os
from workflow_demo.repository import ROOT


@contextmanager
def exclusive_local_run():
    path=ROOT/'artifacts/private/workflow-server.lock';path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('a+b') as handle:
        handle.seek(0,2)
        if handle.tell()==0:handle.write(b'0');handle.flush()
        handle.seek(0)
        try:
            if os.name=='nt':
                import msvcrt
                msvcrt.locking(handle.fileno(),msvcrt.LK_NBLCK,1)
            else:
                import fcntl
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except OSError as exc:raise ValueError('Stop the local workflow server before maintenance; another server or maintenance run is active.') from exc
        try:yield
        finally:
            handle.seek(0)
            if os.name=='nt':msvcrt.locking(handle.fileno(),msvcrt.LK_UNLCK,1)
            else:fcntl.flock(handle,fcntl.LOCK_UN)


def offline(function):
    @wraps(function)
    def guarded(*args,**kwargs):
        with exclusive_local_run():return function(*args,**kwargs)
    return guarded
