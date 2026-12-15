"""Local-only demo authentication; server owns principals, sessions and CSRF."""
from dataclasses import dataclass
import base64
import hashlib
import hmac
import secrets
import threading
import time

from workflow_demo.contracts import Problem


def hash_password(password):
    salt=secrets.token_bytes(16)
    value=hashlib.pbkdf2_hmac('sha256',password.encode(),salt,600_000)
    return 'pbkdf2_sha256$600000$'+base64.b64encode(salt).decode()+'$'+base64.b64encode(value).decode()


def check_password(password,encoded):
    try:
        algorithm,count,salt,expected=encoded.split('$')
        if algorithm!='pbkdf2_sha256' or int(count)!=600_000:return False
        actual=hashlib.pbkdf2_hmac('sha256',password.encode(),base64.b64decode(salt),int(count))
        return hmac.compare_digest(actual,base64.b64decode(expected))
    except (ValueError,TypeError):return False


@dataclass
class Session:
    token: str
    csrf: str
    actor_id: str | None
    created: float
    seen: float


class Sessions:
    def __init__(self,clock=time.monotonic):
        self.clock=clock;self.items={};self.lock=threading.RLock();self.attempts={}

    def _clean(self):
        now=self.clock()
        for key in list(self.items):
            s=self.items[key]
            if now-s.seen>=1800 or now-s.created>=28800:del self.items[key]
        self.attempts={k:v for k,v in self.attempts.items() if now-v[0]<60}

    def create(self,actor_id=None):
        with self.lock:
            self._clean()
            if len(self.items)>=1024:raise Problem('RETRY_BUSY','Too many local sessions; try again later.',503)
            now=self.clock();s=Session(secrets.token_urlsafe(32),secrets.token_urlsafe(32),actor_id,now,now)
            self.items[s.token]=s;return s

    def get(self,token,required=False):
        with self.lock:
            self._clean();s=self.items.get(token)
            if s:s.seen=self.clock()
            if required and (not s or not s.actor_id):raise Problem('AUTH_REQUIRED','Sign in with an active demo persona.',401)
            return s

    def csrf(self,session,token):
        # compare_digest(str, str) rejects non-ASCII strings with TypeError.
        # A malformed transport token is an authorization rejection, not a 500.
        if not session or not isinstance(token,str) or not token.isascii() or not hmac.compare_digest(session.csrf,token):
            raise Problem('FORBIDDEN','The form security token is missing or expired. Refresh the page.',403)

    def remove(self,token):
        with self.lock:self.items.pop(token,None)

    def rotate(self,session,actor_id):
        with self.lock:self.remove(session.token);return self.create(actor_id)

    def throttle(self,login):
        with self.lock:
            self._clean();key=hashlib.sha256(login.lower().encode()).hexdigest();now=self.clock()
            start,count=self.attempts.get(key,(now,0))
            if count>=8:raise Problem('RETRY_BUSY','Too many login attempts. Wait a minute.',503)
            self.attempts[key]=(start,count+1)
