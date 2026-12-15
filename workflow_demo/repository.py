"""Connections refuse foreign hosts/databases before touching a socket."""
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re

import psycopg
from psycopg.rows import dict_row

from workflow_demo.contracts import Problem, uuid

ROOT=Path(__file__).resolve().parents[1]
PROJECT='chicago311-synthetic-workflow-v1'
SCHEMA_VERSION=1
POLICY_VERSION='2026-12-05-r1-r3'


class ClosingConnection(psycopg.Connection):
    """Also close when a deferred constraint raises at COMMIT (psycopg 3.2.10)."""
    def __exit__(self,*args):
        try:return super().__exit__(*args)
        finally:self.close()


def allowed_database(name):
    return bool(name=='service_ops_workflow' or re.fullmatch(r'service_ops_workflow_(test|restore)_[a-f0-9]{8,32}',name or ''))


@dataclass(frozen=True)
class Settings:
    database: str
    user: str
    password: str
    environment_id: str
    host: str='127.0.0.1'
    port: int=5542

    def __post_init__(self):
        if self.host!='127.0.0.1' or self.port!=5542 or not allowed_database(self.database):
            raise ValueError('Workflow settings allow only the isolated Chicago workflow database on 127.0.0.1:5542.')
        if self.user!='chicago311_workflow_runtime' or not self.password:
            raise ValueError('Dedicated workflow runtime credentials are required.')
        uuid(self.environment_id,'environment_id')

    @classmethod
    def load(cls,path=ROOT/'.workflow.env'):
        values={}
        for line in Path(path).read_text(encoding='utf-8').splitlines():
            if line.strip() and not line.lstrip().startswith('#'):
                k,v=line.split('=',1);values[k]=v.strip()
        return cls(database=values['WORKFLOW_DATABASE'],user=values['WORKFLOW_USER'],password=values['WORKFLOW_PASSWORD'],
                   environment_id=values['WORKFLOW_ENVIRONMENT_ID'],host=values['WORKFLOW_HOST'],port=int(values['WORKFLOW_PORT']))

    def connect(self):
        return ClosingConnection.connect(host=self.host,port=self.port,dbname=self.database,user=self.user,password=self.password,
            connect_timeout=5,row_factory=dict_row,application_name='chicago311-synthetic-workflow',options='-c timezone=UTC -c statement_timeout=15000 -c lock_timeout=5000')


def identity(conn,settings):
    actual=conn.execute('SELECT current_database() AS name').fetchone()['name']
    if actual!=settings.database:raise ValueError('Actual database differs from configured workflow database.')
    rows=conn.execute('SELECT project_key,environment_id,schema_version,policy_version FROM workflow.project_identity').fetchall()
    if len(rows)!=1 or rows[0]!=dict(project_key=PROJECT,environment_id=settings.environment_id,schema_version=SCHEMA_VERSION,policy_version=POLICY_VERSION):
        raise ValueError('Workflow project/environment/schema identity mismatch.')


def lock_key(environment,namespace,value=''):
    return int.from_bytes(hashlib.sha256(f'{PROJECT}|{environment}|{namespace}|{value}'.encode()).digest()[:8],'big',signed=True)


def lock(conn,environment,namespace,value='',shared=False):
    function='pg_advisory_xact_lock_shared' if shared else 'pg_advisory_xact_lock'
    conn.execute(f'SELECT {function}(%s)',(lock_key(environment,namespace,value),))


def actor(conn,user_id,locked=True):
    query='SELECT * FROM workflow.lock_user(%s)' if locked else 'SELECT user_id,role,active,login_name FROM workflow.demo_users WHERE user_id=%s'
    row=conn.execute(query,(user_id,)).fetchone()
    if not row or not row['active']:raise Problem('AUTH_REQUIRED','An active local demo login is required.',401)
    return row


def plain(value):
    if isinstance(value,datetime):return value.isoformat()
    if isinstance(value,dict):return {k:plain(v) for k,v in value.items()}
    if isinstance(value,list):return [plain(v) for v in value]
    return value


def consistent_read(settings):
    conn=settings.connect()
    try:
        conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        identity(conn,settings)
    except BaseException:
        conn.close();raise
    return conn
