"""Explicit local provisioning and encrypted recovery; no reset or database drop."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import secrets
from uuid import uuid4

from cryptography.fernet import Fernet
import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from service_operations.database import settings as analytics_settings
from workflow_demo.auth import hash_password
from workflow_demo.guard import offline
from workflow_demo.repository import ROOT,PROJECT,SCHEMA_VERSION,POLICY_VERSION,Settings,ClosingConnection,allowed_database,identity,lock

OWNER='chicago311_workflow_owner'
RUNTIME='chicago311_workflow_runtime'
TABLES=('project_identity','demo_users','demo_cases','demo_events','demo_operations')


def admin_connection(database='service_ops',autocommit=False):
    if database not in ('service_ops','postgres') and not allowed_database(database):raise ValueError('Foreign admin database refused before connect.')
    cfg=analytics_settings();cfg.update(dbname=database,application_name='chicago311-workflow-maintenance')
    conn=ClosingConnection.connect(**cfg,autocommit=autocommit,row_factory=dict_row)
    try:
        if database=='service_ops':
            rows=conn.execute('SELECT project_name,schema_version FROM audit.project_identity').fetchall()
            if rows!=[dict(project_name='chicago-311',schema_version=1)]:raise ValueError('Chicago analytical project identity not verified.')
    except BaseException:
        conn.close();raise
    return conn


def provision(database='service_ops_workflow',env_path=None):
    if not allowed_database(database):raise ValueError('Only explicitly named workflow databases may be provisioned.')
    env_path=Path(env_path or ROOT/'.workflow.env')
    if env_path.exists():
        settings=Settings.load(env_path)
        if settings.database!=database:raise ValueError('Existing workflow settings refer to another target; never overwrite.')
    else:
        existing=ROOT/'.workflow.env'
        password=Settings.load(existing).password if existing.exists() else secrets.token_urlsafe(36)
        settings=Settings(database,RUNTIME,password,str(uuid4()))
        # Private connection settings are written once, before provisioning, for safe retry.
        env_path.parent.mkdir(parents=True,exist_ok=True)
        with env_path.open('x',encoding='utf-8') as f:
            f.write('WORKFLOW_HOST=127.0.0.1\nWORKFLOW_PORT=5542\nWORKFLOW_DATABASE='+database+
                    '\nWORKFLOW_USER='+RUNTIME+'\nWORKFLOW_PASSWORD='+settings.password+
                    '\nWORKFLOW_ENVIRONMENT_ID='+settings.environment_id+'\n')
    with admin_connection() as check:
        marker=check.execute('SELECT system_identifier::text FROM pg_control_system()').fetchone()['system_identifier']
    with admin_connection('postgres',autocommit=True) as conn:
        # On repeated provision, reuse the existing runtime password, never rotate it implicitly.
        role=conn.execute('SELECT rolname,rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls FROM pg_roles WHERE rolname=%s',(RUNTIME,)).fetchone()
        if not role:
            conn.execute(sql.SQL('CREATE ROLE {} LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD {}').format(sql.Identifier(RUNTIME),sql.Literal(settings.password)))
        elif any(role[k] for k in ('rolsuper','rolcreatedb','rolcreaterole','rolreplication','rolbypassrls')):
            raise ValueError('Existing runtime role has unsafe privileges; no changes made to it.')
        if not conn.execute('SELECT 1 FROM pg_roles WHERE rolname=%s',(OWNER,)).fetchone():
            conn.execute(sql.SQL('CREATE ROLE {} NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS').format(sql.Identifier(OWNER)))
        found=conn.execute('SELECT pg_get_userbyid(datdba) AS owner FROM pg_database WHERE datname=%s',(database,)).fetchone()
        if found and found['owner']!=OWNER:raise ValueError('Existing target is not owned by the isolated workflow owner.')
        if not found:conn.execute(sql.SQL('CREATE DATABASE {} OWNER {} TEMPLATE template0').format(sql.Identifier(database),sql.Identifier(OWNER)))
    with admin_connection(database) as conn:
        if conn.execute("SELECT to_regclass('workflow.project_identity') AS t").fetchone()['t']:
            identity(conn,settings)
        else:
            n=conn.execute("SELECT count(*) AS n FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%' AND c.relkind IN ('r','v','m','f','p')").fetchone()['n']
            if n:raise ValueError('Refusing to adopt a nonempty target without matching workflow identity.')
            conn.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(OWNER)))
            conn.execute((ROOT/'sql/workflow_demo/001_workflow.sql').read_text())
            conn.execute('INSERT INTO workflow.project_identity VALUES(true,%s,%s,%s,%s)',(PROJECT,settings.environment_id,SCHEMA_VERSION,POLICY_VERSION))
        # Initial development database predates deferred parent restoration; migrate only a verified workflow schema.
        parent=conn.execute("SELECT condeferrable FROM pg_constraint WHERE conrelid='workflow.demo_cases'::regclass AND conname='demo_cases_parent_case_id_fkey'").fetchone()
        if parent and not parent['condeferrable']:
            conn.execute('ALTER TABLE workflow.demo_cases ALTER CONSTRAINT demo_cases_parent_case_id_fkey DEFERRABLE INITIALLY DEFERRED')
        conn.execute(sql.SQL('SET ROLE {}').format(sql.Identifier(OWNER)))
        conn.execute((ROOT/'sql/workflow_demo/002_locked_user.sql').read_text())
    with admin_connection('postgres',autocommit=True) as conn:
        # Restrict only the verified workflow database; never alter analytical database ACLs.
        conn.execute(sql.SQL('REVOKE ALL ON DATABASE {} FROM PUBLIC').format(sql.Identifier(database)))
        conn.execute(sql.SQL('GRANT CONNECT ON DATABASE {} TO {}').format(sql.Identifier(database),sql.Identifier(RUNTIME)))
    with settings.connect() as conn:identity(conn,settings)
    return settings,marker


def create_personas(settings,credentials_path):
    path=Path(credentials_path)
    path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():return json.loads(path.read_text())
    accounts=[]
    with admin_connection(settings.database) as conn:
        identity(conn,settings)
        if conn.execute('SELECT count(*) AS n FROM workflow.demo_users').fetchone()['n']:
            raise ValueError('Personas already exist; refusing to overwrite their identities or passwords.')
        for login,role in [('triage','Triage Analyst'),('lead','Queue Lead'),('worker1','Worker'),('worker2','Worker'),('verifier','Verifier'),('steward','Data Steward')]:
            user='DEMO-USER-'+str(uuid4());password=secrets.token_urlsafe(18)
            conn.execute('INSERT INTO workflow.demo_users VALUES(%s,%s,%s,%s,%s,true)',(user,settings.environment_id,login,hash_password(password),role))
            accounts.append(dict(login=login,role=role,user_id=user,password=password))
        # A failed credential write rolls back persona inserts rather than losing generated logins.
        with path.open('x',encoding='utf-8') as f:json.dump(accounts,f,indent=2)
    return accounts


def private_path(path):
    path=Path(path).resolve()
    if not path.is_relative_to((ROOT/'artifacts/private').resolve()):raise ValueError('Backup, keys and recovery settings must stay in private project artifacts.')
    return path


@offline
def backup(settings,destination,key_path):
    """One transaction-consistent, authenticated encrypted original-synthetic snapshot."""
    destination,key_path=private_path(destination),private_path(key_path)
    if destination.exists() or key_path.exists():raise ValueError('Use new backup and key paths; never overwrite.')
    # Exclusive generation lock excludes command transactions while the snapshot is read.
    with settings.connect() as conn:
        identity(conn,settings);lock(conn,settings.environment_id,'environment')
        data={table:conn.execute(sql.SQL('SELECT * FROM workflow.{} ORDER BY 1').format(sql.Identifier(table))).fetchall() for table in TABLES}
    from workflow_demo.repository import plain
    data=plain(data)
    packed=json.dumps(data,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
    content=dict(project=PROJECT,environment_id=settings.environment_id,created_at=datetime.now(timezone.utc).isoformat(),
        data_sha256=hashlib.sha256(packed).hexdigest(),row_counts={k:len(v) for k,v in data.items()},data=data)
    key=Fernet.generate_key();ciphertext=Fernet(key).encrypt(json.dumps(content,ensure_ascii=False).encode())
    destination.parent.mkdir(parents=True,exist_ok=True);key_path.parent.mkdir(parents=True,exist_ok=True)
    with key_path.open('xb') as f:f.write(key)
    with destination.open('xb') as f:f.write(ciphertext)
    manifest={k:v for k,v in content.items() if k!='data'};manifest['ciphertext_sha256']=hashlib.sha256(ciphertext).hexdigest()
    manifest['dependency_lock_sha256']=hashlib.sha256((ROOT/'requirements-workflow-lock.txt').read_bytes()).hexdigest()
    manifest['policy_version']=POLICY_VERSION;manifest['schema_version']=SCHEMA_VERSION
    manifest['seed_version']='original-synthetic-v1'
    destination.with_suffix(destination.suffix+'.manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    return manifest


@offline
def restore(source,key_path,database,env_path):
    """Restore only to a fresh empty named recovery database. Never overwrite/drop."""
    if not database.startswith('service_ops_workflow_restore_') or not allowed_database(database):raise ValueError('Only a fresh workflow recovery database is permitted.')
    with admin_connection('postgres',autocommit=True) as conn:
        if conn.execute('SELECT 1 FROM pg_database WHERE datname=%s',(database,)).fetchone():raise ValueError('Restore target already exists; refused before any changes.')
    source=private_path(source);key_path=private_path(key_path);env_path=private_path(env_path)
    manifest=json.loads(source.with_suffix(source.suffix+'.manifest.json').read_text())
    encrypted=source.read_bytes()
    if hashlib.sha256(encrypted).hexdigest()!=manifest['ciphertext_sha256']:raise ValueError('Backup ciphertext differs from manifest.')
    content=json.loads(Fernet(Path(key_path).read_bytes()).decrypt(encrypted))
    packed=json.dumps(content['data'],sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
    if (content['project']!=PROJECT or hashlib.sha256(packed).hexdigest()!=content['data_sha256'] or
            content['data_sha256']!=manifest['data_sha256'] or {k:len(v) for k,v in content['data'].items()}!=content['row_counts']):raise ValueError('Backup identity/hash/count mismatch.')
    # Reuse runtime role credential from the main private environment; no secret is embedded in backup manifest.
    original=Settings.load()
    target=Settings(database,RUNTIME,original.password,content['environment_id'])
    path=Path(env_path)
    if path.exists():raise ValueError('Recovery settings path already exists.')
    path.write_text('WORKFLOW_HOST=127.0.0.1\nWORKFLOW_PORT=5542\nWORKFLOW_DATABASE='+database+'\nWORKFLOW_USER='+RUNTIME+'\nWORKFLOW_PASSWORD='+target.password+'\nWORKFLOW_ENVIRONMENT_ID='+target.environment_id+'\n')
    provision(database,path)
    with admin_connection(database) as conn:
        identity(conn,target)
        for table in TABLES[1:]:
            for row in content['data'][table]:
                keys=tuple(row);values=tuple(Jsonb(v) if type(v) is dict else v for v in row.values())
                conn.execute(sql.SQL('INSERT INTO workflow.{} ({}) VALUES ({})').format(sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,keys)),sql.SQL(',').join(sql.Placeholder() for _ in keys)),values)
    with target.connect() as conn:
        identity(conn,target)
        from workflow_demo.repository import plain
        check={table:plain(conn.execute(sql.SQL('SELECT * FROM workflow.{} ORDER BY 1').format(sql.Identifier(table))).fetchall()) for table in TABLES}
    if check!=content['data']:raise ValueError('Restore data comparison failed; target not activated.')
    return target,dict(status='PASS',row_counts=content['row_counts'],data_sha256=content['data_sha256'])


def main():
    parser=argparse.ArgumentParser();parser.add_argument('action',choices=('provision','backup','restore'))
    parser.add_argument('--database',default='service_ops_workflow');parser.add_argument('--env',default=str(ROOT/'.workflow.env'))
    parser.add_argument('--file');parser.add_argument('--key');args=parser.parse_args()
    if args.action=='provision':
        settings,marker=provision(args.database,args.env)
        print(json.dumps(dict(database=settings.database,project=PROJECT,environment_id=settings.environment_id,instance_identifier=marker)))
    elif args.action=='backup':print(json.dumps(backup(Settings.load(args.env),args.file,args.key)))
    else:
        target,result=restore(args.file,args.key,args.database,args.env);print(json.dumps(dict(database=target.database,**result)))


if __name__=='__main__':main()
