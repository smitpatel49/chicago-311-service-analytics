"""Authoritative transaction boundary: guards, exact retry, version and audit."""
from datetime import datetime,timezone
import json
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

from workflow_demo import contracts as C
from workflow_demo.repository import actor,identity,lock,plain


class Workflow:
    def __init__(self,settings,clock=None,fault=None):
        self.settings=settings;self.clock=clock or (lambda:datetime.now(timezone.utc));self.fault=fault

    def submit(self,actor_id,raw):
        try:
            with self.settings.connect() as conn:
                identity(conn,self.settings)
                lock(conn,self.settings.environment_id,'environment',shared=True)
                who=actor(conn,actor_id)
                cmd=C.command(raw,self.settings.environment_id)
                body,digest=C.canonical(cmd,actor_id)
                lock(conn,self.settings.environment_id,'operation',cmd['operation_id'])
                who=actor(conn,actor_id)
                old=conn.execute('SELECT * FROM workflow.demo_operations WHERE environment_id=%s AND operation_id=%s',
                                 (self.settings.environment_id,cmd['operation_id'])).fetchone()
                if old:
                    if old['actor_id']!=actor_id:raise C.Problem('FORBIDDEN','Only the original actor may retrieve this operation.',403)
                    if old['intent_sha256']!=digest or old['canonical_intent']!=body:
                        raise C.Problem('OPERATION_CONFLICT','This operation ID already records a different command.',409)
                    return old['response_status'],old['response_body'],True
                create=cmd['action']=='CREATE'
                if create:
                    lock(conn,self.settings.environment_id,'create',actor_id+'|'+cmd['create_token'])
                    prior=conn.execute('SELECT case_id FROM workflow.demo_operations WHERE environment_id=%s AND actor_id=%s AND create_token=%s',
                        (self.settings.environment_id,actor_id,cmd['create_token'])).fetchone()
                    if prior:raise C.Problem('CREATE_TOKEN_CONFLICT','This intake token already created '+prior['case_id']+'. Review that case.',409)
                if cmd['action']=='TRIAGE' or (cmd['action']=='REOPEN_CANCELED' and cmd['payload']['duplicate_review'] is not None):
                    lock(conn,self.settings.environment_id,'parent-graph')
                before=None
                if not create:
                    before=conn.execute('SELECT * FROM workflow.demo_cases WHERE case_id=%s FOR UPDATE',(cmd['case_id'],)).fetchone()
                    if not before:raise C.Problem('CASE_NOT_FOUND','Synthetic case not found.',404)
                    if before['version']!=cmd['expected_version']:raise C.Problem('STALE_VERSION','Case changed. Refresh, review and use a new operation ID.',409)
                sources,target,roles=C.EDGES[cmd['action']]
                if who['role'] not in roles:raise C.Problem('FORBIDDEN','Your current demo role cannot perform this action.',403)
                if before and before['state'] not in sources:raise C.Problem('TRANSITION_NOT_ALLOWED','This action is not available in the current state.',409)
                if who['role']=='Worker' and before and before['assignee_id']!=actor_id:
                    raise C.Problem('FORBIDDEN','Only the current assigned Worker may perform this action.',403)
                now=self.clock()
                if now.tzinfo is None:raise ValueError('Server clock must be timezone-aware.')
                now=now.astimezone(timezone.utc)
                event_id=str(uuid4());p=cmd['payload'];action=cmd['action']
                case=dict(before) if before else dict(case_id='DEMO-'+str(uuid4()),environment_id=self.settings.environment_id,
                    summary=p['summary'],category=None,priority=None,triage_rationale=None,duplicate_disposition='UNREVIEWED',
                    parent_case_id=None,unlinked_reason=None,assignee_id=None,blocked=False,episode=1,version=0,
                    current_resolution_event_id=None,created_at_utc=now)
                if action in ('TRIAGE','REOPEN','REOPEN_CANCELED'):
                    case.update({k:p[k] for k in ('category','priority','triage_rationale')})
                reviewed=None
                if action=='TRIAGE':reviewed={k:p[k] for k in ('duplicate_disposition','parent_case_id','unlinked_reason')}
                if action=='REOPEN_CANCELED':
                    if before['duplicate_disposition']=='UNREVIEWED':
                        if p['duplicate_review'] is None:C.invalid('duplicate_review','An explicit duplicate review is required for this unreviewed canceled case.')
                        reviewed=p['duplicate_review']
                    elif p['duplicate_review'] is not None:C.invalid('duplicate_review','An already-reviewed case requires null; existing review is retained.')
                if reviewed is not None:
                    self._parent(conn,case['case_id'],reviewed['parent_case_id']);case.update(reviewed)
                if action in ('ASSIGN','REASSIGN'):
                    worker=conn.execute('SELECT user_id FROM workflow.lock_user(%s) WHERE role=%s AND active',
                                        (p['worker_id'],'Worker')).fetchone()
                    if not worker or (action=='REASSIGN' and before['assignee_id']==p['worker_id']):
                        message='Choose a different active demo Worker.' if action=='REASSIGN' else 'Choose an active demo Worker.'
                        raise C.Problem('ASSIGNEE_INVALID',message,fields={'worker_id':message})
                    case['assignee_id']=p['worker_id']
                if action in ('START','RESOLVE') and before['blocked']:raise C.Problem('BLOCKED','Explicitly unblock this case before starting or resolving it.',409)
                if action=='RESOLVE':case['current_resolution_event_id']=event_id
                if action in ('VERIFY_PASS','VERIFY_FAIL'):
                    resolution=conn.execute('SELECT * FROM workflow.demo_events WHERE event_id=%s',(before['current_resolution_event_id'],)).fetchone()
                    if (not resolution or resolution['action']!='RESOLVE' or resolution['case_id']!=case['case_id']
                            or resolution['episode']!=before['episode'] or resolution['actor_id']==actor_id
                            or resolution['event_id']!=p['resolution_event_id'] or resolution['payload']['evidence_ref']!=p['evidence_ref']):
                        raise C.Problem('VERIFICATION_INVALID','Review the current episode resolution and evidence as a different actor.')
                    if action=='VERIFY_FAIL':case['current_resolution_event_id']=None
                if action in ('REOPEN','REOPEN_CANCELED','CANCEL'):
                    case.update(assignee_id=None,blocked=False,current_resolution_event_id=None)
                    if action!='CANCEL':case['episode']+=1
                if action=='SET_BLOCK':
                    if before['blocked']==p['blocked']:C.invalid('blocked','The requested blocked flag must change.')
                    case['blocked']=p['blocked']
                case.update(state=target or before['state'],version=case['version']+1,updated_at_utc=now)
                self._write_case(conn,case,create)
                if self.fault:self.fault(conn,'event',case)
                conn.execute('''INSERT INTO workflow.demo_events(event_id,environment_id,operation_id,case_id,event_seq,episode,
                    actor_id,role_snapshot,action,reason,from_state,to_state,payload,changes,recorded_at_utc)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                    (event_id,self.settings.environment_id,cmd['operation_id'],case['case_id'],case['version'],case['episode'],
                     actor_id,who['role'],action,cmd['reason'],before['state'] if before else None,case['state'],Jsonb(p),
                     Jsonb({'before':plain(before),'after':plain(case)}),now))
                response=dict(operation_id=cmd['operation_id'],case_id=case['case_id'],state=case['state'],episode=case['episode'],
                    version=case['version'],event_seq=case['version'],event_id=event_id,recorded_at_utc=now.isoformat())
                status=201 if create else 200
                if self.fault:self.fault(conn,'result',case)
                conn.execute('''INSERT INTO workflow.demo_operations(environment_id,operation_id,actor_id,create_token,case_id,
                    canonical_intent,intent_sha256,response_status,response_body,event_id) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                    (self.settings.environment_id,cmd['operation_id'],actor_id,cmd.get('create_token'),case['case_id'],body,digest,status,Jsonb(response),event_id))
                # Commit/deferrable constraints run before any success escapes this method.
            return status,response,False
        except (psycopg.errors.LockNotAvailable,psycopg.errors.DeadlockDetected,psycopg.errors.QueryCanceled) as exc:
            raise C.Problem('RETRY_BUSY','A concurrent update is busy. Retry the identical original command.',503) from exc
        except psycopg.Error as exc:
            raise C.Problem('INTERNAL_ERROR','The command was rolled back. Contact the local maintainer.',500) from exc

    @staticmethod
    def _parent(conn,child,parent):
        if parent is None:return
        seen={child};current=parent
        while current:
            if current in seen:raise C.Problem('PARENT_INVALID','A self-link or parent cycle is not allowed.')
            seen.add(current)
            row=conn.execute('SELECT parent_case_id FROM workflow.demo_cases WHERE case_id=%s',(current,)).fetchone()
            if not row:raise C.Problem('PARENT_INVALID','Parent must be an existing original DEMO case.')
            current=row['parent_case_id']

    @staticmethod
    def _write_case(conn,case,create):
        # Column names come only from the fixed server-owned dictionary, never client input.
        columns=tuple(case)
        if create:
            conn.execute('INSERT INTO workflow.demo_cases('+','.join(columns)+') VALUES('+','.join('%s' for _ in columns)+')',tuple(case.values()))
        else:
            columns=tuple(k for k in case if k not in ('case_id','environment_id','created_at_utc'))
            conn.execute('UPDATE workflow.demo_cases SET '+','.join(k+'=%s' for k in columns)+' WHERE case_id=%s',
                         tuple(case[k] for k in columns)+(case['case_id'],))
