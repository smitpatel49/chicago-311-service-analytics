"""Strict normalized command contracts from approved S07, including R1-R3."""
import hashlib
import json
import re
from uuid import UUID

STATES = ('NEW','TRIAGED','ASSIGNED','IN_PROGRESS','RESOLVED','CLOSED','CANCELED')
ROLES = ('Triage Analyst','Queue Lead','Worker','Verifier','Data Steward')
EDGES = {
    'CREATE': ((), 'NEW', ('Triage Analyst',)),
    'TRIAGE': (('NEW',), 'TRIAGED', ('Triage Analyst',)),
    'ASSIGN': (('TRIAGED',), 'ASSIGNED', ('Queue Lead',)),
    'START': (('ASSIGNED',), 'IN_PROGRESS', ('Worker',)),
    'RESOLVE': (('IN_PROGRESS',), 'RESOLVED', ('Worker',)),
    'VERIFY_PASS': (('RESOLVED',), 'CLOSED', ('Verifier',)),
    'VERIFY_FAIL': (('RESOLVED',), 'IN_PROGRESS', ('Verifier',)),
    'REOPEN': (('CLOSED',), 'TRIAGED', ('Queue Lead',)),
    'CANCEL': (STATES[:5], 'CANCELED', ('Queue Lead',)),
    'REOPEN_CANCELED': (('CANCELED',), 'TRIAGED', ('Queue Lead',)),
    'REASSIGN': (('ASSIGNED','IN_PROGRESS'), None, ('Queue Lead',)),
    'SET_BLOCK': (('ASSIGNED','IN_PROGRESS'), None, ('Worker','Queue Lead')),
}
CATEGORIES = ('CAT_A','CAT_B','CAT_C')
PRIORITIES = ('LOW','NORMAL','HIGH')


class Problem(Exception):
    def __init__(self, code, message, status=422, fields=None):
        super().__init__(message)
        self.code, self.message, self.status, self.fields = code, message, status, fields or {}


def invalid(field, message):
    raise Problem('VALIDATION', message, fields={field:message})


def text(value, field, maximum):
    if type(value) is not str or not 1 <= len(value.strip()) <= maximum or '\x00' in value:
        invalid(field, f'{field} requires 1 to {maximum} characters, without null bytes.')
    return value.strip()


def uuid(value, field, prefix=''):
    if type(value) is not str or not value.startswith(prefix):
        invalid(field, f'{field} requires a {prefix}UUID.')
    raw=value[len(prefix):]
    if not re.fullmatch(r'[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}',raw):
        invalid(field, f'{field} requires a {prefix}UUID.')
    return prefix+str(UUID(raw))


def enum(value, field, choices):
    if type(value) is not str or value not in choices:
        invalid(field, f'{field} must be one of: '+', '.join(choices))
    return value


def shape(value, fields, field='payload'):
    if type(value) is not dict or set(value) != set(fields):
        invalid(field, f'{field} must contain exactly: '+', '.join(fields))
    return value


def classification(p):
    return {'category':enum(p['category'],'category',CATEGORIES),
            'priority':enum(p['priority'],'priority',PRIORITIES),
            'triage_rationale':text(p['triage_rationale'],'triage_rationale',500)}


def review(p):
    shape(p,('duplicate_disposition','parent_case_id','unlinked_reason'),'duplicate_review')
    result={'duplicate_disposition':enum(p['duplicate_disposition'],'duplicate_disposition',('NOT_DUPLICATE','DUPLICATE')),
            'parent_case_id':None if p['parent_case_id'] is None else uuid(p['parent_case_id'],'parent_case_id','DEMO-'),
            'unlinked_reason':None if p['unlinked_reason'] is None else text(p['unlinked_reason'],'unlinked_reason',500)}
    linked=result['parent_case_id'] is not None
    noted=result['unlinked_reason'] is not None
    if ((result['duplicate_disposition']=='NOT_DUPLICATE' and (linked or noted)) or
            (result['duplicate_disposition']=='DUPLICATE' and linked==noted)):
        invalid('duplicate_review','NOT_DUPLICATE requires null link fields; DUPLICATE requires a parent OR an unlinked reason.')
    return result


def command(raw, environment_id):
    if type(raw) is not dict: invalid('command','A command object is required.')
    action=enum(raw.get('action'),'action',EDGES)
    common=('environment_id','operation_id','action','expected_version','reason','payload')
    shape(raw,common+(('create_token',) if action=='CREATE' else ('case_id',)),'command')
    env=uuid(raw['environment_id'],'environment_id')
    if env!=environment_id: invalid('environment_id','This form belongs to another environment; refresh and review.')
    version=raw['expected_version']
    if type(version) is not int or (version!=0 if action=='CREATE' else version<1):
        invalid('expected_version','CREATE requires integer 0; other commands require a positive integer.')
    result=dict(environment_id=env,operation_id=uuid(raw['operation_id'],'operation_id'),action=action,
                expected_version=version,reason=text(raw['reason'],'reason',500))
    key='create_token' if action=='CREATE' else 'case_id'
    result[key]=uuid(raw[key],key,'' if action=='CREATE' else 'DEMO-')
    p=raw['payload']
    cls=('category','priority','triage_rationale')
    fields={
        'CREATE':('summary',),'TRIAGE':(*cls,'duplicate_disposition','parent_case_id','unlinked_reason'),
        'ASSIGN':('worker_id',),'START':(),
        'RESOLVE':('resolution_summary','evidence_ref','evidence_note'),
        'VERIFY_PASS':('resolution_event_id','evidence_ref'),'VERIFY_FAIL':('resolution_event_id','evidence_ref'),
        'REOPEN':cls,'CANCEL':('reason_code',),'REOPEN_CANCELED':(*cls,'duplicate_review'),
        'REASSIGN':('worker_id',),'SET_BLOCK':('blocked',),
    }
    shape(p,fields[action])
    out={}
    if action=='CREATE': out['summary']=text(p['summary'],'summary',240)
    if action in ('TRIAGE','REOPEN','REOPEN_CANCELED'): out.update(classification(p))
    if action=='TRIAGE': out.update(review({k:p[k] for k in ('duplicate_disposition','parent_case_id','unlinked_reason')}))
    if action=='REOPEN_CANCELED': out['duplicate_review']=None if p['duplicate_review'] is None else review(p['duplicate_review'])
    if action in ('ASSIGN','REASSIGN'): out['worker_id']=uuid(p['worker_id'],'worker_id','DEMO-USER-')
    if action=='RESOLVE':
        out.update(resolution_summary=text(p['resolution_summary'],'resolution_summary',1000),
                   evidence_note=text(p['evidence_note'],'evidence_note',1000))
    if action in ('RESOLVE','VERIFY_PASS','VERIFY_FAIL'):out['evidence_ref']=uuid(p['evidence_ref'],'evidence_ref','DEMO-EVIDENCE-')
    if action in ('VERIFY_PASS','VERIFY_FAIL'):out['resolution_event_id']=uuid(p['resolution_event_id'],'resolution_event_id')
    if action=='CANCEL':out['reason_code']=enum(p['reason_code'],'reason_code',('DUPLICATE','REQUEST_WITHDRAWN','OUT_OF_SCOPE','OTHER'))
    if action=='SET_BLOCK':
        if type(p['blocked']) is not bool:invalid('blocked','A true or false boolean is required.')
        out['blocked']=p['blocked']
    result['payload']=out
    return result


def canonical(command, actor_id):
    body=json.dumps({**command,'actor_id':actor_id},sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)
    return body,hashlib.sha256(body.encode('utf-8')).hexdigest()
