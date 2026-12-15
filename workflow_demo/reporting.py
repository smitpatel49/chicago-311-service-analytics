"""Separate, credential-free reporting for the synthetic workflow only.

No lifecycle writes, server changes, City data joins or existing BI edits.
"""
import argparse
from contextlib import contextmanager
import csv
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import statistics

from workflow_demo.repository import ROOT, Settings, consistent_read, plain

VERSION = 'synthetic-workflow-report-1'
READER = 'chicago311_workflow_report_reader_20261213'
TERMINAL = {'CLOSED': 'Completed', 'CANCELED': 'Canceled'}

def stamp(value):
    result = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if result.tzinfo is None or result.utcoffset().total_seconds() != 0:
        raise ValueError('Reporting requires explicit UTC timestamps')
    return result

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def write(path, value):
    path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8') as f:
        json.dump(value, f, indent=2); f.write('\n')

def owner(value, present=True):
    return 'Unknown' if not present else value or 'Unassigned'

def project(raw, as_of):
    """Independent Python reference; immutable event sequence orders history."""
    clock = stamp(as_of)
    cases, events, operations = (raw[k] for k in ('demo_cases','demo_events','demo_operations'))
    case_ids = {c['case_id'] for c in cases}
    if len(case_ids) != len(cases): raise ValueError('Duplicate case grain')
    if len({e['event_id'] for e in events}) != len(events): raise ValueError('Duplicate event grain')
    if any(e['case_id'] not in case_ids for e in events): raise ValueError('Orphan event')
    groups = {key:[] for key in case_ids}
    for e in events: groups[e['case_id']].append(e)
    ops = {}
    for o in operations: ops.setdefault(o['event_id'], []).append(o)
    if any(o['event_id'] not in {e['event_id'] for e in events} for o in operations):
        raise ValueError('Orphan operation')
    result = {'Cases':[], 'Events':[], 'Episodes':[]}
    for c in sorted(cases, key=lambda x:x['case_id']):
        history = sorted(groups[c['case_id']], key=lambda x:x['event_seq'])
        if not history or [e['event_seq'] for e in history] != list(range(1,c['version']+1)):
            raise ValueError('Incomplete/noncontiguous event history')
        if history[0]['action'] != 'CREATE' or history[-1]['to_state'] != c['state'] or history[-1]['episode'] != c['episode']:
            raise ValueError('Latest event/current case mismatch')
        if stamp(history[0]['recorded_at_utc']) != stamp(c['created_at_utc']) or stamp(history[-1]['recorded_at_utc']) != stamp(c['updated_at_utc']):
            raise ValueError('Current case/event timestamps mismatch')
        last_after=history[-1]['changes'].get('after') or {}
        for key in ['case_id','state','category','priority','assignee_id','blocked','episode','version']:
            if key not in last_after or last_after[key]!=c[key]:raise ValueError('Current case/last event snapshot mismatch: '+key)
        if any(stamp(e['recorded_at_utc']) > clock for e in history): raise ValueError('Event after observation')
        audit = 0; episode_groups = {}
        previous_time = None
        for e in history:
            after = e['changes'].get('after') or {}; before = e['changes'].get('before') or {}
            matching = [o for o in ops.get(e['event_id'],[]) if o['operation_id']==e['operation_id'] and o['case_id']==e['case_id'] and o['actor_id']==e['actor_id']]
            matches = len(matching) == 1 and len(ops.get(e['event_id'],[])) == 1
            audit += not matches
            when = stamp(e['recorded_at_utc'])
            time_ok = previous_time is None or when >= previous_time
            previous_time = when
            result['Events'].append(dict(case_id=c['case_id'],event_id=e['event_id'],
                event_seq=e['event_seq'],episode=e['episode'],action=e['action'],
                from_state=e['from_state'] or 'Intake',to_state=e['to_state'],
                role=e['role_snapshot'],event_day=when.date().isoformat(),
                recorded_at_utc=e['recorded_at_utc'],owner_before=owner(before.get('assignee_id'),'assignee_id' in before),
                owner_after=owner(after.get('assignee_id'),'assignee_id' in after),
                operation_matches=int(matches),clock_order_valid=int(time_ok),
                state_change=int(e['from_state'] is not None and e['from_state'] != e['to_state']),
                block_change=int(e['action']=='SET_BLOCK' and before.get('blocked') is not None and after.get('blocked') is not None and before['blocked'] != after['blocked'])))
            episode_groups.setdefault(e['episode'],[]).append(e)
        if sorted(episode_groups) != list(range(1,c['episode']+1)): raise ValueError('Episode gap')
        for number, history_ep in sorted(episode_groups.items()):
            first,last=history_ep[0],history_ep[-1]
            if first['action'] != ('CREATE' if number==1 else first['action']) or (number>1 and first['action'] not in ('REOPEN','REOPEN_CANCELED')):
                raise ValueError('Episode has no intake/renewal boundary')
            start,end=stamp(first['recorded_at_utc']),stamp(last['recorded_at_utc'])
            outcome=TERMINAL.get(last['to_state'],'Nonterminal')
            ordered=all(stamp(a['recorded_at_utc']) <= stamp(b['recorded_at_utc']) for a,b in zip(history_ep,history_ep[1:]))
            eligible=outcome!='Nonterminal' and end>=start and ordered
            result['Episodes'].append(dict(case_id=c['case_id'],episode_key=c['case_id']+'/'+str(number),
                episode=number,outcome=outcome,current_episode=int(number==c['episode']),
                start_at_utc=first['recorded_at_utc'],end_at_utc=last['recorded_at_utc'] if outcome!='Nonterminal' else '',
                duration_eligible=int(eligible),elapsed_hours=(end-start).total_seconds()/3600 if eligible else None,
                clock_order_valid=int(ordered)))
        nonterminal=c['state'] not in TERMINAL
        age=(clock-stamp(c['created_at_utc'])).total_seconds()/3600
        result['Cases'].append(dict(case_id=c['case_id'],state=c['state'],category=c['category'] or 'Unclassified',
            priority=c['priority'] or 'Unclassified',current_owner=owner(c['assignee_id']),
            blocked=int(c['blocked']),current_episode=c['episode'],version=c['version'],
            outcome=TERMINAL.get(c['state'],'Nonterminal'),open_age_hours=age if nonterminal and age>=0 else None,
            audit_exception=int(audit>0),created_at_utc=c['created_at_utc'],updated_at_utc=c['updated_at_utc']))
    return result

def percentile(values, q):
    values=sorted(values)
    if not values:return None
    n=(len(values)-1)*q; lo=int(n); hi=min(lo+1,len(values)-1)
    return values[lo]+(values[hi]-values[lo])*(n-lo)

def scenarios():
    output=[dict(name='baseline'),dict(name='empty',state='__NONE__')]
    for key,values in [('state',['NEW','TRIAGED','ASSIGNED','IN_PROGRESS','RESOLVED','CLOSED','CANCELED']),
                       ('category',['CAT_A','CAT_B','CAT_C','Unclassified']),('priority',['LOW','NORMAL','HIGH','Unclassified']),
                       ('outcome',['Completed','Canceled','Nonterminal']),
                       ('action',['CREATE','VERIFY_PASS','VERIFY_FAIL','REOPEN','REOPEN_CANCELED','REASSIGN','SET_BLOCK'])]:
        output.extend(dict(name=key+'_'+value,**{key:value}) for value in values)
    output.extend([dict(name='current_canceled_and_create',state='CANCELED',action='CREATE'),
                   dict(name='empty_event_day',event_day='1900-01-01'),
                   dict(name='unassigned',current_owner='Unassigned'),
                   dict(name='blocked',blocked=1)])
    return output

def metrics(tables, filters):
    cc=[r for r in tables['Cases'] if all(r[k]==v for k,v in filters.items() if k in {'state','category','priority','current_owner','blocked'})]
    keys={r['case_id'] for r in cc}
    ee=[r for r in tables['Events'] if r['case_id'] in keys and all(r[k]==v for k,v in filters.items() if k in {'action','event_day','owner_after'})]
    pp=[r for r in tables['Episodes'] if r['case_id'] in keys and ('outcome' not in filters or r['outcome']==filters['outcome'])]
    count=lambda rows,k,v:sum(r[k]==v for r in rows)
    completed=[r['elapsed_hours'] for r in pp if r['outcome']=='Completed' and r['duration_eligible']]
    canceled=[r['elapsed_hours'] for r in pp if r['outcome']=='Canceled' and r['duration_eligible']]
    age=[r['open_age_hours'] for r in cc if r['open_age_hours'] is not None]
    attempts=sum(r['action'] in {'VERIFY_PASS','VERIFY_FAIL'} for r in ee)
    failures=count(ee,'action','VERIFY_FAIL')
    return {'Cases':len(cc),'Completed Cases':count(cc,'outcome','Completed'),'Canceled Cases':count(cc,'outcome','Canceled'),
        'Nonterminal Cases':count(cc,'outcome','Nonterminal'),'Blocked Cases':count(cc,'blocked',1),
        'Unassigned Cases':count(cc,'current_owner','Unassigned'),'Unclassified Cases':count(cc,'category','Unclassified'),
        'Median Open Age Hours':statistics.median(age) if age else None,'P90 Open Age Hours':percentile(age,.9),
        'Episodes':len(pp),'Completed Episodes':count(pp,'outcome','Completed'),'Canceled Episodes':count(pp,'outcome','Canceled'),
        'Nonterminal Episodes':count(pp,'outcome','Nonterminal'),
        'Median Completed Episode Hours':statistics.median(completed) if completed else None,
        'Median Canceled Episode Hours':statistics.median(canceled) if canceled else None,
        'Events':len(ee),'State Changes':sum(r['state_change'] for r in ee),
        'Reopens':sum(r['action'] in {'REOPEN','REOPEN_CANCELED'} for r in ee),
        'Verification Failures':failures,'Verification Attempts':attempts,'Verification Failure Rate':failures/attempts if attempts else None,
        'Reassignments':count(ee,'action','REASSIGN'),'Block Changes':sum(r['block_change'] for r in ee),
        'Matched Operations':sum(r['operation_matches'] for r in ee),'Unmatched Events':sum(1-r['operation_matches'] for r in ee),
        'Clock Order Exceptions':sum(1-r['clock_order_valid'] for r in ee),'Audit Exception Cases':count(cc,'audit_exception',1),
        'Blocked Share':count(cc,'blocked',1)/len(cc) if cc else None}

def export(raw, as_of, out, provenance):
    tables=project(raw,as_of);out=Path(out).resolve()
    if not out.is_relative_to(ROOT/'artifacts/private') or out.exists():raise ValueError('Use a new private snapshot directory')
    out.mkdir(parents=True)
    tables['Provenance']=[dict(label='SYNTHETIC DEMONSTRATION ONLY',as_of_utc=as_of,
                               source=provenance['source'],verification=provenance['verification'],version=VERSION)]
    files={}
    for name,rows in tables.items():
        if not rows:raise ValueError('Empty import fact requires explicit schema')
        path=out/(name+'.csv');columns=list(rows[0])
        with path.open('x',encoding='utf-8',newline='') as f:
            writer=csv.DictWriter(f,fieldnames=columns);writer.writeheader();writer.writerows(rows)
        files[name]=dict(file=path.name,columns=columns,rows=len(rows),sha256=digest(path))
    write(out/'manifest.json',dict(format=VERSION,as_of_utc=as_of,provenance=provenance,files=files,
                                  metrics=metrics(tables,{}),no_City_data=True,no_credentials=True))
    (out/'READY').write_text(VERSION+'\n')
    write(out/'reference.json',dict(cases=[dict(**case,expected=metrics(tables,case)) for case in scenarios()]))
    return out

@contextmanager
def report_read(settings):
    with consistent_read(settings) as conn:
        conn.execute('SET LOCAL ROLE '+READER)
        forbidden=conn.execute("SELECT has_schema_privilege(current_user,'workflow','CREATE') AS creates,has_table_privilege(current_user,'workflow.demo_users','SELECT') AS logins").fetchone()
        writes=any(conn.execute('SELECT has_table_privilege(current_user,%s,%s) AS writes',('workflow.'+table,'INSERT,UPDATE,DELETE,TRUNCATE')).fetchone()['writes'] for table in ['project_identity','demo_cases','demo_events','demo_operations'])
        if writes or any(forbidden.values()):raise ValueError('Reporting reader must not write/create workflow objects or read login secrets')
        yield conn

def live_raw(settings):
    with report_read(settings) as conn:
        # Explicit transaction-level READ ONLY, project/environment guards precede reads.
        rows={t:plain(conn.execute('SELECT * FROM workflow.'+t+' ORDER BY 1').fetchall())
              for t in ('demo_cases','demo_events','demo_operations')}
        observed=conn.execute('SELECT clock_timestamp() AS clock').fetchone()['clock'].isoformat()
        permissions=conn.execute("SELECT current_setting('transaction_read_only') AS read_only,current_database() AS database").fetchone()
    return rows,observed,dict(permissions)

def provision_reader(settings):
    """Provision only a scoped NOLOGIN SELECT role; existing workflow data unchanged."""
    from workflow_demo.admin import admin_connection,identity
    from psycopg import sql
    with admin_connection(settings.database) as conn:
        identity(conn,settings)
        found=conn.execute('SELECT rolname,rolcanlogin,rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls FROM pg_roles WHERE rolname=%s',(READER,)).fetchone()
        if found and any(found[k] for k in found if k!='rolname'):raise ValueError('Existing report role is unsafe; refusing adoption')
        if not found:conn.execute(sql.SQL('CREATE ROLE {} NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS').format(sql.Identifier(READER)))
        conn.execute(sql.SQL('GRANT USAGE ON SCHEMA workflow TO {}').format(sql.Identifier(READER)))
        for table in ['project_identity','demo_cases','demo_events','demo_operations']:
            conn.execute(sql.SQL('GRANT SELECT ON workflow.{} TO {}').format(sql.Identifier(table),sql.Identifier(READER)))
        conn.execute(sql.SQL('GRANT {} TO chicago311_workflow_runtime').format(sql.Identifier(READER)))
    with report_read(settings) as conn:
        return dict(conn.execute("SELECT current_user AS reader,current_setting('transaction_read_only') AS transaction_read_only,has_table_privilege(current_user,'workflow.demo_users','SELECT') AS can_read_login_table,has_table_privilege(current_user,'workflow.demo_cases','INSERT,UPDATE,DELETE,TRUNCATE') AS can_write_cases").fetchone())

def main():
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest='command',required=True)
    retained=sub.add_parser('retained-export');retained.add_argument('--source',required=True);retained.add_argument('--as-of',required=True);retained.add_argument('--out',required=True)
    live=sub.add_parser('live-export');live.add_argument('--out',required=True)
    sub.add_parser('provision-reader')
    args=p.parse_args()
    if args.command=='retained-export':
        source=Path(args.source).resolve()
        if not source.is_relative_to(ROOT/'artifacts/private'):raise ValueError('Private project evidence only')
        export(json.loads(source.read_text()),args.as_of,args.out,
               dict(source=str(source),sha256=digest(source),verification='Retained consistent-read evidence;fresh live SQL not run'))
    elif args.command=='live-export':
        raw,as_of,permissions=live_raw(Settings.load())
        export(raw,as_of,args.out,dict(source='Isolated normal synthetic workflow database',verification='Fresh repeatable-read READ ONLY export',permissions=permissions))
    else:print(json.dumps(provision_reader(Settings.load()),indent=2))

if __name__=='__main__':main()
