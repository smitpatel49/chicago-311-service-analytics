"""Whitelisted queue predicates and one consistent read snapshot per response."""
import csv
import io

from workflow_demo import contracts as C
from workflow_demo.repository import actor,consistent_read,plain

FILTERS=('state','category','priority','assignee','blocked')
EXPORT=('case_id','state','category','priority','assignee_id','blocked','episode','version','created_at_utc','updated_at_utc')


def predicates(params):
    if set(params)-set(FILTERS)-{'page','page_size'}:C.invalid('filters','Unknown queue filter.')
    clauses=[];values=[];normalized={}
    for key in FILTERS:
        value=params.get(key,'')
        if value in ('','All'):continue
        normalized[key]=value
        if key=='state':C.enum(value,key,C.STATES)
        elif key=='category':C.enum(value,key,C.CATEGORIES)
        elif key=='priority':C.enum(value,key,C.PRIORITIES)
        elif key=='blocked':C.enum(value,key,('true','false'))
        elif value!='UNASSIGNED':C.uuid(value,key,'DEMO-USER-')
        column='assignee_id' if key=='assignee' else key
        if key=='assignee' and value=='UNASSIGNED':clauses.append('assignee_id IS NULL')
        else:clauses.append(column+'=%s');values.append(value=='true' if key=='blocked' else value)
    try:
        page=int(params.get('page','1'));size=int(params.get('page_size','50'))
        if str(page)!=str(params.get('page','1')) or str(size)!=str(params.get('page_size','50')) or page<1 or page>1_000_000 or not 1<=size<=100:raise ValueError()
    except (TypeError,ValueError):C.invalid('pagination','Page must be positive and page size 1 to 100.')
    return (' WHERE '+' AND '.join(clauses) if clauses else ''),values,page,size,normalized


def queue(settings,actor_id,params,export=False):
    where,values,page,size,normalized=predicates(params)
    with consistent_read(settings) as conn:
        who=actor(conn,actor_id,locked=False)
        count=conn.execute('SELECT count(*) AS n FROM workflow.demo_cases'+where,values).fetchone()['n']
        query='SELECT * FROM workflow.demo_cases'+where+' ORDER BY updated_at_utc DESC,case_id ASC'
        records=conn.execute(query+('' if export else ' LIMIT %s OFFSET %s'),values+([] if export else [size,(page-1)*size])).fetchall()
        counts={x['state']:x['n'] for x in conn.execute('SELECT state,count(*) AS n FROM workflow.demo_cases'+where+' GROUP BY state',values).fetchall()}
        workers=conn.execute("SELECT user_id,login_name FROM workflow.demo_users WHERE role='Worker' AND active ORDER BY login_name").fetchall()
    return dict(actor=who,rows=plain(records),count=count,page=page,page_size=size,filters=normalized,counts=counts,workers=workers)


def detail(settings,actor_id,case_id):
    case_id=C.uuid(case_id,'case_id','DEMO-')
    with consistent_read(settings) as conn:
        who=actor(conn,actor_id,locked=False)
        case=conn.execute('SELECT * FROM workflow.demo_cases WHERE case_id=%s',(case_id,)).fetchone()
        if not case:raise C.Problem('CASE_NOT_FOUND','Synthetic case not found.',404)
        events=conn.execute('SELECT * FROM workflow.demo_events WHERE case_id=%s ORDER BY event_seq',(case_id,)).fetchall()
        workers=conn.execute("SELECT user_id,login_name FROM workflow.demo_users WHERE role='Worker' AND active ORDER BY login_name").fetchall()
    actions=[]
    for action,(sources,target,roles) in C.EDGES.items():
        if case['state'] not in sources or who['role'] not in roles:continue
        if who['role']=='Worker' and case['assignee_id']!=actor_id:continue
        if action in ('START','RESOLVE') and case['blocked']:continue
        if action in ('VERIFY_PASS','VERIFY_FAIL'):
            resolution=next((e for e in events if e['event_id']==case['current_resolution_event_id']),None)
            if not resolution or resolution['actor_id']==actor_id:continue
        actions.append(action)
    resolution=next((e for e in events if e['event_id']==case['current_resolution_event_id']),None)
    return dict(actor=who,case=plain(case),events=plain(events),workers=workers,actions=actions,resolution=plain(resolution))


def safe_cell(value):
    if value is None:return ''
    result=str(value)
    if result.lstrip().startswith(('=','+','-','@','\t','\r','\n')):return "'"+result
    return result


def export_csv(data):
    output=io.StringIO(newline='');w=csv.writer(output);w.writerow(EXPORT)
    for row in data['rows']:w.writerow([safe_cell(row[k]) for k in EXPORT])
    return output.getvalue()
