"""Independent PostgreSQL projection and metric truth for WA08; SELECT only."""
import json
from pathlib import Path
from workflow_demo.repository import ROOT,Settings,consistent_read,plain
from workflow_demo import reporting as R
from workflow_demo.reporting_bi import dax_query

SQL_PATH=ROOT/'sql/workflow_reporting/01_readonly_projection.sql'

def cte():return SQL_PATH.read_text()

def predicates(case, allowed, alias):
    parts=[];values=[]
    for k,v in case.items():
        if k in allowed:parts.append(f'{alias}.{k}=%s');values.append(v)
    return ' AND '.join(parts) or 'true',values

def query(case):
    cw,cv=predicates(case,{'state','category','priority','current_owner','blocked'},'c')
    ew,ev=predicates(case,{'action','event_day','owner_after'},'e')
    pw,pv=predicates(case,{'outcome'},'p')
    prefix=cte()+f',cc AS(SELECT * FROM case_rows c WHERE {cw}),ee AS(SELECT e.* FROM event_rows e JOIN cc USING(case_id) WHERE {ew}),pp AS(SELECT p.* FROM episode_rows p JOIN cc USING(case_id) WHERE {pw})\n'
    metrics={}
    def cnt(name,table,condition='true'):metrics[name]=f'(SELECT count(*) FROM {table} WHERE {condition})'
    cnt('Cases','cc')
    for outcome in ['Completed','Canceled','Nonterminal']:cnt(outcome+' Cases','cc',f"outcome='{outcome}'")
    cnt('Blocked Cases','cc','blocked=1');cnt('Unassigned Cases','cc',"current_owner='Unassigned'");cnt('Unclassified Cases','cc',"category='Unclassified'")
    for name,q in [('Median Open Age Hours',.5),('P90 Open Age Hours',.9)]:
        metrics[name]=f'(SELECT percentile_cont({q}) WITHIN GROUP(ORDER BY open_age_hours) FROM cc)'
    cnt('Episodes','pp')
    for outcome in ['Completed','Canceled','Nonterminal']:cnt(outcome+' Episodes','pp',f"outcome='{outcome}'")
    for outcome in ['Completed','Canceled']:
        metrics['Median '+outcome+' Episode Hours']=f"(SELECT percentile_cont(.5) WITHIN GROUP(ORDER BY elapsed_hours) FROM pp WHERE outcome='{outcome}' AND duration_eligible=1)"
    cnt('Events','ee');cnt('State Changes','ee','state_change=1');cnt('Reopens','ee',"action IN ('REOPEN','REOPEN_CANCELED')")
    cnt('Verification Failures','ee',"action='VERIFY_FAIL'");cnt('Verification Attempts','ee',"action IN ('VERIFY_PASS','VERIFY_FAIL')")
    cnt('Reassignments','ee',"action='REASSIGN'");cnt('Block Changes','ee','block_change=1');cnt('Matched Operations','ee','operation_matches=1')
    cnt('Unmatched Events','ee','operation_matches=0');cnt('Clock Order Exceptions','ee','clock_order_valid=0');cnt('Audit Exception Cases','cc','audit_exception=1')
    metrics['Verification Failure Rate']=metrics['Verification Failures']+'::double precision/NULLIF('+metrics['Verification Attempts']+',0)'
    metrics['Blocked Share']=metrics['Blocked Cases']+'::double precision/NULLIF('+metrics['Cases']+',0)'
    return prefix+'SELECT '+','.join(value+' AS "'+name+'"' for name,value in metrics.items()),cv+ev+pv

def equivalent(a,b):
    if a is None or b is None:return a is b
    if isinstance(a,(int,float)) and isinstance(b,(int,float)):return abs(a-b)<=1e-8
    return a==b

def verify_fixture(conn,raw,clock):
    """Original fixture through the same SELECT logic; JSON CTEs, no DB writes."""
    from psycopg.types.json import Jsonb
    fixture_cte='''WITH fixture_cases AS(SELECT * FROM jsonb_to_recordset(%s::jsonb) AS x(case_id text,state text,category text,priority text,assignee_id text,blocked boolean,episode int,version int,created_at_utc timestamptz,updated_at_utc timestamptz)),
fixture_events AS(SELECT * FROM jsonb_to_recordset(%s::jsonb) AS x(case_id text,event_id text,operation_id text,actor_id text,role_snapshot text,action text,event_seq int,episode int,from_state text,to_state text,recorded_at_utc timestamptz,changes jsonb)),
fixture_operations AS(SELECT * FROM jsonb_to_recordset(%s::jsonb) AS x(event_id text,operation_id text,case_id text,actor_id text)),\n'''
    tables=R.project(raw,clock);count=0
    for case in R.scenarios():
        sql,params=query(case)
        # Leading comments are retained; replace the single WITH at report_clock.
        sql=sql.replace('WITH report_clock AS',fixture_cte+'report_clock AS',1)
        for name in ['cases','events','operations']:sql=sql.replace('workflow.demo_'+name,'fixture_'+name)
        actual=dict(conn.execute(sql,[Jsonb(raw['demo_cases']),Jsonb(raw['demo_events']),Jsonb(raw['demo_operations']),clock]+params).fetchone())
        expected=R.metrics(tables,case)
        assert all(equivalent(v,actual[k]) for k,v in expected.items()),(case,expected,actual)
        count+=len(expected)
    return dict(status='PASS',engine='Actual PostgreSQL original JSON CTE fixture;no persistent writes',scenarios=len(R.scenarios()),measure_comparisons=count,manual_baseline=R.metrics(tables,{}))

def verify(settings,out):
    """Single consistent snapshot, independent Python/SQL rows and filtered metrics."""
    with R.report_read(settings) as conn:
        raw={t:plain(conn.execute('SELECT * FROM workflow.'+t+' ORDER BY 1').fetchall()) for t in ['demo_cases','demo_events','demo_operations']}
        observed=conn.execute('SELECT clock_timestamp() AS t').fetchone()['t'].isoformat()
        tables=R.project(raw,observed)
        comparisons=0
        for name,table in [('Cases','case_rows'),('Events','event_rows'),('Episodes','episode_rows')]:
            actual=plain(conn.execute(cte()+'SELECT * FROM '+table,(observed,)).fetchall())
            key='case_id' if name=='Cases' else 'event_id' if name=='Events' else 'episode_key'
            actual={r[key]:r for r in actual}
            assert len(actual)==len(tables[name])
            for expected in tables[name]:
                found=actual[expected[key]]
                if name=='Episodes' and found['end_at_utc'] is None:found['end_at_utc']=''
                assert set(expected)==set(found)
                for k,v in expected.items():
                    assert equivalent(v,found[k]),(name,key,k,v,found[k]);comparisons+=1
        cases=[]
        for case in R.scenarios():
            sql,params=query(case)
            actual=dict(conn.execute(sql,[observed]+params).fetchone())
            expected=R.metrics(tables,case)
            assert set(actual)==set(expected)
            assert all(equivalent(expected[k],actual[k]) for k in expected),(case,expected,actual)
            cases.append(dict(**case,sql=actual,dax_query=dax_query(case)))
    out=Path(out)
    if out.exists():raise ValueError('Use new SQL evidence output')
    R.write(out,dict(status='PASS',clock=observed,database=settings.database,
        transaction='REPEATABLE READ READ ONLY',SQL_sha256=R.digest(SQL_PATH),
        projection_fields_compared=comparisons,cases=cases))
    return raw,observed,tables

if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser();p.add_argument('--out',required=True);a=p.parse_args()
    verify(Settings.load(),a.out)
