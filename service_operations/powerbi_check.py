"""Generate SQL truth and DAX filter queries; compare actual Desktop outputs."""
import argparse
from decimal import Decimal
import json
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from service_operations.database import ROOT,settings
from service_operations.marts import json_safe
from service_operations.smoke import write_json,utc_now

KIND='Graffiti Removal Request'
SNAPSHOT='smoke-2026-11-28-run001'


def cases():
    result=[dict(name='baseline'),dict(name='creation_day',day='2025-01-15'),
      dict(name='empty_creation_day',day='2025-01-16'),dict(name='creation_month',month='2025-01'),
      dict(name='empty_month',month='2025-02'),dict(name='service_type',kind=KIND),
      dict(name='empty_service_type',kind='__NO_MATCH__'),dict(name='chosen_snapshot',snapshot=SNAPSHOT),
      dict(name='empty_snapshot',snapshot='__NO_MATCH__'),dict(name='warnings_only',warning=True),
      dict(name='excluded_only',state='excluded'),dict(name='without_warnings',warning=False)]
    for outcome in ['administrative_completed','administrative_canceled','open','Unknown']:
        result.append(dict(name='outcome_'+outcome,outcome=outcome))
    result.append(dict(name='combined_shared_and_outcome',day='2025-01-15',kind=KIND,outcome='administrative_canceled'))
    for target in [3,7,14,30]:
        for outcome in [None,'administrative_completed','administrative_canceled','open']:
            c=dict(name=f'demo_{target}_'+str(outcome),target=target)
            if outcome:c['outcome']=outcome
            result.append(c)
        result.append(dict(name=f'demo_{target}_empty_date',target=target,day='2025-01-16'))
    return result


def sql_result(conn,case):
    where=[];params=[]
    for key,expression in [('day','created_day::text'),('month',"to_char(created_day,'YYYY-MM')"),('kind','sr_type'),('snapshot','snapshot_id')]:
        if key in case:where.append(expression+'=%s');params.append(case[key])
    common=' AND '.join(where) or 'TRUE'
    case_where=[];case_params=[]
    for key,expression in [('outcome','outcome_label'),('state','analytic_state'),('warning','has_warning')]:
        if key in case:case_where.append(expression+'=%s');case_params.append(case[key])
    condition=' AND '.join([common,*case_where])
    cte=f'''WITH c AS (SELECT * FROM mart.case_snapshot WHERE {condition}),
       a AS (SELECT * FROM mart.audit_snapshot WHERE {common}),
       r AS (SELECT * FROM mart.raw_snapshot WHERE {common})'''
    arguments=[*params,*case_params,*params,*params]
    with conn.cursor(row_factory=dict_row) as cur:
        rows=cur.execute(cte+''' SELECT
          (SELECT coalesce(sum(source_rows),0) FROM a) AS raw_rows,
          (SELECT coalesce(sum(rejected_rows),0) FROM a) AS rejected_rows,
          (SELECT count(*) FROM r WHERE duplicate_class='true') AS duplicate_rows,
          count(*) AS staged_rows,
          count(*) FILTER(WHERE operational_flag=1) AS operational_rows,
          count(*) FILTER(WHERE operational_flag=0) AS excluded_rows,
          count(*) FILTER(WHERE operational_flag IS NULL) AS unknown_rows,
          count(*) FILTER(WHERE timing_eligible) AS timing_rows,
          count(*) FILTER(WHERE analytic_state='invalid') AS invalid_rows,
          count(*) FILTER(WHERE analytic_state='open') AS opened_rows,
          count(*) FILTER(WHERE analytic_state='closed') AS closed_rows,
          count(*) FILTER(WHERE has_warning) AS warning_rows,coalesce(sum(warning_count),0) AS warning_entries,
          count(*) FILTER(WHERE analytic_state='open' AND has_warning) AS open_warning_rows,
          count(*) FILTER(WHERE community_area_key='Unknown') AS missing_community_rows,
          count(*) FILTER(WHERE demo_threshold_eligible) AS stored_eligible,
          count(*) FILTER(WHERE demo_threshold_breached IS TRUE) AS stored_breaches,
          count(*) FILTER(WHERE timing_eligible AND target_days IS NULL) AS no_target_rows
          FROM c''',arguments).fetchone()
        detail=cur.execute('SELECT * FROM mart.case_snapshot WHERE '+condition,[*params,*case_params]).fetchall()
        stats={}
        for label,outcome in [('Completed','administrative_completed'),('Canceled','administrative_canceled'),('Open','open')]:
            state='open' if label=='Open' else 'closed'
            stats[label]=cur.execute('''SELECT count(*) AS n,
              percentile_cont(.5) WITHIN GROUP(ORDER BY elapsed_days::double precision) AS median,
              percentile_cont(.9) WITHIN GROUP(ORDER BY elapsed_days::double precision) AS p90
              FROM mart.case_snapshot WHERE '''+condition+' AND analytic_state=%s AND outcome_label=%s',
              [*params,*case_params,state,outcome]).fetchone()
    r=rows
    scoped=not any(k in case for k in ['outcome','state','warning'])
    divide=lambda n,d:Decimal(n)/Decimal(d) if d else None
    result={
      'Raw Source Rows':r['raw_rows'],'Source Rejected Rows':r['rejected_rows'],'Staged Cohort Rows':r['staged_rows'],
      'Operational Requests':r['operational_rows'],'Excluded Requests':r['excluded_rows'],
      'Unknown Operational Inputs':r['unknown_rows'],'Timing Eligible Requests':r['timing_rows'],
      'Invalid Staged Rows':r['invalid_rows'],'Selected Cohort Open':r['opened_rows'],'Administrative Closed':r['closed_rows'],
      'Warning Rows':r['warning_rows'],'Warning Entries':r['warning_entries'],'Open Warning Rows':r['open_warning_rows'],
      'Source Duplicate Rows':r['duplicate_rows'],'Missing Community Area':r['missing_community_rows'],
      'Raw Denominator Scope Supported':int(scoped),
      'Quality Exception Share':divide(r['rejected_rows']+r['invalid_rows'],r['raw_rows']) if scoped else None,
      'Source Duplicate Share':divide(r['duplicate_rows'],r['raw_rows']) if scoped else None,
      'Configured Threshold Eligible':r['stored_eligible'],'Configured Breach Rows':r['stored_breaches'],
      'Configured Breach Rate':divide(r['stored_breaches'],r['stored_eligible']),
      'Timing Rows Without Target':r['no_target_rows'],
      'Completed Closed':stats['Completed']['n'],'Canceled Closed':stats['Canceled']['n'],
      'Median Completed Days':stats['Completed']['median'],'P90 Completed Days':stats['Completed']['p90'],
      'Median Canceled Days':stats['Canceled']['median'],'P90 Canceled Days':stats['Canceled']['p90'],
      'Median Open Age Days':stats['Open']['median'],'P90 Open Age Days':stats['Open']['p90']}
    if case.get('outcome') in ['administrative_completed','administrative_canceled']:
        s=stats['Completed' if case['outcome']=='administrative_completed' else 'Canceled']
        result['Median Closed by Outcome']=s['median'];result['P90 Closed by Outcome']=s['p90']
    else:result['Median Closed by Outcome']=None;result['P90 Closed by Outcome']=None
    target=case.get('target')
    eligible=[v for v in detail if v['timing_eligible']]
    breaches=lambda values:sum(v['elapsed_days']>target for v in values) if target is not None else None
    result.update({'Scenario Target Days':target,
       'Scenario Eligible':len(eligible) if target is not None else 0,
       'Scenario Breaches':breaches(eligible),
       'Scenario Breach Rate':divide(breaches(eligible),len(eligible)) if target is not None and case.get('outcome') is not None else None})
    for prefix,outcome in [('Open','open'),('Completed','administrative_completed'),('Canceled','administrative_canceled')]:
        selected=[v for v in eligible if v['outcome_label']==outcome]
        result[prefix+' Scenario Eligible']=len(selected) if target is not None else 0
        result[prefix+' Scenario Breaches']=breaches(selected)
        result[prefix+' Scenario Breach Rate']=divide(breaches(selected),len(selected)) if target is not None else None
    result['Scenario Target Label']='No target selected' if target is None else f'{target} nominal calendar days'
    return result


def dax_query(case,names):
    def quoted(value):return '"'+value.replace('"','""')+'"'
    pairs=','.join(quoted(name)+',['+name.replace(']',']]')+']' for name in names)
    filters=[]
    for key,table,column in [('day','Date','created_day_key'),('month','Date','creation_month'),
          ('kind','ServiceType','Service type'),('snapshot','Snapshot','snapshot_id'),
          ('outcome','Outcome','outcome_label'),('state','CaseSnapshot','analytic_state')]:
        if key in case:filters.append(f'TREATAS({{{quoted(case[key])}}},\'{table}\'[{column}])')
    if 'warning' in case:filters.append('TREATAS({'+('TRUE()' if case['warning'] else 'FALSE()')+'},CaseSnapshot[has_warning])')
    label='Unconfigured' if case.get('target') is None else str(case['target'])+'-day demonstration'
    filters.append('TREATAS({'+quoted(label)+'},DemoPolicy[Illustrative policy])')
    return 'EVALUATE CALCULATETABLE(ROW('+pairs+'),'+','.join(filters)+')'


def manifest(path):
    output=[]
    with psycopg.connect(**settings(),autocommit=True) as conn:
        with conn.transaction():
            conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            for case in cases():
                truth=sql_result(conn,case)
                output.append({**case,'sql':json_safe(truth),'dax_query':dax_query(case,list(truth))})
    write_json(Path(path),{'generated_at_utc':utc_now(),'truth':'Live Chicago PostgreSQL marts; nominal calendar days',
                         'cases':output})
    print(f'Generated {len(output)} SQL/DAX comparison cases.')


def compare(manifest_path,dax_path,out):
    wanted=json.loads(Path(manifest_path).read_text(encoding='utf-8-sig'))
    actual=json.loads(Path(dax_path).read_text(encoding='utf-8-sig'))
    by_name={c['name']:c for c in actual['cases']}
    errors=[];comparisons=0
    for case in wanted['cases']:
        returned=by_name.get(case['name'],{}).get('rows',[])
        if isinstance(returned,dict):returned=[returned]
        if len(returned)!=1:errors.append(case['name']+': result row count');continue
        for name,expected in case['sql'].items():
            got=returned[0].get(name);comparisons+=1
            if expected is None:
                match=got is None
            elif isinstance(expected,str) and name=='Scenario Target Label':match=got==expected
            else:
                match=got is not None and abs(Decimal(str(got))-Decimal(str(expected)))<=Decimal('0.000000001')
            if not match:errors.append(f"{case['name']}: {name}: SQL={expected!r}, DAX={got!r}")
    relations=actual['relationships']
    relation_ok=len(relations)==14 and all(r.get('CrossFilteringBehavior')==1 and r.get('IsActive') is True for r in relations)
    if not relation_ok:errors.append('Expected 14 active single-direction relationships')
    if len(actual['tables'])!=9:errors.append('Expected 9 authored tables; auto-date or unexpected tables detected')
    report={'checked_at_utc':utc_now(),'cases':len(wanted['cases']),'measure_comparisons':comparisons,
            'errors':errors,'pass':not errors,'relationship_checks_pass':relation_ok,'table_count':len(actual['tables']),
            'engine':'Actual Power BI Desktop Analysis Services DAX','tolerance':'1e-9 nominal days or rate units'}
    write_json(Path(out),report);print(json.dumps(report,indent=2))
    if errors:raise ValueError('Power BI differs from SQL; inspect comparison evidence')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);sub=parser.add_subparsers(dest='command',required=True)
    make=sub.add_parser('manifest');make.add_argument('--out',required=True)
    cmp=sub.add_parser('compare');cmp.add_argument('--manifest',required=True);cmp.add_argument('--dax',required=True);cmp.add_argument('--out',required=True)
    a=parser.parse_args()
    if a.command=='manifest':manifest(a.out)
    else:compare(a.manifest,a.dax,a.out)
