"""WA07 immutable wider SQL export, separate PBIP and SQL/DAX truth cases."""
import argparse
from datetime import date,datetime,timedelta
import json
from pathlib import Path
import re
import shutil

import psycopg
from psycopg.rows import dict_row

from service_operations import cohort_database as db,cohort_marts as marts,public_csv as pc
from service_operations import powerbi_build as base,powerbi_check as check,powerbi_export as old_export

ROOT=db.ROOT
READER='chicago_wa07_reader_20261212'

def identifier(value):
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,100}',value):raise ValueError('Invalid selected snapshot ID')
    return value

def compatibility(snapshot):
    """Explicit wider SQL projections; original smoke views/files are unchanged."""
    identifier(snapshot);chosen="'"+snapshot+"'"
    case=f'''SELECT snapshot_id,selected_index AS row_index,sr_number,sr_type,status,origin,owner_department,
      created_date,last_modified_date,closed_date,COALESCE(created_date::date::text,'Unknown') AS created_day_key,
      created_date::date AS created_day,COALESCE(community_area::text,'Unknown') AS community_area_key,
      duplicate,legacy_record,COALESCE(outcome_category,'Unknown') AS outcome_label,operational_flag,
      CASE WHEN duplicate IS TRUE THEN 'source_duplicate' WHEN legacy_record IS TRUE THEN 'legacy_record'
           WHEN sr_type='311 INFORMATION ONLY CALL' THEN 'information_only'
           WHEN operational_flag IS NULL THEN 'unknown_operational_inputs' ELSE NULL END AS operational_reason,
      analytic_state,analytic_reason,elapsed_days,NULL::numeric AS target_days,timing_eligible,
      demo_threshold_eligible,demo_threshold_breached,cardinality(warning_codes) AS warning_count,has_warning,
      CASE WHEN analytic_state<>'open' THEN 'Not open' WHEN elapsed_days<=7 THEN '0 to 7 days'
           WHEN elapsed_days<=30 THEN 'Over 7 to 30 days' WHEN elapsed_days<=90 THEN 'Over 30 to 90 days'
           ELSE 'Over 90 days' END AS open_age_band,
      CASE WHEN analytic_state<>'open' THEN 0 WHEN elapsed_days<=7 THEN 1 WHEN elapsed_days<=30 THEN 2
           WHEN elapsed_days<=90 THEN 3 ELSE 4 END AS age_band_order,
      snapshot_id||':'||selected_index::text AS case_key,bundle AS source_bundle,row_index AS source_row_index,
      as_of_local::text AS source_observed_local,extraction_finished_at_utc::text AS source_observed_end_utc
      FROM cohort_ingest.case_snapshot WHERE snapshot_id={chosen}'''
    audit=f'''SELECT snapshot_id,created_day_key,
      CASE WHEN created_day_key='Unknown' THEN NULL ELSE created_day_key::date END AS created_day,
      CASE WHEN service_type_key='Unknown' THEN NULL ELSE substring(service_type_key from7) END AS sr_type,
      source_rows,staged_rows,rejected_rows FROM cohort_ingest.run_counts WHERE snapshot_id={chosen}'''.replace('from7','from 7')
    raw=f'''SELECT snapshot_id,created_date::date AS created_day,sr_type,
      CASE WHEN duplicate IS TRUE THEN 'true' WHEN duplicate IS FALSE THEN 'false' ELSE 'unknown' END AS duplicate_class
      FROM cohort_ingest.requests WHERE snapshot_id={chosen}'''
    return {'mart.case_snapshot':case,'mart.audit_snapshot':audit,'mart.raw_snapshot':raw}

def queries(snapshot,manifest):
    compat=compatibility(snapshot);case=compat['mart.case_snapshot'];audit=compat['mart.audit_snapshot'];raw=compat['mart.raw_snapshot']
    start,end=manifest['start_inclusive'],manifest['end_exclusive']
    first,last=db.utc_window(manifest)
    local_first=first.astimezone(db.ZoneInfo('America/Chicago')).strftime('%d %b %Y %H:%M:%S')
    local_last=last.astimezone(db.ZoneInfo('America/Chicago')).strftime('%H:%M:%S')
    out={
      'CaseSnapshot':case+' ORDER BY row_index',
      'RunAudit':f'SELECT snapshot_id,created_day_key,sr_type,source_rows,staged_rows,rejected_rows FROM ({audit}) a ORDER BY created_day_key,sr_type',
      'RawProfile':f'''SELECT snapshot_id,COALESCE(created_day::text,'Unknown') AS created_day_key,sr_type,
        count(*) AS raw_rows,count(*) FILTER(WHERE duplicate_class='true') AS duplicate_true,
        count(*) FILTER(WHERE duplicate_class='false') AS duplicate_false,count(*) FILTER(WHERE duplicate_class='unknown') AS duplicate_unknown,
        0::bigint AS duplicate_invalid_type FROM ({raw}) r GROUP BY snapshot_id,created_day,sr_type ORDER BY created_day,sr_type''',
      'Warnings':f'''SELECT c.snapshot_id,c.row_index,c.sr_number,c.sr_type,c.created_day_key,c.status,c.outcome_label,
        c.analytic_state,w.code AS warning_code,c.closed_date,c.last_modified_date,c.case_key
        FROM ({case}) c JOIN cohort_ingest.requests r ON r.snapshot_id=c.snapshot_id AND r.selected_index=c.row_index
        JOIN cohort_ingest.warnings w ON w.snapshot_id=r.snapshot_id AND w.bundle=r.bundle AND w.row_index=r.row_index
        ORDER BY c.row_index,w.code''',
      'Snapshot':f'''SELECT snapshot_id,'2025 cohort | observed 12 Dec 2026' AS snapshot_label,
        '{local_first} to {local_last}; per-source batch end' AS observed_local,
        source_manifest->>'extraction_started_at_utc' AS extraction_started_utc,
        source_manifest->>'extraction_finished_at_utc' AS extraction_ended_utc,
        source_manifest->>'start_inclusive' AS cohort_start,source_manifest->>'end_exclusive' AS cohort_end,
        'America/Chicago' AS analysis_timezone,manifest_sha256 AS raw_manifest_sha256
        FROM cohort_ingest.cohorts WHERE snapshot_id='{identifier(snapshot)}' ''',
      # Include one empty day/month after the creation range to exercise zero-data filters.
      'Date':f'''SELECT d::date::text AS created_day_key,d::date AS calendar_date,to_char(d,'DD Mon YYYY') AS day_label,
        to_char(d,'YYYY-MM') AS creation_month FROM generate_series('{start}'::date,'{end}'::date,'1 day'::interval) d''',
      'ServiceType':f'SELECT DISTINCT sr_type FROM ({case}) c ORDER BY sr_type',
      'Outcome':old_export.QUERIES['Outcome'],'DemoPolicy':old_export.QUERIES['DemoPolicy']}
    return out

def export(collection,database,snapshot,target):
    config=db.test_settings(database);snapshot=identifier(snapshot);target=Path(target).resolve()
    if target.exists() or not target.is_relative_to(ROOT/'artifacts/private'):raise ValueError('Use new private export path')
    pending=target.with_name(target.name+'.inprogress');pending.mkdir(parents=True)
    try:
        p=db.prepare_collection(collection);files={}
        config['options']+=' -c default_transaction_read_only=on'
        with psycopg.connect(**config,autocommit=True) as conn:
            with conn.transaction():
                conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                reconciliation=db.verify_loaded(conn,p,snapshot);governed=marts.verify(conn,p,snapshot)
                conn.execute('SET LOCAL ROLE '+READER)
                if conn.execute("SELECT current_user,has_schema_privilege(current_user,'cohort_ingest','CREATE'),has_table_privilege(current_user,'cohort_ingest.requests','INSERT,UPDATE,DELETE,TRUNCATE')").fetchone()!=(READER,False,False):
                    raise ValueError('Export role is not SELECT-only')
                for name,query in queries(snapshot,p['manifest']).items():
                    with conn.cursor(row_factory=dict_row) as cur:
                        rows=cur.execute(query).fetchall();headers=[c.name for c in cur.description]
                    if name=='Snapshot':
                        for row in rows:row['sql_exported_at_utc']=pc.now()
                        headers.append('sql_exported_at_utc')
                    import csv
                    path=pending/(name+'.csv')
                    with path.open('x',encoding='utf-8',newline='') as f:
                        writer=csv.writer(f);writer.writerow(headers);writer.writerows([[old_export.scalar(row[h]) for h in headers] for row in rows])
                    files[name]=dict(file=path.name,rows=len(rows),sha256=pc.digest(path),columns=headers,query=query)
                if files['CaseSnapshot']['rows']!=183769 or files['Warnings']['rows']!=3457:raise ValueError('Unexpected verified WA06 cohort')
        value=dict(format='311-wa07-powerbi-snapshot-1',exported_at_utc=pc.now(),database=database,snapshot_id=snapshot,
            source_collection_manifest_sha256=p['manifest_sha256'],files=files,reconciliation=reconciliation,governed_marts=governed,
            sql_role=READER,select_only_export=True,source_input_sha256=p['input_sha256'],
            clock_policy='Each selected row uses its source interval end;collection range is not an atomic timestamp',
            raw_denominator='Unique selected source cohort;strict preflight rejects0;all acquired observations reconciled separately',
            source_window=dict(start=p['manifest']['extraction_started_at_utc'],end=p['manifest']['extraction_finished_at_utc']),
            original_four_warning_smoke_report='bi/Chicago311/Chicago 311 Service Operations - 2026-11-28.pbip',
            new_City_acquisition=False,atomic_snapshot_guaranteed=False)
        (pending/'manifest.json').write_text(json.dumps(value,indent=2,default=db.json_safe)+'\n',encoding='utf-8')
        (pending/'READY').write_text('Verified private WA07 SQL export;source unchanged;no credentials.\n',encoding='utf-8')
        pending.rename(target);print(json.dumps({k:v['rows'] for k,v in files.items()},indent=2));return value
    except Exception as error:
        (pending/'FAILURE.json').write_text(json.dumps(dict(status='failed',error_type=type(error).__name__,message=str(error)[:1000],at_utc=pc.now()),indent=2)+'\n')
        raise

def pages():
    result=base.pages()
    replacement={
      'One-day creation cohort: 15 Jan 2025 | Latest state observed 28 Nov 2026, 04:04 Chicago':'2025 creation cohort | 3 service types | Observed 12 Dec 2026; per-source batch clocks',
      'Ages use the fixed observation clock | Nominal calendar days, including weekends and holidays':'Each case uses its source batch observation clock | Nominal calendar days, including weekends and holidays',
      'Open counts and age | sample cohort':'Open counts and age | selected 2025 cohort',
      'Warnings are distinct from invalidity | Four source timestamp warnings remain available for inspection':'Warnings are distinct from invalidity | 3,457 source timestamp warnings retained for inspection',
      'Six source-marked duplicates remain in raw/staged counts and are excluded from timing.':'Full cohort: 8,165 source-marked duplicates remain in raw/staged counts and are excluded from timing.',
      'Administrative completion or cancellation does not verify work performed. Four warnings remain visible.':'Administrative completion or cancellation does not verify work performed. All 3,457 wider warnings are retained.',
      'This convenience sample is one creation day and one service type; it is not full January demand or City backlog.':'This report covers 2025 creations for three types, observed 12 Dec 2026. It does not represent total City demand or backlog.',
      'A 0% project-defined exception share does not mean the source is free of issues. Four nonblocking warnings remain.':'A 0% project-defined exception share does not mean zero issues. All 3,457 nonblocking warnings remain.',
      'Source: City of Chicago Data Portal, 311 Service Requests (v6vf-nfxy). Creation cohort: 15 Jan 2025 only.':'Source: City of Chicago Data Portal, 311 Service Requests (v6vf-nfxy). Creation cohort: 1 Jan to 31 Dec 2025; three types.',
      'Original extraction: 28 Nov 2026, 10:04:14-10:04:20 UTC. Analytical observation: 04:04:20 Chicago civil time.':'Observed 12 Dec 2026, 11:58:08-12:07:11 UTC. Each case uses its own source batch end; no atomic snapshot is claimed.',
      'The report imports a verified SQL snapshot; refresh the export before refreshing Power BI. No City engagement is claimed.':'Verified local SQL import; no credentials in report. The original four-warning smoke report is preserved separately.',
      'Raw-denominator percentages support shared observation/day/type filters only.':'Raw-denominator percentages support shared observation/day/month/type filters only.'}
    def rewrite(value):
        if isinstance(value,str):
            for old,new in replacement.items():value=value.replace(old,new)
            return value
        if isinstance(value,list):return [rewrite(v) for v in value]
        if isinstance(value,dict):return {k:rewrite(v) for k,v in value.items()}
        return value
    for page in result:
        page.visuals=rewrite(page.visuals)
        shared=[v for v in page.visuals if v['visual']['visualType']=='slicer' and v['position']['y']==117]
        for v,x,w in zip(shared,[24,458,850],[220,380,406]):v['position'].update(x=x,width=w)
        page.slicer(256,117,190,66,base.c('Date','creation_month'),'Creation month','MonthSync')
        for visual in page.visuals:
            if visual['visual']['visualType'] in ('clusteredBarChart','clusteredColumnChart'):
                visual['visual']['objects']['labels'][0]['properties'].update(labelDisplayUnits=base.num(1),labelPrecision=base.num(0))
            if page.name=='p02':
                if visual['visual']['visualType']=='clusteredColumnChart':visual['position'].update(width=440)
                elif visual['visual']['visualType']=='tableEx':visual['position'].update(x=488,width=768)
    return result

def build(snapshot,target):
    snapshot=Path(snapshot).resolve();target=Path(target).resolve()
    value=pc.read_json(snapshot/'manifest.json')
    if value.get('format')!='311-wa07-powerbi-snapshot-1' or not (snapshot/'READY').is_file():raise ValueError('Verified WA07 export required')
    if target.exists() or not target.is_relative_to(ROOT/'bi'):raise ValueError('Use new wider project folder inside bi')
    model=base.build_model(snapshot);target.mkdir(parents=True)
    base.write_json_mkdir(target/'Chicago311.SemanticModel/model.bim',model)
    base.write_json_mkdir(target/'Chicago311.SemanticModel/definition.pbism',{'version':'4.2','settings':{}})
    base.write_json_mkdir(target/'Chicago311.Report/definition.pbir',{'version':'4.0','datasetReference':{'byPath':{'path':'../Chicago311.SemanticModel'}}})
    base.write_json_mkdir(target/'Chicago311.Report/definition/version.json',{'$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json','version':'2.0.0'})
    base.write_json_mkdir(target/'Chicago311.Report/definition/report.json',{
       '$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.3.0/schema.json',
       'themeCollection':{'baseTheme':{'name':'CY24SU10','reportVersionAtImport':{'visual':'2.15.0','report':'3.4.0','page':'2.3.1'},'type':'SharedResources'}},
       'resourcePackages':[{'name':'SharedResources','type':'SharedResources','items':[{'name':'CY24SU10','path':'BaseThemes/CY24SU10.json','type':'BaseTheme'}]}],
       'settings':{'useEnhancedTooltips':False}})
    for page in pages():page.save(target/'Chicago311.Report')
    base.write_json_mkdir(target/'Chicago311.Report/definition/pages/pages.json',{
       '$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json',
       'pageOrder':[p.name for p in pages()],'activePageName':'p01'})
    pc.write_json(target/'Chicago 311 Wider Cohort - 2026-12-12.pbip',{'version':'1.0','artifacts':[{'report':{'path':'Chicago311.Report'}}],'settings':{'enableAutoRecovery':True}})
    resources=ROOT/'bi/Chicago311/Chicago311.Report/StaticResources'
    if resources.exists():shutil.copytree(resources,target/'Chicago311.Report/StaticResources',dirs_exist_ok=True)
    build=dict(source_snapshot_manifest_sha256=pc.digest(snapshot/'manifest.json'),snapshot_directory=str(snapshot),
        tables=len(model['model']['tables']),measures=len(base.measures()),relationships=len(model['model']['relationships']),
        source_mode='Verified local SQL snapshot;no credentials',scope='WA072025 selected wider cohort',pages=5,
        visuals=sum(len(p.visuals) for p in pages()),shared_filters=['creation day','creation month','service type','observation'],
        original_smoke_report_unchanged=True,original_four_warnings_preserved_separately=True)
    (target/'build-manifest.json').write_text(json.dumps(build,indent=2)+'\n')

class SQLCursor:
    def __init__(self,cursor,replacements):self.cursor=cursor;self.replacements=replacements
    def __enter__(self):self.cursor.__enter__();return self
    def __exit__(self,*args):return self.cursor.__exit__(*args)
    def execute(self,query,params=None):
        for name,body in self.replacements.items():query=query.replace(name,'('+body+') AS selected_source')
        self.cursor.execute(query,params);return self
    def fetchone(self):return self.cursor.fetchone()
    def fetchall(self):return self.cursor.fetchall()

class SQLConnection:
    def __init__(self,conn,snapshot):self.conn=conn;self.replacements=compatibility(snapshot)
    def cursor(self,**kwargs):return SQLCursor(self.conn.cursor(**kwargs),self.replacements)

def cases(snapshot):
    result=[dict(name='baseline'),dict(name='chosen_snapshot',snapshot=snapshot),dict(name='empty_snapshot',snapshot='__NO_MATCH__'),
            dict(name='empty_day',day='2026-01-01'),dict(name='empty_month',month='2026-01'),
            dict(name='empty_type',kind='__NO_MATCH__'),dict(name='warnings_only',warning=True),
            dict(name='without_warnings',warning=False),dict(name='excluded_only',state='excluded')]
    for month in range(1,13):result.append(dict(name=f'month_{month:02d}',month=f'2025-{month:02d}'))
    for kind in db.cc.TYPES:
        slug={'Graffiti Removal Request':'graffiti','Street Light Out Complaint':'street_light','Abandoned Vehicle Complaint':'vehicle'}[kind]
        result.append(dict(name='type_'+slug,kind=kind))
        result.append(dict(name='jan_'+slug,kind=kind,month='2025-01'))
        result.append(dict(name='day_'+slug,kind=kind,day='2025-01-15'))
        for outcome in ['administrative_completed','administrative_canceled','open']:
            result.append(dict(name=slug+'_'+outcome,kind=kind,outcome=outcome))
    for outcome in ['administrative_completed','administrative_canceled','open','Unknown']:
        result.append(dict(name='outcome_'+outcome,outcome=outcome))
    for target in [3,7,14,30]:
        for outcome in [None,'administrative_completed','administrative_canceled','open']:
            c=dict(name=f'demo_{target}_{outcome}',target=target)
            if outcome:c['outcome']=outcome
            result.append(c)
        result.append(dict(name=f'demo_{target}_empty',target=target,day='2026-01-01'))
    result.extend([dict(name='day_and_month',day='2025-01-15',month='2025-01'),
                   dict(name='conflicting_day_month',day='2025-01-15',month='2025-02'),
                   dict(name='jan_graffiti_canceled',month='2025-01',kind=db.cc.TYPES[0],outcome='administrative_canceled'),
                   dict(name='day_graffiti_canceled',day='2025-01-15',kind=db.cc.TYPES[0],outcome='administrative_canceled')])
    return result

def truth(database,snapshot,out):
    config=db.test_settings(database);output=[]
    with psycopg.connect(**config,autocommit=True) as conn:
        with conn.transaction():
            conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ');conn.execute('SET LOCAL ROLE '+READER)
            # Materialize directly from live SQL once in this session only. This
            # avoids repeatedly expanding the eligibility/warning joins for each
            # percentile/filter query; no permanent source table can be written.
            if conn.execute("SELECT has_table_privilege(current_user,'cohort_ingest.requests','INSERT,UPDATE,DELETE,TRUNCATE')").fetchone()[0]:
                raise ValueError('Reference role must not write existing source tables')
            temp_names={'mart.case_snapshot':'wa07_case','mart.audit_snapshot':'wa07_audit','mart.raw_snapshot':'wa07_raw'}
            for source,body in compatibility(snapshot).items():
                name=temp_names[source]
                conn.execute('CREATE TEMP TABLE '+name+' ON COMMIT DROP AS '+body)
                conn.execute('ANALYZE pg_temp.'+name)
            if conn.execute('SELECT count(*) FROM pg_temp.wa07_case').fetchone()[0]!=183769:raise ValueError('Reference cohort count differs')
            wrapper=SQLConnection(conn,snapshot)
            wrapper.replacements={source:'SELECT * FROM pg_temp.'+name for source,name in temp_names.items()}
            for case in cases(snapshot):
                values=check.sql_result(wrapper,case)
                output.append({**case,'sql':json.loads(json.dumps(values,default=db.json_safe)),'dax_query':check.dax_query(case,list(values))})
                print('Verified SQL case: '+case['name'],flush=True)
    value=dict(generated_at_utc=pc.now(),truth='Live guarded WA06 SQL materialized in session-only temporary tables under scoped SELECT role',
               permanent_source_writes=False,temporary_tables_dropped_on_commit=True,database=database,snapshot_id=snapshot,cases=output)
    out=Path(out)
    if out.exists():raise ValueError('Use new truth output')
    out.write_text(json.dumps(value,indent=2)+'\n');print('SQL/DAX cases:',len(output))

def main():
    parser=argparse.ArgumentParser(description=__doc__);sub=parser.add_subparsers(dest='command',required=True)
    exp=sub.add_parser('export');exp.add_argument('--collection',required=True);exp.add_argument('--database',required=True);exp.add_argument('--snapshot-id',required=True);exp.add_argument('--out',required=True)
    make=sub.add_parser('build');make.add_argument('--snapshot',required=True);make.add_argument('--out',required=True)
    sql=sub.add_parser('truth');sql.add_argument('--database',required=True);sql.add_argument('--snapshot-id',required=True);sql.add_argument('--out',required=True)
    args=parser.parse_args()
    if args.command=='export':export(args.collection,args.database,args.snapshot_id,args.out)
    elif args.command=='build':build(args.snapshot,args.out)
    else:truth(args.database,args.snapshot_id,args.out)

if __name__=='__main__':main()
