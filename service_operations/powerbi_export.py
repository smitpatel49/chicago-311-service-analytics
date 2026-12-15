"""Export governed marts to an immutable private Power BI import snapshot."""
import argparse
import csv
from datetime import date,datetime
from decimal import Decimal
import json
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from service_operations.database import ROOT,settings,prepared_bundle
from service_operations.marts import verify_marts,table_fingerprint,json_safe
from service_operations.smoke import sha256,write_json,utc_now

QUERIES={
 'CaseSnapshot':"""SELECT snapshot_id,row_index,sr_number,sr_type,status,origin,owner_department,
   created_date,last_modified_date,closed_date,created_day_key,community_area_key,
   duplicate,legacy_record,outcome_label,operational_flag,operational_reason,
   analytic_state,analytic_reason,elapsed_days,target_days,timing_eligible,
   demo_threshold_eligible,demo_threshold_breached,warning_count,has_warning,
   CASE WHEN analytic_state<>'open' THEN 'Not open' WHEN elapsed_days<=7 THEN '0 to 7 days'
        WHEN elapsed_days<=30 THEN 'Over 7 to 30 days' WHEN elapsed_days<=90 THEN 'Over 30 to 90 days'
        ELSE 'Over 90 days' END AS open_age_band,
   CASE WHEN analytic_state<>'open' THEN 0 WHEN elapsed_days<=7 THEN 1 WHEN elapsed_days<=30 THEN 2
        WHEN elapsed_days<=90 THEN 3 ELSE 4 END AS age_band_order,
   snapshot_id||':'||row_index::text AS case_key
   FROM mart.case_snapshot ORDER BY row_index""",
 'RunAudit':"""SELECT snapshot_id,created_day_key,sr_type,source_rows,staged_rows,rejected_rows
    FROM mart.audit_snapshot ORDER BY created_day_key,sr_type""",
 'RawProfile':"""SELECT snapshot_id,coalesce(created_day::text,'Unknown') AS created_day_key,sr_type,
   count(*) AS raw_rows,count(*) FILTER(WHERE duplicate_class='true') AS duplicate_true,
   count(*) FILTER(WHERE duplicate_class='false') AS duplicate_false,
   count(*) FILTER(WHERE duplicate_class='unknown') AS duplicate_unknown,
   count(*) FILTER(WHERE duplicate_class='invalid_type') AS duplicate_invalid_type
   FROM mart.raw_snapshot GROUP BY snapshot_id,created_day,sr_type ORDER BY created_day,sr_type""",
 'Warnings':"""SELECT w.snapshot_id,w.row_index,w.sr_number,w.sr_type,c.created_day_key,
   w.status,c.outcome_label,w.analytic_state,w.warning_code,c.closed_date,c.last_modified_date,
   w.snapshot_id||':'||w.row_index::text AS case_key
   FROM mart.warning_snapshot w JOIN mart.case_snapshot c USING(snapshot_id,row_index)
   ORDER BY w.row_index,w.warning_code""",
 'Snapshot':"""SELECT snapshot_id,'28 Nov 2026 | observed snapshot' AS snapshot_label,
   as_of_local::text AS observed_local,extraction_started_at_utc::text AS extraction_started_utc,
   extraction_finished_at_utc::text AS extraction_ended_utc,cohort_start::text,cohort_end::text,
   analysis_timezone,raw_manifest_sha256 FROM cfg.observations JOIN cfg.snapshot USING(snapshot_id,as_of_local)""",
 'Date':"""SELECT d::date::text AS created_day_key,d::date AS calendar_date,
   to_char(d,'DD Mon YYYY') AS day_label,to_char(d,'YYYY-MM') AS creation_month
   FROM generate_series('2025-01-01'::date,'2025-01-31'::date,'1 day'::interval) d""",
 'ServiceType':"SELECT DISTINCT sr_type FROM mart.case_snapshot ORDER BY sr_type",
 'Outcome':"""SELECT * FROM (VALUES
  ('administrative_completed','Completed (administrative)',1),
  ('administrative_canceled','Canceled (administrative)',2),('open','Open (observed)',3),
  ('Unknown','Unknown / unmapped',4)) v(outcome_label,outcome_display,outcome_order)""",
 'DemoPolicy':"""SELECT * FROM (VALUES ('Unconfigured',NULL::numeric,0),
  ('3-day demonstration',3,1),('7-day demonstration',7,2),
  ('14-day demonstration',14,3),('30-day demonstration',30,4)) v(scenario_label,target_days,scenario_order)"""
}


def scalar(value):
    if value is None:return ''
    if type(value) is bool:return 'true' if value else 'false'
    if isinstance(value,(date,datetime)):return value.isoformat()
    return str(value)


def export(target):
    target=Path(target).resolve()
    if not target.is_relative_to(ROOT/'artifacts/private') or target.exists():
        raise ValueError('Use a new private snapshot directory')
    target.mkdir(parents=True)
    p=prepared_bundle(ROOT/'data/raw/smoke-2026-11-28-run001')
    files={}
    with psycopg.connect(**settings(),autocommit=True) as conn:
        with conn.transaction():
            conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            before=table_fingerprint(conn)
            reconciliation=verify_marts(conn,p,'smoke-2026-11-28-run001')
            for name,query in QUERIES.items():
                with conn.cursor(row_factory=dict_row) as cur:
                    rows=cur.execute(query).fetchall()
                    headers=[c.name for c in cur.description]
                if name=='Snapshot':
                    for row in rows:row['sql_exported_at_utc']=utc_now()
                    headers.append('sql_exported_at_utc')
                path=target/(name+'.csv')
                with path.open('x',encoding='utf-8',newline='') as handle:
                    writer=csv.writer(handle);writer.writerow(headers)
                    writer.writerows([[scalar(row[h]) for h in headers] for row in rows])
                files[name]={'file':path.name,'rows':len(rows),'sha256':sha256(path),'columns':headers,
                             'query':query,'sql_types':{h:str(type(rows[0][h]).__name__) if rows and rows[0][h] is not None else 'nullable' for h in headers}}
            if table_fingerprint(conn)!=before:raise ValueError('Export changed governed input tables')
    manifest={'exported_at_utc':utc_now(),'mode':'Private SQL snapshot; Power BI imports local CSV files',
              'database':'127.0.0.1:5542/service_ops','snapshot_id':'smoke-2026-11-28-run001',
              'source_manifest_sha256':p['manifest_sha256'],'files':files,
              'reconciliation':json_safe(reconciliation),'source_input_fingerprints':before,
              'scenario_values':'Illustrative disconnected assumptions; no City SLA; no source policy update',
              'date_dimension':'January calendar includes empty days for zero-data filter checks; raw cohort is one day'}
    write_json(target/'manifest.json',manifest)
    (target/'READY').write_text('Governed SQL export verified. Raw source files unchanged.\n',encoding='utf-8')
    print(json.dumps({'snapshot':str(target),'row_counts':{k:v['rows'] for k,v in files.items()}},indent=2))
    return manifest


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',required=True)
    export(parser.parse_args().out)
