"""Deploy/verify current-observation analytical views against immutable raw JSON."""
import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from service_operations.database import ROOT, prepared_bundle, settings, verify_loaded
from service_operations.mart_reference import source_cases, cohort_counts, outcome_counts, duplicate_counts
from service_operations.smoke import sha256, utc_now, verify_bundle, write_json

SQL_PATH = ROOT / 'sql/11_analytical_marts.sql'
SOURCE_TABLES = ['audit.project_identity','cfg.observations','cfg.snapshot','cfg.status_map',
                 'cfg.demo_policy','raw.requests','stg.requests','audit.row_warnings','audit.run_counts']


def table_fingerprint(conn):
    result = {}
    for name in SOURCE_TABLES:
        query = sql.SQL('SELECT to_jsonb(t) FROM {} t ORDER BY to_jsonb(t)::text').format(sql.Identifier(*name.split('.')))
        rows = [r[0] for r in conn.execute(query).fetchall()]
        body = json.dumps(rows,sort_keys=True,separators=(',',':')).encode('utf-8')
        result[name] = {'rows':len(rows),'sha256':hashlib.sha256(body).hexdigest()}
    return result


def install_views(conn):
    if conn.execute('SELECT project_name,schema_version FROM audit.project_identity').fetchall() != [('chicago-311',1)]:
        raise ValueError('Unexpected database project identity')
    if conn.execute('SELECT count(*) FROM cfg.snapshot').fetchone()[0] != 1:
        raise ValueError('Exactly one chosen observation is required')
    conn.execute(SQL_PATH.read_text(encoding='utf-8'))


def equal(actual, expected, label):
    if expected is None:
        if actual is not None: raise ValueError(f'{label}: missing value became a value')
    elif isinstance(expected,(Decimal,float)):
        if actual is None or abs(Decimal(str(actual))-Decimal(str(expected))) > Decimal('0.000000001'):
            raise ValueError(f'{label}: numeric mismatch')
    elif type(expected) is bool:
        if actual is not expected: raise ValueError(f'{label}: Boolean/unknown mismatch')
    elif actual != expected:
        raise ValueError(f'{label}: value/count mismatch')


def compare_fields(actual, expected, label):
    for field, value in expected.items():
        equal(actual[field],value,f'{label}.{field}')


def verify_marts(conn, prepared, snapshot_id):
    p = prepared
    verify_loaded(conn,p,snapshot_id)
    # The source oracle reads original JSON values; no SQL or helper rule evaluator.
    targets = {r[0]:r[1] for r in conn.execute('SELECT sr_type,target_days FROM cfg.demo_policy').fetchall()}
    reference = source_cases(p['records'],p['manifest'],p['review'],p['warnings'],targets)
    with conn.cursor(row_factory=dict_row) as cur:
        actual = cur.execute('SELECT * FROM mart.case_snapshot ORDER BY row_index').fetchall()
        if len(actual) != len(reference) or len({(r['snapshot_id'],r['sr_number']) for r in actual}) != len(reference):
            raise ValueError('Case mart grain/fanout mismatch')
        for i,(row,expected) in enumerate(zip(actual,reference)):
            if row['snapshot_id'] != snapshot_id: raise ValueError('Other observation leaked into case mart')
            compare_fields(row,expected,f'source row {i}')
        groups = defaultdict(list)
        source_groups = defaultdict(list)
        for i,row in enumerate(reference):
            key = (row['created_day'],row['sr_type'])
            groups[key].append(row);source_groups[key].append(p['records'][i])
        aggregates = cur.execute('SELECT * FROM mart.cohort_metrics ORDER BY created_day NULLS FIRST,sr_type NULLS FIRST').fetchall()
        if {(r['created_day'],r['sr_type']) for r in aggregates} != set(groups):
            raise ValueError('Cohort bucket keys differ from source')
        for row in aggregates:
            key = (row['created_day'],row['sr_type'])
            expected = {**cohort_counts(groups[key]),**duplicate_counts(source_groups[key])}
            compare_fields(row,expected,'cohort totals')
        outcomes = defaultdict(list)
        for row in reference: outcomes[(row['created_day'],row['sr_type'],row['outcome_label'])].append(row)
        outcome_rows = cur.execute('SELECT * FROM mart.outcome_metrics ORDER BY created_day NULLS FIRST,sr_type NULLS FIRST,outcome_label').fetchall()
        if {(r['created_day'],r['sr_type'],r['outcome_label']) for r in outcome_rows} != set(outcomes):
            raise ValueError('Administrative outcome groups differ from source')
        for row in outcome_rows:
            compare_fields(row,outcome_counts(outcomes[(row['created_day'],row['sr_type'],row['outcome_label'])]),'outcome statistics')
        warning_rows = cur.execute('SELECT * FROM mart.warning_snapshot ORDER BY row_index,warning_code').fetchall()
        if {(r['row_index'],r['warning_code']) for r in warning_rows} != p['warnings']:
            raise ValueError('Warning mart does not preserve original source warnings')
        for row in warning_rows:
            expected = reference[row['row_index']]
            compare_fields(row,{key:expected[key] for key in ['status','outcome_category','operational_flag','analytic_state']},'warning eligibility')
        months = defaultdict(list)
        for row in reference: months[(row['created_day'].replace(day=1),row['sr_type'])].append(row)
        monthly = cur.execute('SELECT * FROM mart.monthly_volume ORDER BY created_month NULLS FIRST,sr_type NULLS FIRST').fetchall()
        if {(r['created_month'],r['sr_type']) for r in monthly} != set(months): raise ValueError('Monthly keys mismatch')
        monthly_fields = ['raw_source_rows','staged_rows','operational_requests','timing_eligible_requests',
            'selected_cohort_open','completed_closed_requests','canceled_closed_requests','excluded_requests',
            'invalid_staged_rows','warning_rows','count_reconciliation_pass']
        for row in monthly:
            expected=cohort_counts(months[(row['created_month'],row['sr_type'])])
            compare_fields(row,{key:expected[key] for key in monthly_fields},'partial-month totals')
        bands = Counter()
        for row in reference:
            if row['analytic_state']=='open':
                n = next((i for i,upper in enumerate([7,30,90],1) if row['elapsed_days']<=upper),4)
                bands[(row['created_day'],row['sr_type'],n)] += 1
        band_rows = cur.execute('SELECT * FROM mart.open_age_bands ORDER BY band_order').fetchall()
        if {(r['created_day'],r['sr_type'],r['band_order']):r['open_requests'] for r in band_rows} != dict(bands):
            raise ValueError('Open-age bands differ from source')
        # Same supported date/type filters must select identical raw/staged populations.
        filter_checks = 0
        test_days = {key[0] for key in groups} | {date.fromisoformat(p['manifest']['start_inclusive'])-timedelta(days=1)}
        test_types = {key[1] for key in groups} | {'__NO_MATCH__'}
        for day in sorted(test_days):
            for kind in sorted(test_types):
                expected = groups.get((day,kind),[])
                sql_count = cur.execute('SELECT count(*) AS n FROM mart.case_snapshot WHERE created_day=%s AND sr_type=%s',(day,kind)).fetchone()['n']
                raw_count = cur.execute('SELECT count(*) AS n FROM mart.raw_snapshot WHERE created_day=%s AND sr_type=%s',(day,kind)).fetchone()['n']
                audit = cur.execute('SELECT raw_source_rows,staged_rows,count_reconciliation_pass FROM mart.cohort_metrics WHERE created_day=%s AND sr_type=%s',(day,kind)).fetchall()
                if sql_count != len(expected) or raw_count != len(expected): raise ValueError('Shared raw/case filter mismatch')
                if expected:
                    compare_fields(audit[0],{'raw_source_rows':len(expected),'staged_rows':len(expected),'count_reconciliation_pass':True},'shared audit filters')
                elif audit: raise ValueError('Empty cohort filter returned unexpected rows')
                filter_checks += 1
    return dict(snapshot_id=snapshot_id,source_rows_compared=len(reference),
        case_grain_unique=True,all_case_eligibility_and_duration_fields_match=True,
        cohort_totals=aggregates,outcome_totals_and_percentiles=outcome_rows,partial_month_volume=monthly,
        open_age_bands=band_rows,warnings_preserved=len(warning_rows),shared_filter_checks=filter_checks,
        count_reconciliation_pass=True,percentile_absolute_tolerance_days='0.000000001',
        no_city_sla_assumed=True,source_dates_remain_floating=True)


def deploy(conn, prepared, snapshot_id):
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('chicago-311-ingestion-v1'))")
        verify_loaded(conn,prepared,snapshot_id)
        before=table_fingerprint(conn)
        install_views(conn)
        result=verify_marts(conn,prepared,snapshot_id)
        if table_fingerprint(conn)!=before: raise ValueError('Mart deployment altered source/staging/config/audit rows')
    return result,before


def json_safe(value):
    if isinstance(value,dict): return {k:json_safe(v) for k,v in value.items()}
    if isinstance(value,list): return [json_safe(v) for v in value]
    if isinstance(value,(date,datetime)): return value.isoformat()
    if isinstance(value,Decimal): return str(value)
    return value


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['build','verify'])
    parser.add_argument('bundle')
    parser.add_argument('--snapshot-id',required=True)
    parser.add_argument('--out',required=True,help='New evidence directory within artifacts/private')
    args=parser.parse_args()
    out=Path(args.out).resolve()
    if not out.is_relative_to(ROOT/'artifacts/private') or out.exists(): parser.error('Use a new private evidence directory')
    out.mkdir(parents=True)
    try:
        p=prepared_bundle(args.bundle)
        with psycopg.connect(**settings(),autocommit=True) as conn:
            if args.command=='build': result,before=deploy(conn,p,args.snapshot_id)
            else:
                with conn.transaction():
                    conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                    before=table_fingerprint(conn);result=verify_marts(conn,p,args.snapshot_id)
        with psycopg.connect(**settings(),autocommit=True) as conn:
            with conn.transaction():
                conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                fresh=verify_marts(conn,p,args.snapshot_id)
                if fresh!=result or table_fingerprint(conn)!=before:
                    raise ValueError('Fresh-connection results or input table fingerprints changed')
        result.update(checked_at_utc=utc_now(),fresh_connection_matches=True,
            input_table_fingerprints_unchanged=before,raw_bundle=verify_bundle(args.bundle),
            code_sha256={name:sha256(ROOT/name) for name in [
                'sql/11_analytical_marts.sql','service_operations/marts.py','service_operations/mart_reference.py']})
        write_json(out/'verification.json',json_safe(result))
        (out/'COMPLETE').write_text('Source-reconciled analytical marts; smoke cohort only.\n',encoding='utf-8')
        print(json.dumps(json_safe(result),indent=2))
    except Exception as error:
        write_json(out/'FAILURE.json',{'failed_at_utc':utc_now(),'error':f'{type(error).__name__}: {error}'})
        raise


if __name__=='__main__': main()
