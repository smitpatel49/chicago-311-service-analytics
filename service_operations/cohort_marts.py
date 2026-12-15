"""WA06 versioned analytical views and independent aggregate reconciliation."""
import argparse
from collections import defaultdict
from decimal import Decimal
import json
from pathlib import Path

import psycopg

from psycopg.rows import dict_row

from service_operations import cohort_database as db, public_csv as pc
from service_operations.mart_reference import outcome_counts

SCHEMA = db.ROOT / 'sql/12_cohort_marts.sql'

def build(conn):
    db.guard(conn)
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('chicago-311-cohort-v1'))")
        db.initialize(conn)
        if conn.execute("SELECT to_regclass('cohort_ingest.mart_identity')").fetchone()[0]:
            if conn.execute('SELECT sql_sha256 FROM cohort_ingest.mart_identity').fetchall() != [(pc.digest(SCHEMA),)]:
                raise ValueError('Governed wider mart version differs; no silent migration')
            return 'verified_no_op'
        conn.execute(SCHEMA.read_text(encoding='utf-8'))
        conn.execute('CREATE TABLE cohort_ingest.mart_identity(singleton BOOLEAN PRIMARY KEY CHECK(singleton),sql_sha256 TEXT NOT NULL)')
        conn.execute('INSERT INTO cohort_ingest.mart_identity VALUES(TRUE,%s)',(pc.digest(SCHEMA),))
    return 'built'

def same_values(actual,expected):
    for key,value in expected.items():
        if isinstance(value,Decimal):
            if actual[key] is None or abs(Decimal(str(actual[key]))-value)>Decimal('1e-8'):
                raise ValueError('Aggregate numeric differs: '+key)
        elif actual[key] != value: raise ValueError('Aggregate differs: '+key)

def verify(conn,p,snapshot_id):
    db.guard(conn)
    refs=db.reference_cases(p)
    outcomes=defaultdict(list);months=defaultdict(list);bands=defaultdict(list);duplicates=defaultdict(list)
    for r in refs:
        key=(r['created_day'],r['sr_type'])
        outcomes[(*key,r['outcome_label'])].append(r)
        month=r['created_day'].replace(day=1) if r['created_day'] else None
        months[(month,r['sr_type'])].append(r)
        if r['analytic_state']=='open':
            band=1 if r['elapsed_days']<=7 else 2 if r['elapsed_days']<=30 else 3 if r['elapsed_days']<=90 else 4
            bands[(*key,band)].append(r)
    for r in p['requests']:
        duplicates[(r['created_date'].date() if r['created_date'] else None,r['sr_type'])].append(r)
    with conn.cursor(row_factory=dict_row) as cur:
        actual=cur.execute('SELECT * FROM cohort_ingest.outcome_metrics WHERE snapshot_id=%s',(snapshot_id,)).fetchall()
        if len(actual)!=len(outcomes): raise ValueError('Outcome metric grain differs')
        for row in actual: same_values(row,outcome_counts(outcomes[(row['created_day'],row['sr_type'],row['outcome_label'])]))
        actual=cur.execute('SELECT * FROM cohort_ingest.monthly_volume WHERE snapshot_id=%s',(snapshot_id,)).fetchall()
        if len(actual)!=len(months): raise ValueError('Monthly grain differs')
        for row in actual:
            members=months[(row['created_month'],row['sr_type'])]
            expected=dict(selected_source_rows=len(members),staged_rows=len(members),
                operational_requests=sum(r['operational_flag']==1 for r in members),excluded_requests=sum(r['operational_flag']==0 for r in members),
                unknown_operational_requests=sum(r['operational_flag'] is None for r in members),invalid_staged_rows=sum(r['analytic_state']=='invalid' for r in members),
                timing_eligible_requests=sum(r['timing_eligible'] for r in members),selected_cohort_open=sum(r['analytic_state']=='open' for r in members),
                completed_closed_requests=sum(r['timing_eligible'] and r['outcome_category']=='administrative_completed' for r in members),
                canceled_closed_requests=sum(r['timing_eligible'] and r['outcome_category']=='administrative_canceled' for r in members),
                warning_rows=sum(r['has_warning'] for r in members))
            same_values(row,expected)
        actual=cur.execute('SELECT * FROM cohort_ingest.open_age_bands WHERE snapshot_id=%s',(snapshot_id,)).fetchall()
        if len(actual)!=len(bands): raise ValueError('Open-band grain differs')
        labels={1:'0_to_7_days',2:'over_7_to_30_days',3:'over_30_to_90_days',4:'over_90_days'}
        for row in actual:
            members=bands[(row['created_day'],row['sr_type'],row['band_order'])]
            same_values(row,dict(open_requests=len(members),warning_rows=sum(r['has_warning'] for r in members),age_band=labels[row['band_order']]))
        actual=cur.execute('SELECT * FROM cohort_ingest.duplicate_profile WHERE snapshot_id=%s',(snapshot_id,)).fetchall()
        if len(actual)!=len(duplicates): raise ValueError('Duplicate grain differs')
        for row in actual:
            members=duplicates[(row['created_day'],row['sr_type'])]
            n=sum(r['duplicate'] is True for r in members)
            same_values(row,dict(selected_source_rows=len(members),source_duplicate_rows=n,
                source_nonduplicate_rows=sum(r['duplicate'] is False for r in members),unknown_duplicate_rows=sum(r['duplicate'] is None for r in members),
                source_duplicate_share=Decimal(n)/len(members)))
        warning_expected=[(r['selected_index'],code) for r in refs for code in r['warning_codes']]
        actual=cur.execute('SELECT selected_index,warning_code FROM cohort_ingest.warning_snapshot WHERE snapshot_id=%s ORDER BY selected_index,warning_code',(snapshot_id,)).fetchall()
        if [tuple(r.values()) for r in actual]!=warning_expected: raise ValueError('Warning detail identity/count differs')
        detail=cur.execute("SELECT selected_index FROM cohort_ingest.quality_exceptions WHERE snapshot_id=%s ORDER BY selected_index",(snapshot_id,)).fetchall()
        if [r['selected_index'] for r in detail]!=[r['selected_index'] for r in refs if r['has_warning'] or r['analytic_state']=='invalid' or r['operational_flag'] is None]:
            raise ValueError('Quality detail identities differ')
    return dict(status='PASS',outcome_metric_buckets=len(outcomes),monthly_type_buckets=len(months),
                open_age_buckets=len(bands),duplicate_profile_buckets=len(duplicates),warning_detail_entries=len(warning_expected),
                completed_canceled_percentiles_separate=True,independent_counts_percentiles_age_bands_and_duplicate_denominators_match=True,
                nominal_day_precision_tolerance='1e-8',SQL_sha256=pc.digest(SCHEMA))

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('collection');parser.add_argument('--snapshot-id',required=True)
    parser.add_argument('--database',required=True);parser.add_argument('--out',required=True)
    args=parser.parse_args();config=db.test_settings(args.database);out=Path(args.out).resolve()
    if out.exists() or not out.is_relative_to(db.ROOT/'artifacts/private'):parser.error('Use new private audit output')
    p=db.prepare_collection(args.collection)
    with psycopg.connect(**config,autocommit=True) as conn:
        # Refuse unverified or incomplete staging before analytical publication.
        loaded=db.verify_loaded(conn,p,args.snapshot_id)
        action=build(conn)
    with psycopg.connect(**config,autocommit=True) as conn:result=verify(conn,p,args.snapshot_id)
    result.update(action=action,database=args.database,snapshot_id=args.snapshot_id,checked_at_utc=pc.now(),
                  loader_counts=loaded['cohort_summary'],code_sha256=pc.digest(__file__))
    out.parent.mkdir(parents=True,exist_ok=True)
    with out.open('x',encoding='utf-8') as f:f.write(json.dumps(result,indent=2,default=db.json_safe)+'\n')
    print(json.dumps(result,indent=2,default=db.json_safe))

if __name__=='__main__':main()
