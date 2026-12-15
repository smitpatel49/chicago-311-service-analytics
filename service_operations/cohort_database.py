"""WA06 verified collection to guarded, isolated PostgreSQL governed views."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from itertools import zip_longest
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from service_operations import cohort_collection as col, cohort_csv as cc, public_csv as pc
from service_operations.csv_database import hash_value, serialized, read_wire, utc_window
from service_operations.database import settings
from service_operations.mart_reference import source_cases
from service_operations.smoke import FIELDS, floating

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / 'sql/03_cohort_ingestion.sql'
REVIEW = ROOT / 'config/cohort_ingestion_review.json'
VERSION = 'cohort-database-1'

def test_settings(database):
    if not re.fullmatch(r'service_ops_test_wa06_[a-z0-9_]+', database or ''):
        raise ValueError('Wider writes require a named Chicago WA06 TEST database')
    return settings(database=database)

def guard(conn):
    if conn.info.host != '127.0.0.1' or conn.info.port != 5542 or not re.fullmatch(r'service_ops_test_wa06_[a-z0-9_]+', conn.info.dbname or ''):
        raise ValueError('Refusing wider writes outside Chicago localhost:5542 WA06 test database')

def review_config(path=REVIEW):
    value = pc.read_json(path)
    # Exact, versioned local interpretation; changes require explicit implementation.
    expected = pc.read_json(REVIEW)
    if serialized(value) != serialized(expected) or value['representation_version'] != VERSION:
        raise ValueError('Unsupported wider status/clock review')
    if value['observation_clock'] != 'selected_source_interval_end' or value['analysis_timezone'] != 'America/Chicago':
        raise ValueError('Unsupported wider observation clock')
    mapping = {'Completed':{'is_terminal':True,'outcome_category':'administrative_completed'},
               'Canceled':{'is_terminal':True,'outcome_category':'administrative_canceled'},
               'Open':{'is_terminal':False,'outcome_category':'open'}}
    if serialized(value['status_map']) != serialized(mapping) or value['targets_configured'] is not False or value['atomic_snapshot_guaranteed'] is not False:
        raise ValueError('Unsupported wider mapping or guarantee')
    return value

def typed(cells):
    """Strict acquired-data parser. Failed structural validation blocks the load."""
    if len(cells) != len(FIELDS): raise ValueError('Invalid acquired record width')
    result = {}
    for name, text in zip(FIELDS, cells):
        if type(text) is not str or '\0' in text: raise ValueError('Invalid acquired text')
        value = None if text == '' else text
        if value is not None:
            if name in ('created_date','closed_date','last_modified_date'): value = floating(value)
            elif name in ('duplicate','legacy_record'):
                if text not in ('true','false'): raise ValueError('Invalid acquired boolean')
                value = text == 'true'
            elif name == 'community_area':
                number = Decimal(text)
                if not number.is_finite() or number != number.to_integral_value() or not -(2**31) <= number < 2**31:
                    raise ValueError('Invalid acquired integer')
                value = int(number)
        result[name] = value
    if not result['sr_number'] or not result['sr_number'].strip(): raise ValueError('Missing source key')
    return result

def prepare_collection(root, review_path=REVIEW):
    root = Path(root).resolve()
    if root.is_symlink() or any(p.is_symlink() for p in root.iterdir()): raise ValueError('Symlink input refused')
    col.verify(root)
    m = pc.read_json(root / 'manifest.json')
    profile = pc.read_json(root / 'profile.json')
    review = review_config(review_path)
    intervals = []; raw = []; warnings = []; expected = {}; fingerprints = {}
    def freeze(folder):
        for file in folder.iterdir():
            if file.is_symlink() or not file.is_file(): raise ValueError('Unexpected input member')
            fingerprints[str(file)] = pc.digest(file)
    freeze(root)
    for entry in m['inputs']:
        path = (ROOT / entry['bundle']).resolve()
        if not path.is_relative_to(ROOT / 'data/raw') or path.is_symlink(): raise ValueError('Unapproved raw path')
        meta = pc.read_json(path / 'manifest.json')
        freeze(path)
        first, last = utc_window(meta)
        intervals.append(dict(bundle=entry['bundle'],manifest_sha256=entry['manifest_sha256'],source_manifest=meta,
                              extraction_started_at_utc=first,extraction_finished_at_utc=last,
                              as_of_local=last.astimezone(ZoneInfo('America/Chicago')).replace(tzinfo=None)))
        validation = pc.read_json(path / 'validation.json')
        for index, cells in enumerate(read_wire(path / 'requests.csv')):
            values = typed(cells)
            raw.append((entry['bundle'],index,values['sr_number'],serialized(cells)))
            key = values['sr_number']; old = expected.get(key)
            source = dict(sr_number=key,bundle=entry['bundle'],row_index=index)
            if old is None:
                expected[key] = (cells,source)
            elif old[0] != cells:
                a,b = old[0][7],cells[7]
                if not a or not b or floating(a) == floating(b): raise ValueError('Unresolved source version')
                if floating(b) > floating(a): expected[key] = (cells,source)
        warnings.extend((entry['bundle'],w['row_index'],code) for w in validation['warnings'] for code in w['codes'])
    lineage = {}
    for line in (root / 'selected-provenance.jsonl').read_text(encoding='utf-8').splitlines():
        item = json.loads(line)
        if item['sr_number'] in lineage: raise ValueError('Repeated selected lineage')
        lineage[item['sr_number']] = item
    if lineage != {key: value[1] for key,value in expected.items()}: raise ValueError('Selected provenance differs from source version policy')
    requests = []; buckets = Counter()
    for index, cells in enumerate(read_wire(root / 'selected-records.csv')):
        value = typed(cells); key = value['sr_number']
        if key not in expected or cells != expected[key][0]: raise ValueError('Selected source contents differ')
        source = lineage[key]
        requests.append(dict(selected_index=index,bundle=source['bundle'],row_index=source['row_index'],**value))
        buckets[(value['created_date'].date().isoformat() if value['created_date'] else 'Unknown',
                 'known:'+value['sr_type'] if value['sr_type'] and value['sr_type'].strip() else 'Unknown')] += 1
    for index, kind in enumerate(cc.TYPES):
        _, validation = cc.validate_csv(root / f'type-{index}.csv',m['start_inclusive'],m['end_exclusive'],kind)
        if validation != profile['profile_by_type'][kind]: raise ValueError('Selected profile/warning records differ')
    if any(pc.digest(Path(file)) != digest for file,digest in fingerprints.items()): raise ValueError('Input changed during preflight')
    return dict(manifest=m,manifest_sha256=pc.digest(root/'manifest.json'),selected_sha256=pc.digest(root/'selected-records.csv'),
                observation_identity_sha256=hash_value(dict(selected_sha256=pc.digest(root/'selected-records.csv'),inputs=sorted(e['manifest_sha256'] for e in m['inputs']))),
                review=review,review_sha256=hash_value(review),intervals=intervals,raw=sorted(raw),requests=requests,
                warnings=sorted(warnings),buckets=[(day,kind,n,n,0) for (day,kind),n in sorted(buckets.items())],
                profile=profile,input_sha256=fingerprints)

def reference_cases(p):
    """Independent Python business rules, evaluated against each source clock."""
    groups = defaultdict(list); lookup = {}; warning_map = defaultdict(list)
    for bundle,index,code in p['warnings']: warning_map[(bundle,index)].append(code)
    for row in p['requests']: groups[row['bundle']].append(row)
    for interval in p['intervals']:
        members = groups[interval['bundle']]
        records = [{k:(v.isoformat() if isinstance(v,datetime) else v) for k,v in r.items() if k in FIELDS} for r in members]
        warns = [(index,code) for index,r in enumerate(members) for code in warning_map[(r['bundle'],r['row_index'])]]
        cases = source_cases(records,{'extraction_finished_at_utc':interval['extraction_finished_at_utc'].isoformat()},p['review'],warns)
        for row,case in zip(members,cases):
            case['selected_index'] = row['selected_index']; lookup[row['selected_index']] = case
    return [lookup[i] for i in range(len(p['requests']))]

def initialize(conn):
    guard(conn)
    if conn.execute("SELECT to_regclass('cohort_ingest.identity')").fetchone()[0]:
        if conn.execute('SELECT project,version,schema_sha256 FROM cohort_ingest.identity').fetchall() != [('chicago-311-cohort-test',1,pc.digest(SCHEMA))]:
            raise ValueError('Wider schema identity/hash differs; no silent migration')
        return
    count = conn.execute("""SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'
      AND c.relkind IN ('r','v','m','f','p')""").fetchone()[0]
    if count: raise ValueError('Refusing a nonempty foreign wider database')
    conn.execute(SCHEMA.read_text(encoding='utf-8'))
    conn.execute('INSERT INTO cohort_ingest.identity VALUES(TRUE,%s,1,%s)',('chicago-311-cohort-test',pc.digest(SCHEMA)))

def verify_loaded(conn,p,snapshot_id):
    guard(conn)
    with conn.cursor(row_factory=dict_row) as cur:
        meta = cur.execute('SELECT * FROM cohort_ingest.cohorts WHERE snapshot_id=%s',(snapshot_id,)).fetchone()
        expected = dict(manifest_sha256=p['manifest_sha256'],selected_sha256=p['selected_sha256'],observation_identity_sha256=p['observation_identity_sha256'],source_manifest=p['manifest'],
                        review_config=p['review'],review_sha256=p['review_sha256'],adapter_version=VERSION)
        if not meta or any(serialized(meta[k]) != serialized(v) for k,v in expected.items()): raise ValueError('Stored cohort metadata differs')
        intervals = cur.execute('SELECT bundle,manifest_sha256,source_manifest,extraction_started_at_utc,extraction_finished_at_utc,as_of_local FROM cohort_ingest.intervals WHERE snapshot_id=%s ORDER BY bundle COLLATE "C"',(snapshot_id,)).fetchall()
        if intervals != sorted(p['intervals'],key=lambda r:r['bundle']): raise ValueError('Stored interval metadata/clock differs')
        # Byte payloads retain exact parsed cell strings. External CSV retains quoting.
        cur.execute('SELECT bundle,row_index,sr_number,wire_cells_utf8 FROM cohort_ingest.raw_rows WHERE snapshot_id=%s ORDER BY bundle COLLATE "C",row_index',(snapshot_id,))
        for actual,expected_row in zip_longest(cur,p['raw']):
            if actual is None or expected_row is None or tuple(actual.values()) != expected_row: raise ValueError('Stored raw cells differ')
        cur.execute('SELECT selected_index,bundle,row_index,'+','.join(FIELDS)+' FROM cohort_ingest.requests WHERE snapshot_id=%s ORDER BY selected_index',(snapshot_id,))
        for actual,expected_row in zip_longest(cur,p['requests']):
            if actual != expected_row: raise ValueError('Stored selected typed values/lineage differ')
        actual = cur.execute('SELECT bundle,row_index,code FROM cohort_ingest.warnings WHERE snapshot_id=%s ORDER BY bundle COLLATE "C",row_index,code COLLATE "C"',(snapshot_id,)).fetchall()
        if [tuple(w.values()) for w in actual] != p['warnings']: raise ValueError('Stored warning records differ')
        buckets = cur.execute('SELECT created_day_key,service_type_key,source_rows,staged_rows,rejected_rows FROM cohort_ingest.run_counts WHERE snapshot_id=%s',(snapshot_id,)).fetchall()
        if sorted(tuple(r.values()) for r in buckets) != p['buckets']: raise ValueError('Stored audit buckets differ')
        # Evaluate independent Python rules for every selected record, including flags,
        # unknown states, per-batch clocks, warning sets and nominal-day durations.
        refs = reference_cases(p)
        cur.execute('SELECT * FROM cohort_ingest.case_snapshot WHERE snapshot_id=%s ORDER BY selected_index',(snapshot_id,))
        for actual,ref in zip_longest(cur,refs):
            if actual is None or ref is None: raise ValueError('Case grain/fanout differs')
            for key in ('selected_index','sr_number','is_terminal','outcome_category','operational_flag','analytic_reason','analytic_state','timing_eligible','demo_threshold_eligible','demo_threshold_breached','warning_codes','has_warning'):
                if actual[key] != ref[key]: raise ValueError('SQL/Python wider eligibility differs: '+key)
            a,b = actual['elapsed_days'],ref['elapsed_days']
            if (a is None) != (b is None) or (a is not None and abs(a-b)>Decimal('1e-12')): raise ValueError('SQL/Python per-interval duration differs')
        for interval in p['intervals']:
            sql_local = cur.execute("SELECT %s::timestamptz AT TIME ZONE 'America/Chicago' AS local",(interval['extraction_finished_at_utc'],)).fetchone()['local']
            if sql_local != interval['as_of_local']: raise ValueError('SQL/Python interval clock differs')
        filtered = cur.execute('SELECT * FROM cohort_ingest.filter_counts WHERE snapshot_id=%s',(snapshot_id,)).fetchall()
        by_bucket = defaultdict(list)
        for r in refs:
            by_bucket[(r['created_day'].isoformat() if r['created_day'] else 'Unknown','known:'+r['sr_type'] if r['sr_type'] and r['sr_type'].strip() else 'Unknown')].append(r)
        if len(filtered) != len(by_bucket): raise ValueError('Filter grain differs')
        for row in filtered:
            members = by_bucket[(row['created_day_key'],row['service_type_key'])]
            counts = dict(source_rows=len(members),staged_rows=len(members),rejected_rows=0,case_rows=len(members),
                operational_requests=sum(r['operational_flag']==1 for r in members),timing_eligible_requests=sum(r['timing_eligible'] for r in members),
                completed_closed_requests=sum(r['timing_eligible'] and r['outcome_category']=='administrative_completed' for r in members),
                canceled_closed_requests=sum(r['timing_eligible'] and r['outcome_category']=='administrative_canceled' for r in members),
                selected_cohort_open=sum(r['analytic_state']=='open' for r in members),invalid_staged_rows=sum(r['analytic_state']=='invalid' for r in members),
                warning_rows=sum(r['has_warning'] for r in members))
            if any(row[k] != v for k,v in counts.items()): raise ValueError('Filtered SQL count reconciliation differs')
            if abs(row['quality_exception_share']-Decimal(counts['invalid_staged_rows'])/len(members))>Decimal('1e-12'): raise ValueError('Quality denominator differs')
        summary = cur.execute('SELECT * FROM cohort_ingest.cohort_summary WHERE snapshot_id=%s',(snapshot_id,)).fetchone()
        if summary is None: summary = dict(snapshot_id=snapshot_id,staged_rows=0)
        if summary['staged_rows'] != len(refs): raise ValueError('Summary grain differs')
        if refs:
            summary_expected = dict(operational_requests=sum(r['operational_flag']==1 for r in refs),
                excluded_requests=sum(r['operational_flag']==0 for r in refs),unknown_operational_requests=sum(r['operational_flag'] is None for r in refs),
                invalid_staged_rows=sum(r['analytic_state']=='invalid' for r in refs),timing_eligible_requests=sum(r['timing_eligible'] for r in refs),
                completed_closed_requests=sum(r['timing_eligible'] and r['outcome_category']=='administrative_completed' for r in refs),
                canceled_closed_requests=sum(r['timing_eligible'] and r['outcome_category']=='administrative_canceled' for r in refs),
                selected_cohort_open=sum(r['analytic_state']=='open' for r in refs),warning_rows=sum(r['has_warning'] for r in refs),
                warning_entries=sum(len(r['warning_codes']) for r in refs),threshold_eligible_requests=0,demo_breach_rate=None)
            if any(summary[k] != v for k,v in summary_expected.items()): raise ValueError('Cohort summary reconciliation differs')
            if abs(summary['quality_exception_share']-Decimal(summary_expected['invalid_staged_rows'])/len(refs))>Decimal('1e-12'): raise ValueError('Summary quality denominator differs')
        outcomes = cur.execute('SELECT * FROM cohort_ingest.outcome_summary WHERE snapshot_id=%s ORDER BY sr_type,outcome_category',(snapshot_id,)).fetchall()
        expected_outcomes = defaultdict(lambda:[0,0,0,0])
        for r in refs:
            values = expected_outcomes[(r['sr_type'],r['outcome_category'] or 'Unknown')]
            for i,v in enumerate((1,r['operational_flag']==1,r['timing_eligible'],r['has_warning'])): values[i] += v
        if {(r['sr_type'],r['outcome_category']):[r[k] for k in ['staged_rows','operational_requests','timing_eligible_requests','warning_rows']] for r in outcomes} != dict(expected_outcomes):
            raise ValueError('Separated outcome totals differ')
    return dict(acquired_raw_rows=len(p['raw']),unique_selected_rows=len(p['requests']),parser_reject_rows=0,
                observed_warning_rows=len({(b,i) for b,i,_ in p['warnings']}),observed_warning_entries=len(p['warnings']),
                cohort_summary=summary,outcomes=outcomes,filter_buckets_verified=len(filtered),
                all_raw_typed_lineage_warning_records_match=True,SQL_Python_every_case_eligibility_and_duration_match=True,
                per_source_interval_clocks_match=True)

def load(conn,p,snapshot_id,*,fault=None):
    guard(conn)
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,100}',snapshot_id): raise ValueError('Invalid cohort snapshot ID')
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('chicago-311-cohort-v1'))")
        initialize(conn)
        old = conn.execute('SELECT manifest_sha256,review_sha256 FROM cohort_ingest.cohorts WHERE snapshot_id=%s',(snapshot_id,)).fetchone()
        if old:
            if old != (p['manifest_sha256'],p['review_sha256']): raise ValueError('Snapshot ID identifies a different immutable cohort/review')
            return dict(action='verified_no_op',**verify_loaded(conn,p,snapshot_id))
        conn.execute('INSERT INTO cohort_ingest.cohorts(snapshot_id,manifest_sha256,selected_sha256,observation_identity_sha256,source_manifest,review_config,review_sha256,adapter_version) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)',
                     (snapshot_id,p['manifest_sha256'],p['selected_sha256'],p['observation_identity_sha256'],Jsonb(p['manifest']),Jsonb(p['review']),p['review_sha256'],VERSION))
        for r in p['intervals']:
            conn.execute('INSERT INTO cohort_ingest.intervals VALUES(%s,%s,%s,%s,%s,%s,%s)',(snapshot_id,r['bundle'],r['manifest_sha256'],Jsonb(r['source_manifest']),r['extraction_started_at_utc'],r['extraction_finished_at_utc'],r['as_of_local']))
        with conn.cursor() as cur:
            with cur.copy('COPY cohort_ingest.raw_rows FROM STDIN') as cp:
                for r in p['raw']: cp.write_row((snapshot_id,*r))
            with cur.copy('COPY cohort_ingest.requests FROM STDIN') as cp:
                for r in p['requests']: cp.write_row((snapshot_id,r['selected_index'],r['bundle'],r['row_index'],*(r[k] for k in FIELDS)))
            if fault: fault('after_copy')
            with cur.copy('COPY cohort_ingest.warnings FROM STDIN') as cp:
                for r in p['warnings']: cp.write_row((snapshot_id,*r))
            with cur.copy('COPY cohort_ingest.run_counts FROM STDIN') as cp:
                for r in p['buckets']: cp.write_row((snapshot_id,*r))
        if fault: fault('after_audit')
        result = verify_loaded(conn,p,snapshot_id)
    return dict(action='loaded',**result)

def json_safe(value):
    if isinstance(value,Decimal): return str(value)
    if isinstance(value,datetime): return value.isoformat()
    raise TypeError(type(value).__name__)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('collection');parser.add_argument('--snapshot-id',required=True)
    parser.add_argument('--database',required=True);parser.add_argument('--out',required=True)
    args = parser.parse_args();config = test_settings(args.database);out = Path(args.out).resolve()
    if out.exists() or not out.is_relative_to(ROOT/'artifacts/private'): parser.error('Use new private audit output')
    p = prepare_collection(args.collection)
    with psycopg.connect(**config,autocommit=True) as conn: result = load(conn,p,args.snapshot_id)
    with psycopg.connect(**config,autocommit=True) as conn: result['fresh_connection'] = verify_loaded(conn,p,args.snapshot_id)
    result.update(database=args.database,snapshot_id=args.snapshot_id,adapter_version=VERSION,checked_at_utc=pc.now(),
                  code_sha256={str(path.relative_to(ROOT)):pc.digest(path) for path in [Path(__file__),SCHEMA,REVIEW]},
                  input_sha256=p['input_sha256'])
    out.parent.mkdir(parents=True,exist_ok=True)
    out.write_text(json.dumps(result,indent=2,default=json_safe)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in result.items() if k not in ('input_sha256','fresh_connection','outcomes')},indent=2,default=json_safe))

if __name__ == '__main__': main()
