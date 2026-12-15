"""Isolated, atomic and idempotent loading of a reviewed, immutable smoke bundle."""
import argparse
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from service_operations.smoke import FIELDS, floating, sha256, verify_bundle, write_json

ROOT = Path(__file__).resolve().parents[1]
REVIEW = ROOT / 'config/status_clock_review.json'


def settings(env_path=ROOT / '.env', database=None):
    """Read only this project's local credentials; refuse commerce port/database."""
    values = {}
    for line in Path(env_path).read_text(encoding='utf-8').splitlines():
        if line.strip() and not line.lstrip().startswith('#'):
            key, value = line.split('=', 1)
            values[key.strip()] = value.strip()
    name = database or values.get('PGDATABASE')
    if (values.get('PGHOST') != '127.0.0.1' or values.get('PGPORT') != '5542'
            or values.get('PGDATABASE') != 'service_ops'
            or not (name == 'service_ops' or re.fullmatch(r'service_ops_test_[a-z0-9_]+', name or ''))):
        raise ValueError('Only Chicago localhost:5542/service_ops or a named isolated test database is allowed')
    if not values.get('PGPASSWORD'):
        raise ValueError('Chicago database password is missing')
    return dict(host='127.0.0.1', port=5542, dbname=name, user=values.get('PGUSER', 'analyst'),
                password=values['PGPASSWORD'], connect_timeout=10,
                application_name='chicago-311-loader', options='-c timezone=UTC')


def prepared_bundle(bundle, review_path=REVIEW):
    bundle = Path(bundle)
    verify_bundle(bundle)
    manifest = json.loads((bundle / 'manifest.json').read_text(encoding='utf-8'))
    records = json.loads((bundle / 'requests.json').read_text(encoding='utf-8'))
    validation = json.loads((bundle / 'validation.json').read_text(encoding='utf-8'))
    review = json.loads(Path(review_path).read_text(encoding='utf-8'))
    mapping = review['status_map']
    if (review['analysis_timezone'] != 'America/Chicago'
            or review['convert_source_dates_to_utc'] is not False
            or review['as_of_utc_field'] != 'extraction_finished_at_utc'):
        raise ValueError('Clock review differs from implemented floating-source convention')
    for status, value in mapping.items():
        if type(value.get('is_terminal')) is not bool:
            raise ValueError(f'Explicit Boolean terminal mapping required: {status}')
    if mapping.get('Canceled', {}).get('outcome_category') != 'administrative_canceled':
        raise ValueError('Canceled must remain a separate administrative outcome')
    start = datetime.fromisoformat(manifest['extraction_started_at_utc'])
    end = datetime.fromisoformat(manifest['extraction_finished_at_utc'])
    if start.tzinfo is None or end.tzinfo is None or start > end:
        raise ValueError('A valid aware UTC observation window is required')
    zone = ZoneInfo('America/Chicago')
    as_of = end.astimezone(zone).replace(tzinfo=None)
    typed = []
    for row in records:
        status = row.get('status')
        if status not in mapping:
            raise ValueError('Unreviewed status in bounded smoke: no default mapping applied')
        parsed = {field: (floating(row[field]) if row.get(field) is not None else None)
                  for field in ['created_date', 'last_modified_date', 'closed_date']}
        created, modified, closed = (parsed[f] for f in ['created_date', 'last_modified_date', 'closed_date'])
        terminal = mapping[status]['is_terminal']
        if (created is None or created > as_of or
                (closed is not None and (closed < created or closed > as_of)) or
                (modified is not None and (modified < created or modified > as_of)) or
                (terminal and closed is None) or (not terminal and closed is not None)):
            raise ValueError('Status/date gate failed; source values retained without repair')
        # Review DST ambiguity without assigning offsets to source timestamps.
        for stamp in parsed.values():
            if stamp is not None:
                first, second = stamp.replace(tzinfo=zone, fold=0), stamp.replace(tzinfo=zone, fold=1)
                roundtrip = first.astimezone(timezone.utc).astimezone(zone).replace(tzinfo=None)
                if first.utcoffset() != second.utcoffset() or roundtrip != stamp:
                    raise ValueError('Ambiguous/nonexistent source local time requires explicit review')
        values = {field: row.get(field) for field in FIELDS}
        values.update(parsed)
        if values['community_area'] is not None:
            values['community_area'] = int(Decimal(str(values['community_area'])))
        typed.append(values)
    warnings = {(w['row_index'], code) for w in validation['warnings'] for code in w['codes']}
    computed = {(i, 'modified_before_closed') for i, row in enumerate(typed)
                if row['last_modified_date'] and row['closed_date']
                and row['last_modified_date'] < row['closed_date']}
    if {w for w in warnings if w[1] == 'modified_before_closed'} != computed:
        raise ValueError('Modification-before-closure warnings differ from preserved source audit')
    return dict(bundle=bundle, manifest=manifest, records=records, typed=typed,
                validation=validation, review=review, as_of_local=as_of,
                started=start, ended=end, warnings=warnings,
                manifest_sha256=sha256(bundle / 'manifest.json'),
                requests_sha256=sha256(bundle / 'requests.json'),
                review_sha256=sha256(review_path))


def initialize(conn):
    """Refuse an existing foreign database rather than adopting its tables."""
    database = conn.execute('SELECT current_database()').fetchone()[0]
    if not (database == 'service_ops' or re.fullmatch(r'service_ops_test_[a-z0-9_]+', database)):
        raise ValueError('Unexpected actual database identity')
    identity = conn.execute("SELECT to_regclass('audit.project_identity')").fetchone()[0]
    if identity:
        found = conn.execute('SELECT project_name,schema_version FROM audit.project_identity').fetchall()
        if found != [('chicago-311', 1)]:
            raise ValueError('Unknown project/schema identity; no writes performed')
    else:
        existing = conn.execute("""SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname NOT IN ('pg_catalog','information_schema')
              AND n.nspname NOT LIKE 'pg_toast%' AND c.relkind IN ('r','v','m','f','p')""").fetchone()[0]
        if existing:
            raise ValueError('Refusing to initialize a nonempty database without Chicago identity')
    conn.execute((ROOT / 'sql/01_ingestion.sql').read_text(encoding='utf-8'))
    conn.execute("INSERT INTO audit.project_identity VALUES(TRUE,'chicago-311',1) ON CONFLICT DO NOTHING")


def verify_loaded(conn, prepared, snapshot_id):
    """Compare every raw object, all 13 typed fields, warnings and audit buckets."""
    p = prepared
    with conn.cursor(row_factory=dict_row) as cur:
        observation = cur.execute('SELECT * FROM cfg.observations WHERE snapshot_id=%s', (snapshot_id,)).fetchone()
        if (not observation or observation['raw_manifest_sha256'] != p['manifest_sha256']
                or observation['requests_sha256'] != p['requests_sha256']
                or observation['review_sha256'] != p['review_sha256']
                or observation['review_config'] != p['review']
                or observation['as_of_local'] != p['as_of_local']
                or observation['extraction_started_at_utc'] != p['started']
                or observation['extraction_finished_at_utc'] != p['ended']
                or observation['analysis_timezone'] != 'America/Chicago'
                or observation['cohort_start'].isoformat() != p['manifest']['start_inclusive']
                or observation['cohort_end'].isoformat() != p['manifest']['end_exclusive']
                or observation['service_types'] != p['manifest']['service_types']):
            raise ValueError('Observation metadata/configuration does not match source bundle')
        raw = cur.execute('SELECT row_index,source_record FROM raw.requests WHERE snapshot_id=%s ORDER BY row_index',
                          (snapshot_id,)).fetchall()
        # Python considers False == 0. Compare serialized JSON to retain type
        # distinctions as well as values in the original parsed source objects.
        expected_raw = [dict(row_index=i, source_record=r) for i, r in enumerate(p['records'])]
        if json.dumps(raw, sort_keys=True) != json.dumps(expected_raw, sort_keys=True):
            raise ValueError('Raw database rows differ from source objects')
        staged = cur.execute('SELECT * FROM stg.requests WHERE snapshot_id=%s ORDER BY row_index', (snapshot_id,)).fetchall()
        if len(staged) != len(p['typed']):
            raise ValueError('Staging count differs from source')
        for i, row in enumerate(staged):
            if (row['row_index'] != i or row['extracted_at_utc'] != p['ended']
                    or any(row[field] != p['typed'][i][field] for field in FIELDS)):
                raise ValueError('Typed database fields differ from validated source values')
        warnings = cur.execute('SELECT row_index,warning_code FROM audit.row_warnings WHERE snapshot_id=%s',
                               (snapshot_id,)).fetchall()
        if {(w['row_index'], w['warning_code']) for w in warnings} != p['warnings']:
            raise ValueError('Database warning rows differ from preserved source warnings')
        expected_buckets = Counter((r['created_date'].date(), r['sr_type']) for r in p['typed'])
        buckets = cur.execute('SELECT * FROM audit.run_counts WHERE snapshot_id=%s', (snapshot_id,)).fetchall()
        if {(b['cohort_date'], b['sr_type']): (b['source_rows'], b['staged_rows'], b['rejected_rows'])
                for b in buckets} != {key: (value, value, 0) for key, value in expected_buckets.items()}:
            raise ValueError('Database audit buckets do not reconcile')
        status_map = cur.execute('SELECT status,is_terminal,outcome_category,review_version FROM cfg.status_map').fetchall()
        expected_map = [{'status': s, **v, 'review_version': p['review']['review_version']}
                        for s, v in p['review']['status_map'].items()]
        if sorted(status_map, key=lambda x: x['status']) != sorted(expected_map, key=lambda x: x['status']):
            raise ValueError('Status mapping changed without a new reviewed migration')
        snapshot = cur.execute('SELECT snapshot_id,as_of_local FROM cfg.snapshot').fetchall()
        if snapshot != [{'snapshot_id': snapshot_id, 'as_of_local': p['as_of_local']}]:
            raise ValueError('Current snapshot pointer mismatch')
        type_names = cur.execute("""SELECT column_name,data_type FROM information_schema.columns
              WHERE table_schema='stg' AND table_name='requests'
                AND column_name IN ('created_date','closed_date','last_modified_date')""").fetchall()
        if len(type_names) != 3 or any(r['data_type'] != 'timestamp without time zone' for r in type_names):
            raise ValueError('Source timestamps must remain timezone-free in PostgreSQL')
        sql_local = cur.execute("SELECT %s::timestamptz AT TIME ZONE 'America/Chicago' AS local", (p['ended'],)).fetchone()['local']
        if sql_local != p['as_of_local']:
            raise ValueError('PostgreSQL and Python observation clock conversion differ')
    return dict(snapshot_id=snapshot_id, raw_rows=len(raw), staged_rows=len(staged),
                source_reject_rows=0, warning_rows=len(warnings),
                all_source_objects_and_typed_fields_match=True, audit_buckets_reconcile=True,
                observation_clock_sql_python_match=True, source_dates_remain_floating=True,
                as_of_local=p['as_of_local'].isoformat(), nominal_calendar_day_convention=True)


def load(conn, prepared, snapshot_id, fault=None):
    """Caller owns connection. One transaction includes DDL, data, audit and pointer."""
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,100}', snapshot_id):
        raise ValueError('Invalid snapshot identifier')
    p = prepared
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('chicago-311-ingestion-v1'))")
        initialize(conn)
        existing = conn.execute('SELECT raw_manifest_sha256 FROM cfg.observations WHERE snapshot_id=%s',
                                (snapshot_id,)).fetchone()
        if existing:
            if existing[0] != p['manifest_sha256']:
                raise ValueError('Snapshot ID already refers to a different immutable bundle')
            return dict(action='verified_no_op', **verify_loaded(conn, p, snapshot_id))
        conn.execute('''INSERT INTO cfg.observations(snapshot_id,raw_manifest_sha256,requests_sha256,
            review_sha256,review_config,extraction_started_at_utc,extraction_finished_at_utc,
            as_of_local,analysis_timezone,cohort_start,cohort_end,service_types)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
            (snapshot_id,p['manifest_sha256'],p['requests_sha256'],p['review_sha256'],Jsonb(p['review']),
             p['started'],p['ended'],p['as_of_local'],'America/Chicago',p['manifest']['start_inclusive'],
             p['manifest']['end_exclusive'],Jsonb(p['manifest']['service_types'])))
        for status, value in p['review']['status_map'].items():
            conn.execute('INSERT INTO cfg.status_map VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                         (status,value['is_terminal'],value['outcome_category'],p['review']['review_version']))
        with conn.cursor() as cur:
            with cur.copy('COPY raw.requests(snapshot_id,row_index,source_record) FROM STDIN') as copy:
                for i, row in enumerate(p['records']):
                    copy.write_row((snapshot_id,i,Jsonb(row)))
            columns = ','.join(FIELDS)
            with cur.copy(f'COPY stg.requests(snapshot_id,row_index,{columns},extracted_at_utc) FROM STDIN') as copy:
                for i, row in enumerate(p['typed']):
                    copy.write_row((snapshot_id,i,*(row[f] for f in FIELDS),p['ended']))
        if fault:
            fault()  # Explicit integration-test injection; production CLI does not expose it.
        for index, code in sorted(p['warnings']):
            conn.execute('INSERT INTO audit.row_warnings VALUES(%s,%s,%s)', (snapshot_id,index,code))
        for (day, kind), count in Counter((r['created_date'].date(), r['sr_type']) for r in p['typed']).items():
            conn.execute('INSERT INTO audit.run_counts VALUES(%s,%s,%s,%s,%s,0)',
                         (snapshot_id,day,kind,count,count))
        conn.execute('''INSERT INTO cfg.snapshot VALUES(TRUE,%s,%s)
            ON CONFLICT(singleton) DO UPDATE SET snapshot_id=EXCLUDED.snapshot_id,as_of_local=EXCLUDED.as_of_local''',
                     (snapshot_id,p['as_of_local']))
        result = verify_loaded(conn, p, snapshot_id)
    return dict(action='loaded', **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bundle')
    parser.add_argument('--snapshot-id', required=True)
    parser.add_argument('--out', required=True, help='New audit JSON outside the immutable source bundle')
    args = parser.parse_args()
    output = Path(args.out).resolve()
    if not output.is_relative_to(ROOT / 'artifacts') or output.exists():
        parser.error('Use a new audit file inside this workspace artifacts folder')
    output.parent.mkdir(parents=True, exist_ok=True)
    prepared = prepared_bundle(args.bundle)
    with psycopg.connect(**settings(), autocommit=True) as conn:
        result = load(conn, prepared, args.snapshot_id)
    # Also prove visibility from a fresh connection after commit.
    with psycopg.connect(**settings(), autocommit=True) as conn:
        result['fresh_connection_verification'] = verify_loaded(conn, prepared, args.snapshot_id)
    result['raw_manifest_sha256'] = prepared['manifest_sha256']
    result['review_sha256'] = prepared['review_sha256']
    result['checked_at_utc'] = datetime.now(timezone.utc).isoformat()
    write_json(output, result)
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
