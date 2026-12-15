"""WA04 versioned CSV adapter. Writes only to named Chicago WA04 test DBs."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import csv
import hashlib
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from service_operations import public_csv as pc
from service_operations.database import settings
from service_operations.smoke import FIELDS, floating, validate_records
from service_operations.mart_reference import source_cases

ROOT=Path(__file__).resolve().parents[1]
REVIEW=ROOT/'config/csv_ingestion_review.json'
SCHEMA=ROOT/'sql/02_csv_ingestion.sql'
VERSION='csv-database-1'
WA02='WA02-private-public-csv-1'
SYNTHETIC='wa04-synthetic-parser-fixture-1'


def serialized(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode('utf-8')


def hash_value(value):return hashlib.sha256(serialized(value)).hexdigest()


def test_settings(database):
    if not re.fullmatch(r'service_ops_test_wa04_[a-z0-9_]+',database or ''):
        raise ValueError('CSV writes require a named Chicago WA04 TEST database')
    return settings(database=database)


def guard(conn):
    if (conn.info.host!='127.0.0.1' or conn.info.port!=5542
            or not re.fullmatch(r'service_ops_test_wa04_[a-z0-9_]+',conn.info.dbname or '')):
        raise ValueError('Refusing CSV writes outside Chicago localhost:5542 WA04 test database')


def read_wire(path):
    with Path(path).open(encoding='utf-8-sig',newline='') as f:
        reader=csv.reader(f,strict=True)
        if next(reader,None)!=list(FIELDS):raise ValueError('CSV header must match all13 approved fields in order')
        return list(reader)


def utc_window(m):
    try:
        first=datetime.fromisoformat(m['extraction_started_at_utc'])
        last=datetime.fromisoformat(m['extraction_finished_at_utc'])
        if first.utcoffset() is None or last.utcoffset() is None or first.utcoffset().total_seconds()!=0 or last.utcoffset().total_seconds()!=0 or first>last:
            raise ValueError()
    except (KeyError,ValueError,TypeError) as e:raise ValueError('Invalid UTC observation window') from e
    return first,last


def review_config(path=REVIEW):
    value=pc.read_json(path)
    expected={'Completed':{'is_terminal':True,'outcome_category':'administrative_completed'},
              'Canceled':{'is_terminal':True,'outcome_category':'administrative_canceled'},
              'Open':{'is_terminal':False,'outcome_category':'open'}}
    if (value.get('status_map')!=expected or any(type(v.get('is_terminal')) is not bool for v in value.get('status_map',{}).values()) or value.get('convert_source_dates_to_utc') is not False
            or value.get('analysis_timezone')!='America/Chicago' or value.get('as_of_utc_field')!='extraction_finished_at_utc'
            or value.get('representation_version')!=VERSION):raise ValueError('CSV status/clock/representation review requires explicit supported mappings')
    return value


def prepare_rows(wire,m,*,manifest_sha,source_sha,source_format,review=None):
    """Pure source parsing. Synthetic callers must label their own fixture mode."""
    review=review or review_config()
    if source_format not in (pc.FORMAT,WA02,SYNTHETIC):raise ValueError('Unrecognized prepared CSV representation')
    start,end=m['start_inclusive'],m['end_exclusive']
    if type(m.get('service_types')) is not list or len(m['service_types'])!=1:raise ValueError('Exactly one selected type required')
    kind=m['service_types'][0];pc.scope(start,end,kind,500)
    first,last=utc_window(m);as_of=last.astimezone(ZoneInfo('America/Chicago')).replace(tzinfo=None)
    lo,hi=datetime.fromisoformat(start),datetime.fromisoformat(end)
    if not isinstance(wire,list) or len(wire)>500 or any(not isinstance(row,list) or any(type(v) is not str for v in row) for row in wire):
        raise ValueError('Wire records must be original lists of CSV cell strings')
    keys=Counter(row[0] for row in wire if len(row)==len(FIELDS) and row[0].strip() and '\0' not in row[0])
    raw=[];staged=[];rejects=[];warnings=[];buckets=defaultdict(lambda:[0,0,0])
    for index,cells in enumerate(wire):
        errors=[];codes=[];typed={};day_key='Unknown';type_key='Unknown'
        if len(cells)!=len(FIELDS):errors.append('malformed_record_width')
        else:
            source=dict(zip(FIELDS,cells))
            if source['sr_type'].strip() and '\0' not in source['sr_type']:type_key='known:'+source['sr_type']
            try:
                stamp=floating(source['created_date'])
                day_key=stamp.date().isoformat()
            except (ValueError,TypeError):pass
            for name,text in source.items():
                value=None if text=='' else text
                typed[name]=value
                if '\0' in text:errors.append(name+':nul_not_representable');continue
                if name in ('duplicate','legacy_record') and value is not None:
                    if value not in ('true','false'):errors.append(name+':invalid_boolean')
                    else:typed[name]=(value=='true')
                elif name in ('created_date','last_modified_date','closed_date') and value is not None:
                    try:typed[name]=floating(value)
                    except (ValueError,TypeError):errors.append(name+':invalid_floating_timestamp')
                elif name=='community_area' and value is not None:
                    try:
                        n=Decimal(value)
                        if not n.is_finite() or n!=n.to_integral_value() or not -(2**31)<=n<2**31:raise ValueError()
                        typed[name]=int(n)
                        if not 1<=n<=77:codes.append('community_area_outside_1_to_77')
                    except (InvalidOperation,ValueError):errors.append(name+':invalid_nullable_integer')
            if not source['sr_number'].strip():errors.append('missing_sr_number')
            elif keys[source['sr_number']]>1:errors.append('duplicate_sr_number_group')
            if typed.get('sr_type') is not None and typed['sr_type']!=kind:errors.append('wrong_service_type')
            created=typed.get('created_date');closed=typed.get('closed_date');modified=typed.get('last_modified_date')
            if isinstance(created,datetime) and not lo<=created<hi:errors.append('creation_date_outside_requested_day')
            if isinstance(closed,datetime) and isinstance(created,datetime) and closed<created:codes.append('closed_before_created')
            if isinstance(modified,datetime) and isinstance(created,datetime) and modified<created:codes.append('modified_before_created')
            if isinstance(closed,datetime) and isinstance(modified,datetime) and modified<closed:codes.append('modified_before_closed')
        raw.append(dict(row_index=index,wire_cells_utf8=serialized(cells),created_day_key=day_key,service_type_key=type_key))
        bucket=buckets[(day_key,type_key)];bucket[0]+=1
        if errors:rejects.append(dict(row_index=index,reasons=sorted(set(errors))));bucket[2]+=1
        else:staged.append(dict(row_index=index,values=typed));bucket[1]+=1
        warnings.extend((index,c) for c in sorted(set(codes)))
    return dict(version=VERSION,manifest=m,manifest_sha256=manifest_sha,source_sha256=source_sha,
        source_format=source_format,review=review,review_sha256=hash_value(review),started=first,ended=last,as_of_local=as_of,
        raw=raw,staged=staged,rejects=rejects,warnings=sorted(warnings),
        buckets=[dict(created_day_key=k[0],service_type_key=k[1],source_rows=v[0],staged_rows=v[1],rejected_rows=v[2]) for k,v in sorted(buckets.items())])


def prepare_bundle(bundle,review_path=REVIEW):
    root=Path(bundle)
    if root.is_symlink() or root.name.endswith('.inprogress') or (root/'FAILURE.json').exists() or not (root/'READY').is_file():
        raise ValueError('Incomplete/failed CSV bundle')
    if any((root/n).is_symlink() for n in ('manifest.json','READY','requests.csv')):raise ValueError('Symlink bundle members refused')
    manifest_sha=pc.digest(root/'manifest.json')
    m=pc.read_json(root/'manifest.json')
    fmt=m.get('format') or m.get('manifest_version')
    if fmt==pc.FORMAT:
        pc.verify_acquisition(root)
        m=dict(m);source_format=pc.FORMAT
    elif fmt==WA02:
        required_files={'requests.csv','validation.json','reference-counts.json','count-before.csv','count-after.csv'}
        if ((root/'READY').read_text(encoding='utf-8')!='Private bounded acquisition validated. NOT smoke-loader compatible; NOT SODA3/full-release acceptance.\n'
                or m.get('status')!='validated acquisition only' or m.get('dataset_id')!='v6vf-nfxy' or m.get('source_url')!=pc.API
                or m.get('selected_fields')!=list(FIELDS) or m.get('atomic_snapshot_guaranteed') is not False
                or m.get('requested_scope')!='One day/one type only' or type(m.get('service_types')) is not list
                or len(m.get('service_types',[]))!=1 or type(m['service_types'][0]) is not str or type(m.get('files')) is not dict
                or set(m['files'])!=required_files):raise ValueError('WA02 manifest contract mismatch')
        if {p.name for p in root.iterdir()}!=required_files|{'manifest.json','READY'}:raise ValueError('Unexpected WA02 files')
        where=pc.scope(m['start_inclusive'],m['end_exclusive'],m['service_types'][0],m['row_cap'])
        expected=pc.query_url(','.join(FIELDS),where,m['row_cap']+1,'sr_number ASC')
        if len(m['service_types'])!=1 or m['query_filter']!=where or m.get('data_request_url')!=expected:raise ValueError('WA02 source filter/provenance differs')
        for name,entry in m['files'].items():
            file=root/name
            if (file.is_symlink() or type(entry.get('bytes')) is not int or entry['bytes']!=file.stat().st_size
                    or entry.get('sha256')!=pc.digest(file)):raise ValueError('WA02 immutable file hash/size mismatch')
        before=pc.read_source_count(root/'count-before.csv');after=pc.read_source_count(root/'count-after.csv')
        if any(type(m.get(k)) is not int for k in ('source_count_before','exported_rows','source_count_after')):raise ValueError('WA02 counts must be integers')
        if not before==after==m['source_count_before']==m['source_count_after']==m['exported_rows']:raise ValueError('WA02 count mismatch')
        if pc.digest(root/'requests.csv')!=m.get('raw_sha256'):raise ValueError('WA02 CSV byte hash mismatch')
        records=pc.csv_records(root/'requests.csv')
        validation=validate_records(records,m['start_inclusive'],m['end_exclusive'],m['service_types'][0])
        if not validation['structural_validation_pass'] or validation!=pc.read_json(root/'validation.json'):raise ValueError('WA02 saved validation mismatch')
        source_format=WA02
    else:raise ValueError('Unsupported CSV acquisition format; no conversion or relabeling performed')
    rows=read_wire(root/'requests.csv')
    if len(rows)!=m['exported_rows']:raise ValueError('CSV record count differs from manifest')
    if pc.digest(root/'manifest.json')!=manifest_sha or pc.digest(root/'requests.csv')!=m['files']['requests.csv']['sha256']:
        raise ValueError('CSV or manifest changed during preflight')
    return prepare_rows(rows,m,manifest_sha=manifest_sha,source_sha=m['files']['requests.csv']['sha256'],
                        source_format=source_format,review=review_config(review_path))


def reference_cases(p):
    records=[];indices=[]
    for entry in p['staged']:
        records.append({k:(v.isoformat() if isinstance(v,datetime) else v) for k,v in entry['values'].items()})
        indices.append(entry['row_index'])
    local={index:i for i,index in enumerate(indices)}
    warning=[(local[i],c) for i,c in p['warnings'] if i in local]
    cases=source_cases(records,{'extraction_finished_at_utc':p['ended'].isoformat()},p['review'],warning)
    for case,index in zip(cases,indices):case['row_index']=index
    return cases


def initialize(conn):
    guard(conn)
    found=conn.execute("SELECT to_regclass('csv_ingest.identity')").fetchone()[0]
    if found:
        if conn.execute('SELECT project,version,schema_sha256 FROM csv_ingest.identity').fetchall()!=[('chicago-311-csv-test',1,pc.digest(SCHEMA))]:
            raise ValueError('CSV schema identity/version/hash differs; no silent migration')
        return
    count=conn.execute("""SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'
        AND c.relkind IN ('r','v','m','f','p')""").fetchone()[0]
    if count:raise ValueError('Refusing to adopt a nonempty foreign test database')
    conn.execute(SCHEMA.read_text(encoding='utf-8'))
    conn.execute('INSERT INTO csv_ingest.identity VALUES(TRUE,%s,1,%s)',('chicago-311-csv-test',pc.digest(SCHEMA)))


def verify_loaded(conn,p,snapshot_id):
    guard(conn)
    with conn.cursor(row_factory=dict_row) as cur:
        obs=cur.execute('SELECT * FROM csv_ingest.observations WHERE snapshot_id=%s',(snapshot_id,)).fetchone()
        expected=dict(manifest_sha256=p['manifest_sha256'],source_sha256=p['source_sha256'],source_format=p['source_format'],
            source_manifest=p['manifest'],review_sha256=p['review_sha256'],review_config=p['review'],adapter_version=VERSION,
            extraction_started_at_utc=p['started'],extraction_finished_at_utc=p['ended'],as_of_local=p['as_of_local'],
            cohort_start=datetime.fromisoformat(p['manifest']['start_inclusive']).date(),cohort_end=datetime.fromisoformat(p['manifest']['end_exclusive']).date(),service_type=p['manifest']['service_types'][0])
        if not obs or any((serialized(obs[k])!=serialized(v) if isinstance(v,dict) else obs[k]!=v) for k,v in expected.items()):
            raise ValueError('Stored CSV observation metadata differs')
        raw=cur.execute('SELECT row_index,wire_cells_utf8,created_day_key,service_type_key FROM csv_ingest.raw_rows WHERE snapshot_id=%s ORDER BY row_index',(snapshot_id,)).fetchall()
        if raw!=p['raw']:raise ValueError('Stored original CSV cells/audit keys differ')
        stg=cur.execute('SELECT row_index,'+','.join(FIELDS)+' FROM csv_ingest.requests WHERE snapshot_id=%s ORDER BY row_index',(snapshot_id,)).fetchall()
        if stg!=[dict(row_index=e['row_index'],**e['values']) for e in p['staged']]:raise ValueError('Stored typed CSV fields differ')
        rejects=cur.execute('SELECT row_index,reasons FROM csv_ingest.rejects WHERE snapshot_id=%s ORDER BY row_index',(snapshot_id,)).fetchall()
        if rejects!=p['rejects']:raise ValueError('Stored parser rejects differ')
        warns=cur.execute('SELECT row_index,code FROM csv_ingest.warnings WHERE snapshot_id=%s ORDER BY row_index,code',(snapshot_id,)).fetchall()
        if [(w['row_index'],w['code']) for w in warns]!=p['warnings']:raise ValueError('Stored source warnings differ')
        buckets=cur.execute('SELECT created_day_key,service_type_key,source_rows,staged_rows,rejected_rows FROM csv_ingest.run_counts WHERE snapshot_id=%s ORDER BY created_day_key,service_type_key',(snapshot_id,)).fetchall()
        # Server locale/collation may order Unknown and known: differently from
        # Python. Compare keyed buckets in an explicit common order.
        buckets=sorted(buckets,key=lambda b:(b['created_day_key'],b['service_type_key']))
        if buckets!=p['buckets']:raise ValueError('Stored source/staged/reject buckets differ')
        # Independently aggregate actual raw/staging/reject memberships per bucket.
        actual=cur.execute('''SELECT r.created_day_key,r.service_type_key,count(*) AS source_rows,
          count(s.row_index) AS staged_rows,count(x.row_index) AS rejected_rows
          FROM csv_ingest.raw_rows r LEFT JOIN csv_ingest.requests s USING(snapshot_id,row_index)
          LEFT JOIN csv_ingest.rejects x USING(snapshot_id,row_index) WHERE r.snapshot_id=%s
          GROUP BY r.created_day_key,r.service_type_key ORDER BY r.created_day_key,r.service_type_key''',(snapshot_id,)).fetchall()
        actual=sorted(actual,key=lambda b:(b['created_day_key'],b['service_type_key']))
        if actual!=buckets or any(b['source_rows']!=b['staged_rows']+b['rejected_rows'] for b in actual):raise ValueError('SQL audit denominator reconciliation failed')
        rows=cur.execute('SELECT * FROM csv_ingest.case_check WHERE snapshot_id=%s ORDER BY row_index',(snapshot_id,)).fetchall()
        reference=reference_cases(p)
        for row,ref in zip(rows,reference):
            for field in ('row_index','is_terminal','outcome_category','operational_flag','analytic_reason','analytic_state','timing_eligible','demo_threshold_eligible','demo_threshold_breached'):
                if row[field]!=ref[field]:raise ValueError('SQL/Python CSV eligibility differs: '+field)
            if (row['elapsed_days'] is None)!=(ref['elapsed_days'] is None) or (row['elapsed_days'] is not None and abs(row['elapsed_days']-ref['elapsed_days'])>Decimal('1e-12')):
                raise ValueError('SQL/Python CSV nominal-day duration differs')
        if len(rows)!=len(reference):raise ValueError('CSV eligibility grain/fanout mismatch')
        local=cur.execute("SELECT %s::timestamptz AT TIME ZONE 'America/Chicago' AS local",(p['ended'],)).fetchone()['local']
        if local!=p['as_of_local']:raise ValueError('SQL/Python observation clock differs')
    eligible=[x for x in rows if x['timing_eligible']]
    return dict(raw_rows=len(raw),staged_rows=len(stg),parser_reject_rows=len(rejects),warning_rows=len({w['row_index'] for w in warns}),warning_entries=len(warns),
        operational_requests=sum(x['operational_flag']==1 for x in rows),unknown_operational_requests=sum(x['operational_flag'] is None for x in rows),
        timing_eligible=len(eligible),completed=sum(x['outcome_category']=='administrative_completed' for x in eligible),
        canceled=sum(x['outcome_category']=='administrative_canceled' for x in eligible),open=sum(x['analytic_state']=='open' for x in eligible),
        invalid_staged=sum(x['analytic_state']=='invalid' for x in rows),all_raw_cells_and_typed_fields_match=True,
        raw_staged_reject_buckets_match=True,SQL_Python_eligibility_and_clock_match=True)


def load(conn,p,snapshot_id,*,fault=None):
    guard(conn)
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,100}',snapshot_id):raise ValueError('Invalid snapshot ID')
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('chicago-311-csv-v1'))")
        initialize(conn)
        old=conn.execute('SELECT manifest_sha256,review_sha256 FROM csv_ingest.observations WHERE snapshot_id=%s',(snapshot_id,)).fetchone()
        if old:
            if old!=(p['manifest_sha256'],p['review_sha256']):raise ValueError('Snapshot ID already identifies a different immutable CSV observation/review')
            return dict(action='verified_no_op',**verify_loaded(conn,p,snapshot_id))
        conn.execute('''INSERT INTO csv_ingest.observations(snapshot_id,manifest_sha256,source_sha256,source_format,source_manifest,review_sha256,review_config,adapter_version,
          extraction_started_at_utc,extraction_finished_at_utc,as_of_local,cohort_start,cohort_end,service_type)
          VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
          (snapshot_id,p['manifest_sha256'],p['source_sha256'],p['source_format'],Jsonb(p['manifest']),p['review_sha256'],Jsonb(p['review']),VERSION,
           p['started'],p['ended'],p['as_of_local'],p['manifest']['start_inclusive'],p['manifest']['end_exclusive'],p['manifest']['service_types'][0]))
        with conn.cursor() as cur:
            with cur.copy('COPY csv_ingest.raw_rows(snapshot_id,row_index,wire_cells_utf8,created_day_key,service_type_key) FROM STDIN') as cp:
                for row in p['raw']:cp.write_row((snapshot_id,row['row_index'],row['wire_cells_utf8'],row['created_day_key'],row['service_type_key']))
            with cur.copy('COPY csv_ingest.requests(snapshot_id,row_index,'+','.join(FIELDS)+') FROM STDIN') as cp:
                for row in p['staged']:cp.write_row((snapshot_id,row['row_index'],*(row['values'][k] for k in FIELDS)))
        if fault:fault('after_copy')
        for row in p['rejects']:conn.execute('INSERT INTO csv_ingest.rejects VALUES(%s,%s,%s)',(snapshot_id,row['row_index'],row['reasons']))
        for index,code in p['warnings']:conn.execute('INSERT INTO csv_ingest.warnings VALUES(%s,%s,%s)',(snapshot_id,index,code))
        for row in p['buckets']:conn.execute('INSERT INTO csv_ingest.run_counts VALUES(%s,%s,%s,%s,%s,%s)',(snapshot_id,*(row[k] for k in ('created_day_key','service_type_key','source_rows','staged_rows','rejected_rows'))))
        if fault:fault('after_audit')
        result=verify_loaded(conn,p,snapshot_id)
    return dict(action='loaded',**result)


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('bundle');parser.add_argument('--snapshot-id',required=True)
    parser.add_argument('--database',required=True);parser.add_argument('--out',required=True)
    args=parser.parse_args();config=test_settings(args.database)
    out=Path(args.out).resolve()
    if out.exists() or not out.is_relative_to(ROOT/'artifacts'):parser.error('Use new audit output under project artifacts')
    p=prepare_bundle(args.bundle)
    with psycopg.connect(**config,autocommit=True) as conn:result=load(conn,p,args.snapshot_id)
    with psycopg.connect(**config,autocommit=True) as conn:result['fresh_connection']=verify_loaded(conn,p,args.snapshot_id)
    result.update(database=args.database,source_format=p['source_format'],manifest_sha256=p['manifest_sha256'],checked_at_utc=datetime.now(timezone.utc).isoformat())
    out.parent.mkdir(parents=True,exist_ok=True);pc.write_json(out,result);print(json.dumps(result,indent=2))


if __name__=='__main__':main()
