"""No-account, one-day public CSV acquisition and publication checks.

WA03 adds a reusable acquisition gate, not a CSV-to-database adapter (WA04).
Repeated byte/marker checks fail closed on observed changes, without promising
an atomic upstream snapshot or detecting changes invisible to all observations.
"""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen

from scripts.extract_month import build_where, inspect_export, read_source_count
from service_operations.smoke import DATASET, FIELDS, META, schema_check, validate_records

API = f'https://data.cityofchicago.org/resource/{DATASET}.csv'
FORMAT = '311-public-csv-acquisition-1'
READY = 'Complete public CSV acquisition only; not SQL/staging acceptance.\n'
BYTE_CAP = 2_000_000
CORE_FILES = {'metadata-before.json', 'source-count-before.csv', 'requests.csv',
              'requests-recheck.csv', 'source-count-after.csv', 'metadata-after.json',
              'validation.json'}
REQUEST_FILES = [('metadata-before', 'metadata-before.json'),
                 ('count-before', 'source-count-before.csv'), ('data', 'requests.csv'),
                 ('data-recheck', 'requests-recheck.csv'),
                 ('count-after', 'source-count-after.csv'), ('metadata-after', 'metadata-after.json')]


def now():
    return datetime.now(timezone.utc).isoformat()


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def write_json(path, value):
    with Path(path).open('x', encoding='utf-8', newline='\n') as f:
        json.dump(value, f, indent=2, ensure_ascii=False, allow_nan=False)
        f.write('\n')


def read_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8-sig'))


def csv_records(path):
    """Private validation interpretation; preserve the unchanged CSV separately.

    Empty wire text and null cannot be distinguished. Do not default Boolean
    unknowns to false. This does not establish the later staging/reject contract.
    """
    result = []
    with Path(path).open(encoding='utf-8-sig', newline='') as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != list(FIELDS):
            raise ValueError('Unapproved CSV header')
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise ValueError('Malformed CSV width')
            item = {}
            for field, value in row.items():
                if value == '':
                    item[field] = None
                elif field in ('duplicate', 'legacy_record'):
                    if value not in ('true', 'false'):
                        raise ValueError('Invalid CSV Boolean; never coerce unknown to false')
                    item[field] = value == 'true'
                else:
                    item[field] = value
            result.append(item)
    return result


def scope(start, end, service_type, cap):
    where = build_where(start, end, [service_type])
    if (datetime.fromisoformat(end) - datetime.fromisoformat(start)).days != 1:
        raise ValueError('Only one creation day is authorized by this acquisition version')
    if type(cap) is not int or not 1 <= cap <= 500:
        raise ValueError('Row cap must be an integer in 1..500')
    return where


def query_url(select, where, cap, order=None):
    params = {'$select': select, '$where': where, '$limit': str(cap)}
    if order:
        params['$order'] = order
    return API + '?' + urlencode(params)


def public_get(label, url, destination):
    """Single bounded official GET. Failed streams remain in the reserved run.

    No .env, cookies, credentials or token. Recovery uses a fresh run name rather
    than overwriting a partial response. Metadata cached row values are discarded.
    """
    parsed = urlparse(url)
    if (parsed.scheme != 'https' or parsed.hostname != 'data.cityofchicago.org'
            or parsed.path not in ('/api/views/v6vf-nfxy.json', '/resource/v6vf-nfxy.csv')):
        raise ValueError('Only the fixed official read endpoints are permitted')
    started = now()
    request = Request(url, method='GET', headers={
        'Accept': 'application/json' if url == META else 'text/csv',
        'User-Agent': 'Chicago311-PublicCSV/1'})
    with urlopen(request, timeout=35) as response:
        if response.url != url:
            raise ValueError('Redirected source is not accepted')
        kind = response.headers.get('Content-Type', '').lower()
        if response.status != 200 or ('json' if url == META else 'csv') not in kind:
            raise ValueError('Unexpected public source response')
        received = hashlib.sha256()
        total = 0
        if url == META:
            body = response.read(BYTE_CAP + 1)
            if len(body) > BYTE_CAP:
                raise ValueError('Metadata exceeds byte cap')
            received.update(body); total = len(body)
            raw = json.loads(body); schema_check(raw)
            safe = {key: raw.get(key) for key in ('id', 'name', 'licenseId', 'rowsUpdatedAt')}
            safe['columns'] = [{key: c.get(key) for key in ('fieldName', 'dataTypeName')}
                               for c in raw['columns'] if c.get('fieldName') in FIELDS]
            safe['privacy_note'] = 'Selected schema only; cached row samples not retained.'
            write_json(destination, safe)
        else:
            with Path(destination).open('xb') as f:
                while True:
                    chunk = response.read(64 * 1024)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > BYTE_CAP:
                        raise ValueError('Public CSV exceeds byte cap')
                    received.update(chunk); f.write(chunk)
        return dict(label=label, url=url, method='GET', status=200,
                    started_at_utc=started, finished_at_utc=now(),
                    auth_mode='anonymous; no credentials/token/cookies',
                    received_bytes=total, received_body_sha256=received.hexdigest(),
                    saved_file_sha256=digest(destination), raw_response_saved=url != META,
                    server_date=response.headers.get('Date'), content_type=kind)


def marker(metadata):
    schema_check(metadata)
    value = metadata.get('rowsUpdatedAt')
    if type(value) is not int or value < 0:
        raise ValueError('A valid source update marker is required')
    return value


def manifest_contract(m):
    """Validate declarations before using them to locate/interpret any data.

    File hashes establish internal integrity, not source authenticity. Old dated
    bundles remain immutable; their recorded pipeline hash need not equal the
    current verifier's code hash.
    """
    strings = {'format', 'run_id', 'start_inclusive', 'end_exclusive', 'query_filter',
               'source_url', 'execution_mode', 'extraction_started_at_utc',
               'extraction_finished_at_utc', 'repeated_csv_sha256', 'pipeline_sha256',
               'detection_boundary', 'source_version', 'csv_null_policy', 'source_clock', 'acceptance_scope'}
    integers = {'row_cap', 'source_count_before', 'exported_rows', 'source_count_after',
                'source_marker_before', 'source_marker_after'}
    required = strings | integers | {'selected_fields', 'service_types', 'requests', 'files',
                                     'atomic_snapshot_guaranteed', 'staging_compatible', 'city_operational_writes'}
    if not isinstance(m, dict) or set(m) != required:
        raise ValueError('Missing or unexpected manifest contract fields')
    if any(type(m[k]) is not str or not m[k].strip() for k in strings):
        raise ValueError('Manifest text fields must be nonempty strings')
    if any(type(m[k]) is not int or m[k] < 0 for k in integers):
        raise ValueError('Manifest counts/cap/markers must be nonnegative integers, not Booleans')
    if (m['format'] != FORMAT or m['staging_compatible'] is not False
            or m['atomic_snapshot_guaranteed'] is not False or m['city_operational_writes'] is not False):
        raise ValueError('Wrong acquisition contract or unsupported guarantee')
    if (m['run_id'] in ('.', '..') or '/' in m['run_id'] or '\\' in m['run_id']
            or m['run_id'].endswith('.inprogress')):
        raise ValueError('Invalid manifest run identity')
    if type(m['selected_fields']) is not list or m['selected_fields'] != list(FIELDS):
        raise ValueError('Manifest selected_fields differ from the approved ordered CSV fields')
    if m['source_url'] != API:
        raise ValueError('Manifest source_url is not the fixed official public CSV endpoint')
    if (type(m['service_types']) is not list or len(m['service_types']) != 1
            or type(m['service_types'][0]) is not str):
        raise ValueError('Manifest requires exactly one service type')
    where = scope(m['start_inclusive'], m['end_exclusive'], m['service_types'][0], m['row_cap'])
    if m['query_filter'] != where:
        raise ValueError('Manifest filter differs from the recorded field/date/type contract')
    if m['execution_mode'] not in ('live public CSV GET', 'injected synthetic; no live access claim'):
        raise ValueError('Unrecognized manifest execution mode')
    for key in ('repeated_csv_sha256', 'pipeline_sha256'):
        if not re.fullmatch(r'[0-9a-f]{64}', m[key]):
            raise ValueError('Invalid manifest SHA256')
    if type(m['files']) is not dict or set(m['files']) != CORE_FILES:
        raise ValueError('Missing or unexpected acquisition file contract')
    for entry in m['files'].values():
        if (type(entry) is not dict or set(entry) != {'bytes', 'sha256'}
                or type(entry['bytes']) is not int or entry['bytes'] < 0
                or type(entry['sha256']) is not str or not re.fullmatch(r'[0-9a-f]{64}', entry['sha256'])):
            raise ValueError('Invalid manifest file size/hash declaration')
    try:
        started = datetime.fromisoformat(m['extraction_started_at_utc'])
        ended = datetime.fromisoformat(m['extraction_finished_at_utc'])
        if (started.utcoffset() is None or ended.utcoffset() is None
                or started.utcoffset().total_seconds() != 0 or ended.utcoffset().total_seconds() != 0
                or started > ended):
            raise ValueError()
    except (ValueError, TypeError, OverflowError) as error:
        raise ValueError('Invalid UTC observation window') from error
    return where, started, ended


def request_contract(m, where, started, ended):
    """Cross-check applicable recorded request provenance against frozen files."""
    records = m['requests']
    if type(records) is not list or len(records) != len(REQUEST_FILES):
        raise ValueError('Manifest request sequence is incomplete')
    count_url = query_url('count(*) AS source_count', where, 1)
    data_url = query_url(','.join(FIELDS), where, m['row_cap'] + 1, 'sr_number ASC')
    previous_end = started
    for record, (label, filename) in zip(records, REQUEST_FILES):
        expected_url = META if label.startswith('metadata') else count_url if label.startswith('count') else data_url
        if (type(record) is not dict or record.get('label') != label
                or record.get('url') != expected_url):
            raise ValueError('Manifest request label/order/URL differs from the selected source contract')
        saved_hash = m['files'][filename]['sha256']
        if m['execution_mode'].startswith('injected'):
            if (set(record) != {'label', 'url', 'execution', 'saved_sha256'}
                    or record['execution'] != 'synthetic offline fixture' or record['saved_sha256'] != saved_hash):
                raise ValueError('Synthetic request evidence differs from saved fixture bytes/mode')
            continue
        if (record.get('method') != 'GET' or type(record.get('status')) is not int or record['status'] != 200
                or record.get('auth_mode') != 'anonymous; no credentials/token/cookies'
                or record.get('saved_file_sha256') != saved_hash
                or record.get('raw_response_saved') is not (not label.startswith('metadata'))
                or type(record.get('received_bytes')) is not int or not 0 <= record['received_bytes'] <= BYTE_CAP
                or type(record.get('received_body_sha256')) is not str
                or not re.fullmatch(r'[0-9a-f]{64}', record['received_body_sha256'])):
            raise ValueError('Live request method/status/auth/hash/response evidence is inconsistent')
        if not label.startswith('metadata') and (record['received_body_sha256'] != saved_hash
                or record['received_bytes'] != m['files'][filename]['bytes']):
            raise ValueError('Live CSV wire hash/size differs from saved bytes')
        kind = record.get('content_type')
        if type(kind) is not str or ('json' if label.startswith('metadata') else 'csv') not in kind.lower():
            raise ValueError('Manifest response content type differs from request format')
        try:
            first = datetime.fromisoformat(record['started_at_utc'])
            last = datetime.fromisoformat(record['finished_at_utc'])
            if (first.utcoffset() is None or last.utcoffset() is None
                    or first.utcoffset().total_seconds() != 0 or last.utcoffset().total_seconds() != 0
                    or not previous_end <= first <= last <= ended):
                raise ValueError()
        except (KeyError, ValueError, TypeError, OverflowError) as error:
            raise ValueError('Manifest request time/order is inconsistent with its observation window') from error
        previous_end = last


def acquire(start, end, service_type, target, *, cap=500, fetch=None):
    where = scope(start, end, service_type, cap)
    injected = fetch is not None
    fetch = fetch or public_get
    target = Path(target)
    if target.name.endswith('.inprogress'):
        raise ValueError('Published run name cannot end in .inprogress')
    pending = target.with_name(target.name + '.inprogress')
    if target.exists() or target.is_symlink():
        raise FileExistsError('Published run exists; use a NEW name')
    target.parent.mkdir(parents=True, exist_ok=True)
    pending.mkdir()  # Exclusive reservation; do not touch another attempt's path.
    started = now()
    evidence = []
    def get(label, url, filename):
        record = fetch(label, url, pending / filename)
        evidence.append(record)
    try:
        get('metadata-before', META, 'metadata-before.json')
        before_marker = marker(read_json(pending / 'metadata-before.json'))
        count_url = query_url('count(*) AS source_count', where, 1)
        get('count-before', count_url, 'source-count-before.csv')
        before = read_source_count(pending / 'source-count-before.csv')
        if before > cap:
            raise ValueError('Count exceeds row cap; never truncate')
        data_url = query_url(','.join(FIELDS), where, cap + 1, 'sr_number ASC')
        get('data', data_url, 'requests.csv')
        profile = inspect_export(pending / 'requests.csv', start, end, [service_type])
        validation = validate_records(csv_records(pending / 'requests.csv'), start, end, service_type)
        write_json(pending / 'validation.json', validation)
        if not validation['structural_validation_pass']:
            raise ValueError('Field validation failed; raw bytes retained')
        # A second complete observation detects equal-count changes visible here.
        get('data-recheck', data_url, 'requests-recheck.csv')
        recheck = inspect_export(pending / 'requests-recheck.csv', start, end, [service_type])
        get('count-after', count_url, 'source-count-after.csv')
        after = read_source_count(pending / 'source-count-after.csv')
        get('metadata-after', META, 'metadata-after.json')
        after_marker = marker(read_json(pending / 'metadata-after.json'))
        if not before == profile['row_count'] == recheck['row_count'] == after:
            raise ValueError('Source counts or export rows differ')
        if profile['sha256'] != recheck['sha256']:
            raise ValueError('Repeated CSV observations differ despite equal counts')
        if before_marker != after_marker:
            raise ValueError('Observed source update marker changed')
        manifest = dict(format=FORMAT, run_id=target.name, selected_fields=list(FIELDS),
            start_inclusive=start, end_exclusive=end, service_types=[service_type], row_cap=cap,
            source_count_before=before, exported_rows=profile['row_count'], source_count_after=after,
            source_marker_before=before_marker, source_marker_after=after_marker,
            repeated_csv_sha256=profile['sha256'], extraction_started_at_utc=started,
            extraction_finished_at_utc=now(), query_filter=where, requests=evidence,
            execution_mode='injected synthetic; no live access claim' if injected else 'live public CSV GET',
            source_url=API, atomic_snapshot_guaranteed=False,
            detection_boundary='Reject observed count, repeated CSV bytes or update-marker changes; '
                               'mutations invisible to all reads cannot be detected, including ABA/reverted changes.',
            source_version='Observed dataset/query/window/markers/hashes, not an immutable upstream release',
            csv_null_policy='Empty CSV fields interpreted as null for acquisition validation only; empty text/null indistinguishable',
            source_clock='Floating calendar_date preserved; no timezone conversion or timing certification',
            staging_compatible=False, acceptance_scope='Acquisition integrity only; WA04 database adapter Not run',
            city_operational_writes=False, pipeline_sha256=digest(__file__),
            files={p.name: dict(bytes=p.stat().st_size, sha256=digest(p))
                   for p in pending.iterdir() if p.is_file()})
        # Check the same consumer contract before publication, including all
        # declarations and request evidence, without accepting a pending path.
        recorded_where, begin, finish = manifest_contract(manifest)
        request_contract(manifest, recorded_where, begin, finish)
        write_json(pending / 'manifest.json', manifest)
        (pending / 'READY').write_text(READY, encoding='utf-8')
        if target.exists() or target.is_symlink():
            raise FileExistsError('Competing published target; do not overwrite')
        pending.rename(target)  # Same-parent atomic publish; Windows refuses existing targets.
        return target
    except Exception as error:
        write_json(pending / 'FAILURE.json', dict(status='failed', exception_type=type(error).__name__,
            started_at_utc=started, failed_at_utc=now(), requests_completed=evidence,
            recovery='Preserve this path; retry only with a NEW run name'))
        raise


def verify_acquisition(bundle):
    """Consumer boundary for CSV acquisition; deliberately no DB connection/load."""
    root = Path(bundle)
    if root.is_symlink() or root.name.endswith('.inprogress') or (root / 'FAILURE.json').exists():
        raise ValueError('Failed/pending/symlink run is not consumable')
    if not (root / 'READY').is_file() or (root / 'READY').read_text(encoding='utf-8') != READY:
        raise ValueError('Missing or incompatible READY')
    m = read_json(root / 'manifest.json')
    where, started, ended = manifest_contract(m)
    if {p.name for p in root.iterdir()} != CORE_FILES | {'READY', 'manifest.json'}:
        raise ValueError('Unexpected bundle contents')
    for name, expected in m['files'].items():
        path = root / name
        if path.is_symlink() or not path.is_file() or path.stat().st_size != expected['bytes'] or digest(path) != expected['sha256']:
            raise ValueError('Acquisition file hash/size mismatch')
    request_contract(m, where, started, ended)
    start, end, kind = m['start_inclusive'], m['end_exclusive'], m['service_types'][0]
    if len(m['service_types']) != 1 or m['query_filter'] != scope(start, end, kind, m['row_cap']):
        raise ValueError('Scope differs from recorded contract')
    before = read_source_count(root / 'source-count-before.csv')
    after = read_source_count(root / 'source-count-after.csv')
    profile = inspect_export(root / 'requests.csv', start, end, [kind])
    recheck = inspect_export(root / 'requests-recheck.csv', start, end, [kind])
    if not before == after == profile['row_count'] == recheck['row_count'] == m['exported_rows'] == m['source_count_before'] == m['source_count_after']:
        raise ValueError('Bundle count reconciliation failed')
    if before > m['row_cap'] or not profile['sha256'] == recheck['sha256'] == m['repeated_csv_sha256']:
        raise ValueError('Repeated observations differ or cap exceeded')
    if not marker(read_json(root / 'metadata-before.json')) == marker(read_json(root / 'metadata-after.json')) == m['source_marker_before'] == m['source_marker_after']:
        raise ValueError('Source markers differ')
    actual = validate_records(csv_records(root / 'requests.csv'), start, end, kind)
    if actual != read_json(root / 'validation.json') or not actual['structural_validation_pass']:
        raise ValueError('Bundle validation differs')
    return dict(status='PASS', accepted_for='CSV acquisition only', staging_compatible=False,
                row_count=profile['row_count'], hashes_verified=len(CORE_FILES),
                warning_rows=actual['warning_rows'], atomic_snapshot_guaranteed=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    collect = commands.add_parser('acquire')
    collect.add_argument('--start', required=True); collect.add_argument('--end', required=True)
    collect.add_argument('--service-type', required=True); collect.add_argument('--out-dir', required=True)
    check = commands.add_parser('verify'); check.add_argument('bundle')
    args = parser.parse_args()
    if args.command == 'acquire':
        bundle = acquire(args.start, args.end, args.service_type, args.out_dir)
        print(json.dumps(dict(bundle=str(bundle), **verify_acquisition(bundle)), indent=2))
    else:
        print(json.dumps(verify_acquisition(args.bundle), indent=2))


if __name__ == '__main__':
    main()
