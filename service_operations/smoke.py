"""Bounded, anonymous read of official public 311 data and independent validation.

This deliberately supplements, rather than changes, the starter's token-based
SODA3 monthly exporter. No database, operational API, or analytical mart writes.
"""
import argparse
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen

DATASET = 'v6vf-nfxy'
HOST = 'data.cityofchicago.org'
API = f'https://{HOST}/resource/{DATASET}.json'
META = f'https://{HOST}/api/views/{DATASET}.json'
FIELDS = ('sr_number', 'sr_type', 'sr_short_code', 'owner_department', 'status',
          'origin', 'created_date', 'last_modified_date', 'closed_date',
          'duplicate', 'legacy_record', 'parent_sr_number', 'community_area')
TEXT_FIELDS = set(FIELDS) - {'created_date', 'last_modified_date', 'closed_date',
                           'duplicate', 'legacy_record', 'community_area'}
DATE_FIELDS = {'created_date', 'last_modified_date', 'closed_date'}
EXPECTED_TYPES = {field: ('text' if field in TEXT_FIELDS else
                         'calendar_date' if field in DATE_FIELDS else
                         'checkbox' if field in {'duplicate', 'legacy_record'}
                         else 'number') for field in FIELDS}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def write_json(path, value):
    with Path(path).open('x', encoding='utf-8', newline='\n') as handle:
        json.dump(value, handle, indent=2, ensure_ascii=False, allow_nan=False)
        handle.write('\n')


def filters(start, end, service_type):
    if any(not re.fullmatch(r'\d{4}-\d{2}-\d{2}', x) for x in (start, end)):
        raise ValueError('Dates must be YYYY-MM-DD')
    if (date.fromisoformat(end) - date.fromisoformat(start)).days != 1:
        raise ValueError('Smoke acquisition requires exactly one creation day')
    if not isinstance(service_type, str) or not service_type.strip():
        raise ValueError('One exact service type is required')
    literal = service_type.replace("'", "''")
    return (f"created_date >= '{start}T00:00:00' AND "
            f"created_date < '{end}T00:00:00' AND sr_type = '{literal}'")


def schema_check(metadata):
    if metadata.get('id') != DATASET:
        raise ValueError('Unexpected source dataset identity')
    actual = {c['fieldName']: c['dataTypeName'] for c in metadata['columns']}
    errors = {f: {'expected': t, 'actual': actual.get(f)}
              for f, t in EXPECTED_TYPES.items() if actual.get(f) != t}
    if errors:
        raise ValueError(f'Source schema drift: {errors}')


def request_json(url, destination):
    """Bounded GET only; raw bytes preserved with headers and retry evidence."""
    parsed = urlparse(url)
    if parsed.scheme != 'https' or parsed.hostname != HOST:
        raise ValueError('Only the official HTTPS read endpoint is permitted')
    attempts = []
    started = utc_now()
    for attempt in range(3):
        try:
            req = Request(url, headers={'Accept': 'application/json',
                          'User-Agent': 'Chicago311-Portfolio-Smoke/0.1'})
            with urlopen(req, timeout=30) as response:
                if urlparse(response.url).hostname != HOST:
                    raise ValueError('Unexpected redirected response host')
                body = response.read(4_000_001)
                if len(body) > 4_000_000:
                    raise ValueError('Response exceeds smoke byte limit')
                record = {'url': url, 'method': 'GET', 'auth_mode': 'anonymous public read',
                          'started_at_utc': started, 'finished_at_utc': utc_now(),
                          'status': response.status, 'attempts': attempts,
                          'server_date': response.headers.get('Date'),
                          'etag': response.headers.get('ETag'),
                          'last_modified': response.headers.get('Last-Modified'),
                          'content_type': response.headers.get('Content-Type')}
            with Path(destination).open('xb') as handle:
                handle.write(body)
            record['sha256'] = sha256(destination)
            write_json(str(destination) + '.http.json', record)
            return json.loads(body)
        except HTTPError as error:
            attempts.append({'attempt': attempt + 1, 'status': error.code})
            if error.code not in {429, 500, 502, 503, 504} or attempt == 2:
                write_json(str(destination) + '.failure.json', {
                    'url': url, 'started_at_utc': started, 'finished_at_utc': utc_now(),
                    'attempts': attempts, 'error': f'HTTP {error.code}'})
                raise
            time.sleep(min(5 * (attempt + 1), 10))
    raise RuntimeError('Unreachable retry state')


def count_value(data):
    if not isinstance(data, list) or len(data) != 1:
        raise ValueError('Count response must have exactly one row')
    value = data[0].get('source_count')
    if isinstance(value, bool) or not re.fullmatch(r'\d+', str(value)):
        raise ValueError('Invalid source count')
    return int(value)


def floating(value):
    if not isinstance(value, str) or 'T' not in value:
        raise ValueError('Timestamp must be a floating ISO date-time string')
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is not None:
        raise ValueError('Timezone offsets are not allowed in floating source fields')
    return parsed


def validate_records(records, start, end, service_type):
    """Raw = retained + rejected; unknowns never coerce to false/zero.

    Parsing failures reject a row. Date-order issues remain retained and get
    explicit warnings, to be excluded from timing in the later governed mart.
    No status mapping, operational count, or timing metric is invented here.
    """
    filters(start, end, service_type)
    if not isinstance(records, list):
        raise ValueError('Data response must be a JSON record array')
    lo, hi = datetime.fromisoformat(start), datetime.fromisoformat(end)
    keys = Counter(r.get('sr_number') for r in records
                   if isinstance(r, dict) and isinstance(r.get('sr_number'), str))
    rejects, warnings, retained = [], [], []
    missing = Counter()
    row_warning_counts = Counter()
    for index, row in enumerate(records):
        errors, row_warnings, parsed_dates = [], [], {}
        if not isinstance(row, dict):
            rejects.append({'row_index': index, 'errors': ['record_not_object']})
            continue
        if set(row) - set(FIELDS):
            errors.append('unapproved_fields')
        key = row.get('sr_number')
        if not isinstance(key, str) or not key.strip():
            errors.append('missing_or_invalid_sr_number')
        elif keys[key] > 1:
            errors.append('duplicate_sr_number_group')
        for field in FIELDS:
            value = row.get(field)  # SODA JSON omits null-valued fields.
            if value is None:
                missing[field] += 1
                continue
            if field in TEXT_FIELDS and not isinstance(value, str):
                errors.append(f'{field}:not_text')
            elif field in DATE_FIELDS:
                try:
                    parsed_dates[field] = floating(value)
                except (ValueError, TypeError):
                    errors.append(f'{field}:invalid_floating_timestamp')
            elif field in {'duplicate', 'legacy_record'} and type(value) is not bool:
                errors.append(f'{field}:not_boolean')
            elif field == 'community_area':
                try:
                    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
                        raise ValueError()
                    number = Decimal(str(value))
                    if not number.is_finite() or number != number.to_integral_value():
                        raise ValueError()
                    if not 1 <= number <= 77:
                        row_warnings.append('community_area_outside_1_to_77')
                except (InvalidOperation, ValueError):
                    errors.append('community_area:not_nullable_integer')
        created = parsed_dates.get('created_date')
        if created is None or not lo <= created < hi:
            errors.append('creation_date_outside_requested_day_or_missing')
        if row.get('sr_type') != service_type:
            errors.append('wrong_service_type')
        closed, modified = parsed_dates.get('closed_date'), parsed_dates.get('last_modified_date')
        if closed and created and closed < created:
            row_warnings.append('closed_before_created')
        if modified and created and modified < created:
            row_warnings.append('modified_before_created')
        if closed and modified and modified < closed:
            row_warnings.append('modified_before_closed')
        if errors:
            rejects.append({'row_index': index, 'errors': sorted(set(errors))})
        else:
            retained.append(row)
        if row_warnings:
            warnings.append({'row_index': index, 'codes': sorted(set(row_warnings))})
            row_warning_counts.update(set(row_warnings))
    key_set = {r.get('sr_number') for r in retained}
    parents_outside = sum(bool(r.get('parent_sr_number')) and
                          r['parent_sr_number'] not in key_set for r in retained)
    report = {
        'scope': 'Structural and field-contract smoke validation; not analytical certification',
        'raw_source_rows': len(records), 'staged_rows': len(retained),
        'source_reject_rows': len(rejects),
        'row_count_reconciliation_pass': len(records) == len(retained) + len(rejects),
        'structural_validation_pass': not rejects,
        'duplicate_key_groups': sum(n > 1 for n in keys.values()),
        'missing_values_by_field_raw': {f: missing[f] for f in FIELDS},
        'status_distribution_raw': dict(sorted(Counter(
            ('<Unknown>' if r.get('status') is None or r.get('status') == '' else
             r['status'] if isinstance(r['status'], str) else '<Invalid type>')
            for r in records if isinstance(r, dict)).items())),
        'duplicate_flag_raw': {label: sum(r.get('duplicate') is value for r in records
                                     if isinstance(r, dict))
                               for label, value in [('true', True), ('false', False), ('unknown', None)]},
        'legacy_flag_raw': {label: sum(r.get('legacy_record') is value for r in records
                                    if isinstance(r, dict))
                            for label, value in [('true', True), ('false', False), ('unknown', None)]},
        'warning_rows': len(warnings), 'warning_counts': dict(sorted(row_warning_counts.items())),
        'parents_outside_selected_cohort': parents_outside,
        'outside_parent_interpretation': 'Allowed: parent may be outside the selected day/type',
        'rejects': rejects, 'warnings': warnings,
        'analytical_status': 'NOT EVALUATED: status mapping, source clock convention, '
                             'observation clock and analytical mart require review',
        'operational_requests': None, 'timing_eligible_requests': None,
        'threshold_eligible_requests': None,
        'quality_exception_share': None,
        'public_timing_metrics_published': False,
    }
    return report


def acquire(target, start, end, service_type, cap=500, fetch=request_json):
    """Create a new immutable run. Any failure remains visibly incomplete."""
    if type(cap) is not int or not 1 <= cap <= 500:
        raise ValueError('Smoke row cap must be an integer from 1 to 500')
    where = filters(start, end, service_type)
    target = Path(target)
    temporary = target.with_name(target.name + '.inprogress')
    if target.exists() or temporary.exists():
        raise FileExistsError('Run paths must be new; never overwrite a source observation')
    temporary.mkdir(parents=True)
    started = utc_now()
    try:
        metadata_before = fetch(META, temporary / 'metadata-before.json')
        schema_check(metadata_before)
        count_url = API + '?' + urlencode({'$select': 'count(*) as source_count', '$where': where})
        before = count_value(fetch(count_url, temporary / 'count-before.json'))
        if not 1 <= before <= cap:
            raise ValueError(f'Source count {before} outside permitted 1..{cap}; do not truncate')
        data_url = API + '?' + urlencode({'$select': ','.join(FIELDS), '$where': where,
                                         '$order': 'sr_number ASC', '$limit': cap + 1})
        records = fetch(data_url, temporary / 'requests.json')
        after = count_value(fetch(count_url, temporary / 'count-after.json'))
        metadata_after = fetch(META, temporary / 'metadata-after.json')
        schema_check(metadata_after)
        if not isinstance(records, list) or not before == len(records) == after or len(records) > cap:
            raise ValueError('Count mismatch or row cap exceeded; snapshot not published')
        validation = validate_records(records, start, end, service_type)
        write_json(temporary / 'validation.json', validation)
        if not validation['structural_validation_pass']:
            raise ValueError('Source contract failed; inspect preserved validation rejects')
        manifest = {
            'manifest_version': 1, 'dataset_id': DATASET, 'dataset_name': metadata_before.get('name'),
            'publisher': metadata_before.get('attribution'), 'dataset_url':
                f'https://{HOST}/Service-Requests/311-Service-Requests/{DATASET}/about_data',
            'api_url': API, 'api_mode': 'SODA2 anonymous GET; bounded public read',
            'start_inclusive': start, 'end_exclusive': end, 'service_types': [service_type],
            'query_filter': where, 'selected_fields': list(FIELDS), 'row_cap': cap,
            'extraction_started_at_utc': started, 'extraction_finished_at_utc': utc_now(),
            'source_count_before': before, 'exported_rows': len(records), 'source_count_after': after,
            'source_rows_updated_at_before': metadata_before.get('rowsUpdatedAt'),
            'source_rows_updated_at_after': metadata_after.get('rowsUpdatedAt'),
            'rows_updated_marker_stable': metadata_before.get('rowsUpdatedAt') == metadata_after.get('rowsUpdatedAt'),
            'atomic_snapshot_guaranteed': False,
            'source_version': 'No immutable City release ID supplied. Local observation is '
                              'identified by UTC window, source update markers and file SHA-256 hashes.',
            'source_timestamp_type': 'floating calendar_date; values preserved without offsets',
            'analysis_as_of_local': None, 'proposed_analysis_timezone': 'America/Chicago',
            'clock_status': 'Source timezone convention not confirmed; no age/threshold results released',
            'status_mapping_applied': False, 'city_sla_assumed': False,
            'license_id': metadata_before.get('licenseId'),
            'terms_review': 'Source says SEE_TERMS_OF_USE. City disclaimer URL returned HTTP 403 '
                            'during review; public redistribution approval remains pending. '
                            'Keep row data private; no open-license assumption.',
            'terms_url': 'https://www.chicago.gov/city/en/narr/foia/data_disclaimer.html',
            'code_files_sha256': {
                'service_operations/smoke.py': sha256(__file__)},
            'validation': {'structural_validation_pass': True,
                           'analytical_certification': False},
        }
        manifest['files'] = {p.name: {'bytes': p.stat().st_size, 'sha256': sha256(p)}
                             for p in sorted(temporary.iterdir()) if p.is_file()}
        write_json(temporary / 'manifest.json', manifest)
        (temporary / 'READY').write_text('Acquisition + structural checks only; not analytical approval.\n',
                                         encoding='utf-8')
        temporary.rename(target)
        return manifest
    except Exception as error:
        write_json(temporary / 'FAILURE.json', {'started_at_utc': started,
                    'failed_at_utc': utc_now(), 'error': f'{type(error).__name__}: {error}'})
        raise


def verify_bundle(root):
    root = Path(root)
    if not (root / 'READY').is_file():
        raise ValueError('Incomplete observation bundle')
    manifest = json.loads((root / 'manifest.json').read_text(encoding='utf-8'))
    for name, expected in manifest['files'].items():
        if Path(name).name != name:
            raise ValueError('Unsafe manifest filename')
        path = root / name
        if path.stat().st_size != expected['bytes'] or sha256(path) != expected['sha256']:
            raise ValueError(f'Observation hash mismatch: {name}')
    records = json.loads((root / 'requests.json').read_text(encoding='utf-8'))
    for filename, field in [('count-before.json', 'source_count_before'),
                            ('count-after.json', 'source_count_after')]:
        if count_value(json.loads((root / filename).read_text(encoding='utf-8'))) != manifest[field]:
            raise ValueError('Raw count response differs from manifest')
    report = validate_records(records, manifest['start_inclusive'], manifest['end_exclusive'],
                              manifest['service_types'][0])
    saved = json.loads((root / 'validation.json').read_text(encoding='utf-8'))
    if report != saved or not report['structural_validation_pass']:
        raise ValueError('Independent validation differs or fails')
    if not manifest['source_count_before'] == len(records) == manifest['source_count_after']:
        raise ValueError('Bundle count reconciliation failed')
    for name in ['metadata-before.json', 'metadata-after.json']:
        schema_check(json.loads((root / name).read_text(encoding='utf-8')))
    return {'hashes_verified': len(manifest['files']), 'revalidation_matches': True,
            'raw_source_rows': len(records), 'analytical_certification': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    get = sub.add_parser('acquire')
    get.add_argument('--start', required=True)
    get.add_argument('--end', required=True)
    get.add_argument('--service-type', required=True)
    get.add_argument('--out', required=True)
    verify = sub.add_parser('verify')
    verify.add_argument('bundle')
    args = parser.parse_args()
    if args.command == 'acquire':
        result = acquire(args.out, args.start, args.end, args.service_type)
        print(json.dumps({'bundle': args.out, 'raw_source_rows': result['exported_rows'],
                          'structural_validation_pass': True, 'analytical_certification': False}, indent=2))
    else:
        print(json.dumps(verify_bundle(args.bundle), indent=2))


if __name__ == '__main__':
    main()
