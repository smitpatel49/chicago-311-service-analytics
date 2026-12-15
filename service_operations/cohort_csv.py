"""WA05 bounded public interval acquisition; original v1/WA04 loaders unchanged."""
from collections import Counter,defaultdict
from datetime import date,datetime,timedelta
import hashlib
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import Request,urlopen

from service_operations import public_csv as pc
from service_operations.smoke import FIELDS,validate_records,schema_check
from scripts.extract_month import build_where,inspect_export,read_source_count

FORMAT='311-public-csv-interval-1'
READY='Complete bounded interval acquisition only; no database/mart acceptance.\n'
CAP=25000
BYTE_CAP=8_000_000
TYPES=('Graffiti Removal Request','Street Light Out Complaint','Abandoned Vehicle Complaint')
FILES={'metadata-before.json','source-count-before.csv','requests.csv','requests-recheck.csv',
       'source-count-after.csv','metadata-after.json','validation.json'}
REQUESTS=pc.REQUEST_FILES


class LimitExceeded(ValueError):pass


def scope(start,end,kind,cap=CAP):
    where=build_where(start,end,[kind])
    lo,hi=date.fromisoformat(start),date.fromisoformat(end)
    if not date(2025,1,1)<=lo<hi<=date(2026,1,1) or not 1<=(hi-lo).days<=31:
        raise ValueError('WA05 permits bounded1..31-day intervals within2025 only')
    if kind not in TYPES:raise ValueError('Exact recommended service type required')
    if type(cap) is not int or not 1<=cap<=CAP:raise ValueError('Interval row cap must be1..25000')
    return where


def validate_csv(path,start,end,kind):
    profile=inspect_export(path,start,end,[kind])
    records=pc.csv_records(path)
    groups=defaultdict(list)
    for index,row in enumerate(records):groups[datetime.fromisoformat(row['created_date']).date()].append((index,row))
    rejects=[];warnings=[];missing=Counter();codes=Counter()
    for day,items in sorted(groups.items()):
        checked=validate_records([row for _,row in items],day.isoformat(),(day+timedelta(days=1)).isoformat(),kind)
        for reject in checked['rejects']:rejects.append(dict(row_index=items[reject['row_index']][0],errors=reject['errors']))
        for warning in checked['warnings']:
            warnings.append(dict(row_index=items[warning['row_index']][0],codes=warning['codes']))
            codes.update(warning['codes'])
        missing.update(checked['missing_values_by_field_raw'])
    operational=[r for r in records if r.get('duplicate') is False and r.get('legacy_record') is False]
    status=lambda rows:dict(sorted(Counter(r.get('status') or '<Unknown>' for r in rows).items()))
    result=dict(scope='Interval acquisition field validation; not broader SQL/BI timing certification',
        raw_source_rows=len(records),retained_rows=len(records)-len(rejects),source_reject_rows=len(rejects),
        structural_validation_pass=not rejects,row_count_reconciliation_pass=len(records)==len(records)-len(rejects)+len(rejects),
        unique_request_ids=profile['row_count'],missing_values_by_field_raw={f:missing[f] for f in FIELDS},
        status_distribution_raw=status(records),preliminary_operational_candidates=len(operational),
        preliminary_operational_outcomes=status(operational),
        source_marked_duplicates=sum(r.get('duplicate') is True for r in records),
        unknown_duplicate_flags=sum(r.get('duplicate') is None for r in records),
        legacy_true=sum(r.get('legacy_record') is True for r in records),
        unknown_legacy_flags=sum(r.get('legacy_record') is None for r in records),
        warning_rows=len(warnings),warning_counts=dict(sorted(codes.items())),
        warning_outcomes=dict(sorted(Counter(records[w['row_index']].get('status') or '<Unknown>' for w in warnings).items())),
        rejects=sorted(rejects,key=lambda r:r['row_index']),warnings=sorted(warnings,key=lambda r:r['row_index']),
        timing_eligible_requests=None,threshold_eligible_requests=None,public_timing_metrics_published=False)
    return profile,result


def fetch(label,url,destination):
    """Official anonymous GET; failures/partial bytes retained, no in-place retry."""
    if url==pc.META:return pc.public_get(label,url,destination)
    parsed=urlparse(url)
    if parsed.scheme!='https' or parsed.netloc!='data.cityofchicago.org' or parsed.path!='/resource/v6vf-nfxy.csv':
        raise ValueError('Only fixed official public CSV URL permitted')
    started=pc.now()
    req=Request(url,method='GET',headers={'Accept':'text/csv','User-Agent':'Chicago311-WA05/1'})
    with urlopen(req,timeout=45) as response:
        if response.url!=url or response.status!=200 or 'csv' not in response.headers.get('Content-Type','').lower():
            raise ValueError('Unexpected official CSV response')
        total=0;hasher=hashlib.sha256()
        with Path(destination).open('xb') as f:
            while True:
                chunk=response.read(64*1024)
                if not chunk:break
                total+=len(chunk)
                if total>BYTE_CAP:raise LimitExceeded('Bounded response exceeds8MB')
                f.write(chunk);hasher.update(chunk)
        return dict(label=label,url=url,method='GET',status=200,started_at_utc=started,finished_at_utc=pc.now(),
            auth_mode='anonymous; no credentials/token/cookies',received_bytes=total,received_body_sha256=hasher.hexdigest(),
            saved_file_sha256=pc.digest(destination),raw_response_saved=True,server_date=response.headers.get('Date'),
            content_type=response.headers.get('Content-Type','').lower())


def _declarations(m):
    expected={'format','run_id','start_inclusive','end_exclusive','service_types','selected_fields','row_cap','byte_cap',
        'source_count_before','exported_rows','source_count_after','source_marker_before','source_marker_after',
        'repeated_csv_sha256','extraction_started_at_utc','extraction_finished_at_utc','query_filter','requests',
        'execution_mode','source_url','atomic_snapshot_guaranteed','staging_compatible','city_operational_writes',
        'pipeline_sha256','files','consistency_note'}
    if type(m) is not dict or set(m)!=expected or m['format']!=FORMAT:raise ValueError('Interval manifest contract mismatch')
    if m['selected_fields']!=list(FIELDS) or m['source_url']!=pc.API:raise ValueError('Unapproved interval fields/source')
    if type(m['service_types']) is not list or len(m['service_types'])!=1:raise ValueError('One exact interval type required')
    where=scope(m['start_inclusive'],m['end_exclusive'],m['service_types'][0],m['row_cap'])
    if m['query_filter']!=where or type(m['byte_cap']) is not int or m['byte_cap']!=BYTE_CAP:raise ValueError('Scope/byte bound differs')
    if any(type(m[k]) is not int or m[k]<0 for k in ('source_count_before','source_count_after','exported_rows','source_marker_before','source_marker_after')):
        raise ValueError('Counts/markers must be integers, not Boolean')
    if any(m[k] is not False for k in ('atomic_snapshot_guaranteed','staging_compatible','city_operational_writes')):raise ValueError('Unsupported interval guarantee')
    if m['execution_mode'] not in ('live public CSV GET','injected synthetic; no live access claim'):raise ValueError('Unknown acquisition mode')
    if not isinstance(m['run_id'],str) or not m['run_id'] or '/' in m['run_id'] or '\\' in m['run_id'] or m['run_id'].endswith('.inprogress'):raise ValueError('Invalid interval identity')
    if type(m['files']) is not dict or set(m['files'])!=FILES:raise ValueError('Interval file contract mismatch')
    for v in m['files'].values():
        if type(v) is not dict or set(v)!={'bytes','sha256'} or type(v['bytes']) is not int or v['bytes']<0 or not isinstance(v['sha256'],str) or len(v['sha256'])!=64:
            raise ValueError('Invalid interval file hash/size')
    start=datetime.fromisoformat(m['extraction_started_at_utc']);end=datetime.fromisoformat(m['extraction_finished_at_utc'])
    if any(t.utcoffset() is None or t.utcoffset().total_seconds()!=0 for t in (start,end)) or start>end:raise ValueError('Invalid UTC window')
    if type(m['requests']) is not list or len(m['requests'])!=6:raise ValueError('Incomplete interval request sequence')
    count_url=pc.query_url('count(*) AS source_count',where,1)
    data_url=pc.query_url(','.join(FIELDS),where,m['row_cap']+1,'sr_number ASC')
    previous=start
    for record,(label,name) in zip(m['requests'],REQUESTS):
        url=pc.META if label.startswith('metadata') else count_url if label.startswith('count') else data_url
        if type(record) is not dict or record.get('label')!=label or record.get('url')!=url:raise ValueError('Interval request URL/order mismatch')
        digest=m['files'][name]['sha256']
        if m['execution_mode'].startswith('injected'):
            if set(record)!={'label','url','execution','saved_sha256'} or record['execution']!='synthetic offline fixture' or record['saved_sha256']!=digest:
                raise ValueError('Synthetic interval provenance differs')
        else:
            is_meta=label.startswith('metadata')
            if (record.get('method')!='GET' or type(record.get('status')) is not int or record['status']!=200
                or record.get('auth_mode')!='anonymous; no credentials/token/cookies'
                or record.get('saved_file_sha256')!=digest or record.get('raw_response_saved') is not (not is_meta)
                or type(record.get('received_bytes')) is not int or not 0<=record['received_bytes']<=(pc.BYTE_CAP if is_meta else BYTE_CAP)):
                raise ValueError('Live interval response evidence mismatch')
            if not is_meta and (record.get('received_body_sha256')!=digest or record['received_bytes']!=m['files'][name]['bytes']):raise ValueError('Wire CSV hash/size mismatch')
            content=record.get('content_type','')
            if ('json' if is_meta else 'csv') not in content.lower():raise ValueError('Interval response content type mismatch')
            first=datetime.fromisoformat(record['started_at_utc']);last=datetime.fromisoformat(record['finished_at_utc'])
            if any(t.utcoffset() is None or t.utcoffset().total_seconds()!=0 for t in (first,last)) or not previous<=first<=last<=end:raise ValueError('Request interval time/order mismatch')
            previous=last


def acquire(start,end,kind,target,*,cap=CAP,transport=None):
    where=scope(start,end,kind,cap);injected=transport is not None;transport=transport or fetch
    target=Path(target);pending=target.with_name(target.name+'.inprogress')
    if target.name.endswith('.inprogress') or target.exists() or target.is_symlink():raise FileExistsError('New published interval name required')
    target.parent.mkdir(parents=True,exist_ok=True);pending.mkdir();started=pc.now();records=[]
    current={}
    def get(label,url,name):
        current.clear();current.update(label=label,url=url,file=name)
        try:records.append(transport(label,url,pending/name))
        except HTTPError as error:
            body=error.read(4096)
            with (pending/'http-error-body.txt').open('xb') as f:f.write(body)
            raise
    try:
        get('metadata-before',pc.META,'metadata-before.json');before_marker=pc.marker(pc.read_json(pending/'metadata-before.json'))
        count_url=pc.query_url('count(*) AS source_count',where,1)
        get('count-before',count_url,'source-count-before.csv');before=read_source_count(pending/'source-count-before.csv')
        if before>cap:raise LimitExceeded('Source interval count exceeds row cap; split without truncation')
        data_url=pc.query_url(','.join(FIELDS),where,cap+1,'sr_number ASC')
        get('data',data_url,'requests.csv');profile,validation=validate_csv(pending/'requests.csv',start,end,kind)
        pc.write_json(pending/'validation.json',validation)
        if not validation['structural_validation_pass']:raise ValueError('Interval source contract failed')
        get('data-recheck',data_url,'requests-recheck.csv')
        second=inspect_export(pending/'requests-recheck.csv',start,end,[kind])
        get('count-after',count_url,'source-count-after.csv');after=read_source_count(pending/'source-count-after.csv')
        get('metadata-after',pc.META,'metadata-after.json');after_marker=pc.marker(pc.read_json(pending/'metadata-after.json'))
        if not before==after==profile['row_count']==second['row_count']:raise ValueError('Interval counts/rows differ')
        if profile['sha256']!=second['sha256']:raise ValueError('Interval repeated CSV differs')
        if before_marker!=after_marker:raise ValueError('Interval source update marker changed')
        m=dict(format=FORMAT,run_id=target.name,start_inclusive=start,end_exclusive=end,service_types=[kind],selected_fields=list(FIELDS),row_cap=cap,byte_cap=BYTE_CAP,
            source_count_before=before,exported_rows=profile['row_count'],source_count_after=after,source_marker_before=before_marker,source_marker_after=after_marker,
            repeated_csv_sha256=profile['sha256'],extraction_started_at_utc=started,extraction_finished_at_utc=pc.now(),query_filter=where,requests=records,
            execution_mode='injected synthetic; no live access claim' if injected else 'live public CSV GET',source_url=pc.API,
            atomic_snapshot_guaranteed=False,staging_compatible=False,city_operational_writes=False,pipeline_sha256=pc.digest(__file__),
            files={p.name:dict(bytes=p.stat().st_size,sha256=pc.digest(p)) for p in pending.iterdir() if p.is_file()},
            consistency_note='Counts, repeated bytes and observed markers agree; not an atomic snapshot or proof against invisible mutations. Individual batch windows retained.')
        _declarations(m);pc.write_json(pending/'manifest.json',m);(pending/'READY').write_text(READY,encoding='utf-8')
        if target.exists():raise FileExistsError('Competing interval output exists')
        pending.rename(target);return target
    except Exception as e:
        failure=dict(status='failed',started_at_utc=started,failed_at_utc=pc.now(),exception_type=type(e).__name__,message=str(e)[:500],completed_requests=records,last_attempted_request=current,
                     recovery='Preserve pending path; use a NEW name. Split bounded interval if too large or persistently unavailable.')
        if isinstance(e,HTTPError):failure['http_status']=e.code
        pc.write_json(pending/'FAILURE.json',failure);raise


def verify(root):
    root=Path(root)
    if root.is_symlink() or root.name.endswith('.inprogress') or (root/'FAILURE.json').exists() or not (root/'READY').is_file():raise ValueError('Incomplete interval')
    if (root/'READY').read_text(encoding='utf-8')!=READY:raise ValueError('Wrong interval readiness')
    if any(p.is_symlink() for p in root.iterdir()):raise ValueError('Symlink interval members refused')
    m=pc.read_json(root/'manifest.json');_declarations(m)
    if {p.name for p in root.iterdir()}!=FILES|{'manifest.json','READY'}:raise ValueError('Unexpected interval contents')
    for name,entry in m['files'].items():
        p=root/name
        if not p.is_file() or p.stat().st_size!=entry['bytes'] or pc.digest(p)!=entry['sha256']:raise ValueError('Interval hash/size mismatch')
    for name,key in [('source-count-before.csv','source_count_before'),('source-count-after.csv','source_count_after')]:
        if read_source_count(root/name)!=m[key]:raise ValueError('Saved interval count mismatch')
    for name,key in [('metadata-before.json','source_marker_before'),('metadata-after.json','source_marker_after')]:
        if pc.marker(pc.read_json(root/name))!=m[key]:raise ValueError('Saved interval source marker mismatch')
    profile,validation=validate_csv(root/'requests.csv',m['start_inclusive'],m['end_exclusive'],m['service_types'][0])
    if not validation['structural_validation_pass'] or validation!=pc.read_json(root/'validation.json'):raise ValueError('Interval revalidation differs')
    if not profile['row_count']==m['exported_rows']==m['source_count_before']==m['source_count_after'] or profile['row_count']>m['row_cap']:raise ValueError('Interval count reconciliation failed')
    if not profile['sha256']==pc.digest(root/'requests-recheck.csv')==m['repeated_csv_sha256'] or m['source_marker_before']!=m['source_marker_after']:raise ValueError('Interval observed consistency failed')
    return dict(status='PASS',rows=profile['row_count'],warning_rows=validation['warning_rows'],manifest_sha256=pc.digest(root/'manifest.json'))


def select_latest(observations):
    """Pure overlap policy: exact copies dedupe; conflicts require ordered versions."""
    selected={};exact=0;superseded=0
    for row,provenance in observations:
        key=row['sr_number'];old=selected.get(key)
        if old is None:selected[key]=(row,provenance);continue
        if old[0]==row:exact+=1;continue
        a,b=old[0].get('last_modified_date'),row.get('last_modified_date')
        if not a or not b:raise ValueError('Conflicting record with missing version timestamp: '+key)
        first,last=datetime.fromisoformat(a),datetime.fromisoformat(b)
        if first==last:raise ValueError('Conflicting fields at equal modification timestamp: '+key)
        superseded+=1
        if last>first:selected[key]=(row,provenance)
    return selected,dict(exact_repeated_records=exact,superseded_versions=superseded)


def check_coverage(batches,start,end,types=TYPES):
    for kind in types:
        intervals=sorted((m['start_inclusive'],m['end_exclusive']) for m in batches if m['service_types']==[kind])
        cursor=start
        for lo,hi in intervals:
            if lo!=cursor:raise ValueError('Gap/overlap in selected coverage for '+kind)
            cursor=hi
        if cursor!=end:raise ValueError('Incomplete selected coverage for '+kind)
    if any(m['service_types'][0] not in types for m in batches):raise ValueError('Unexpected cohort type')
    return True
