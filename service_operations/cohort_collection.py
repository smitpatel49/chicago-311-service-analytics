"""WA05 collection evidence: coverage, version conflicts and independent counts."""
from collections import Counter
import csv
from datetime import datetime
import json
from pathlib import Path

from service_operations import cohort_csv as cc,public_csv as pc
from service_operations.smoke import FIELDS

ROOT=Path(__file__).resolve().parents[1]
FORMAT='311-cohort-collection-1'
READY='Complete private derived cohort collection; no SQL/BI/atomic snapshot acceptance.\n'


def wire(row):
    return {k:'' if row.get(k) is None else ('true' if row[k] is True else 'false' if row[k] is False else row[k]) for k in FIELDS}


def build(bundles,start,end,target):
    target=Path(target);pending=target.with_name(target.name+'.inprogress')
    if target.exists() or target.name.endswith('.inprogress'):raise FileExistsError('New collection name required')
    target.parent.mkdir(parents=True,exist_ok=True);pending.mkdir()
    try:
        manifests=[];inputs=[]
        for bundle in bundles:
            bundle=Path(bundle).resolve()
            if not bundle.is_relative_to(ROOT/'data/raw'):raise ValueError('Only project raw interval inputs allowed')
            cc.verify(bundle);m=pc.read_json(bundle/'manifest.json');manifests.append(m)
            inputs.append(dict(bundle=bundle.relative_to(ROOT).as_posix(),manifest_sha256=pc.digest(bundle/'manifest.json')))
        cc.check_coverage(manifests,start,end)
        def observations():
            for entry in inputs:
                for index,row in enumerate(pc.csv_records(ROOT/entry['bundle']/'requests.csv')):
                    yield row,dict(bundle=entry['bundle'],row_index=index)
        selected,overlaps=cc.select_latest(observations())
        with (pending/'selected-records.csv').open('x',encoding='utf-8',newline='') as f, (pending/'selected-provenance.jsonl').open('x',encoding='utf-8') as provenance:
            writer=csv.DictWriter(f,fieldnames=list(FIELDS),lineterminator='\n');writer.writeheader()
            for key,(row,source) in sorted(selected.items()):
                writer.writerow(wire(row));provenance.write(json.dumps(dict(sr_number=key,**source))+'\n')
        profiles={}
        for index,kind in enumerate(cc.TYPES):
            path=pending/f'type-{index}.csv'
            with path.open('x',encoding='utf-8',newline='') as f:
                writer=csv.DictWriter(f,fieldnames=list(FIELDS),lineterminator='\n');writer.writeheader()
                for _,(row,_) in sorted(selected.items()):
                    if row['sr_type']==kind:writer.writerow(wire(row))
            _,profiles[kind]=cc.validate_csv(path,start,end,kind)
            if not profiles[kind]['structural_validation_pass']:raise ValueError('Selected collection validation failed')
        raw_rows=sum(m['exported_rows'] for m in manifests)
        if raw_rows!=len(selected)+overlaps['exact_repeated_records']+overlaps['superseded_versions']:
            raise ValueError('Raw/selected/overlap reconciliation failed')
        status=Counter();op_status=Counter();warning_status=Counter();warning_codes=Counter()
        for profile in profiles.values():
            status.update(profile['status_distribution_raw']);op_status.update(profile['preliminary_operational_outcomes'])
            warning_status.update(profile['warning_outcomes']);warning_codes.update(profile['warning_counts'])
        summary=dict(acquired_raw_rows=raw_rows,unique_selected_rows=len(selected),overlap_policy_counts=overlaps,
            raw_outcomes=dict(sorted(status.items())),preliminary_operational_candidates=sum(p['preliminary_operational_candidates'] for p in profiles.values()),
            preliminary_operational_outcomes=dict(sorted(op_status.items())),source_marked_duplicate_rows=sum(p['source_marked_duplicates'] for p in profiles.values()),
            warning_rows=sum(p['warning_rows'] for p in profiles.values()),warning_outcomes=dict(sorted(warning_status.items())),warning_codes=dict(sorted(warning_codes.items())),
            timing_eligible_requests=None,profile_by_type=profiles)
        pc.write_json(pending/'profile.json',summary)
        manifest=dict(format=FORMAT,source_dataset='v6vf-nfxy',start_inclusive=start,end_exclusive=end,
            service_types=list(cc.TYPES),selected_fields=list(FIELDS),inputs=inputs,
            extraction_started_at_utc=min(m['extraction_started_at_utc'] for m in manifests),
            extraction_finished_at_utc=max(m['extraction_finished_at_utc'] for m in manifests),
            batch_count=len(inputs),acquired_raw_rows=raw_rows,unique_selected_rows=len(selected),overlap_policy_counts=overlaps,
            interval_execution_modes=sorted(set(m['execution_mode'] for m in manifests)),
            atomic_snapshot_guaranteed=False,SQL_or_BI_loaded=False,
            version_policy='Exact selected-field copies dedupe; differing rows require both modification timestamps; larger timestamp wins; equal/missing conflicting timestamps block. No extract-order tie breaking.',
            derived_csv_note='Reserialized selected fields, NOT raw response byte identity; original interval files remain immutable.',
            observation_note='Latest source states observed over batch retrieval windows; not reconstructed2025 status history or an atomic year snapshot.',
            pipeline_sha256=pc.digest(__file__),files={p.name:dict(bytes=p.stat().st_size,sha256=pc.digest(p)) for p in pending.iterdir() if p.is_file()})
        pc.write_json(pending/'manifest.json',manifest);(pending/'READY').write_text(READY,encoding='utf-8')
        if target.exists():raise FileExistsError('Competing collection output')
        pending.rename(target);return target
    except Exception as error:
        pc.write_json(pending/'FAILURE.json',dict(status='failed',at_utc=pc.now(),exception_type=type(error).__name__,message=str(error)[:500],recovery='Preserve this path; use a NEW collection name.'))
        raise


def verify(root):
    """Independently count wire cells and choose versions; no selection helper."""
    root=Path(root)
    if root.name.endswith('.inprogress') or (root/'FAILURE.json').exists() or not (root/'READY').is_file() or (root/'READY').read_text(encoding='utf-8')!=READY:
        raise ValueError('Incomplete collection')
    m=pc.read_json(root/'manifest.json')
    if m.get('format')!=FORMAT or m.get('source_dataset')!='v6vf-nfxy' or m.get('selected_fields')!=list(FIELDS) or m.get('service_types')!=list(cc.TYPES):raise ValueError('Collection scope contract mismatch')
    if m.get('atomic_snapshot_guaranteed') is not False or m.get('SQL_or_BI_loaded') is not False:raise ValueError('Unsupported collection guarantee')
    expected_files={'selected-records.csv','selected-provenance.jsonl','profile.json','type-0.csv','type-1.csv','type-2.csv'}
    if set(m['files'])!=expected_files or {p.name for p in root.iterdir()}!=expected_files|{'READY','manifest.json'}:raise ValueError('Unexpected collection files')
    for name,value in m['files'].items():
        p=root/name
        if p.is_symlink() or p.stat().st_size!=value['bytes'] or pc.digest(p)!=value['sha256']:raise ValueError('Collection hash/size mismatch')
    def rows(path):
        with Path(path).open(encoding='utf-8-sig',newline='') as f:
            reader=csv.reader(f,strict=True)
            if next(reader,None)!=list(FIELDS):raise ValueError('Independent header check failed')
            for row in reader:
                if len(row)!=len(FIELDS):raise ValueError('Independent wire width check failed')
                yield tuple(row)
    expected={};raw=0;exact=0;older=0;manifests=[]
    for entry in m['inputs']:
        path=(ROOT/entry['bundle']).resolve()
        if not path.is_relative_to(ROOT/'data/raw') or pc.digest(path/'manifest.json')!=entry['manifest_sha256']:raise ValueError('Input identity changed')
        cc.verify(path);meta=pc.read_json(path/'manifest.json');manifests.append(meta)
        count=0
        for row in rows(path/'requests.csv'):
            count+=1;key=row[0]
            if key not in expected:expected[key]=row;continue
            if expected[key]==row:exact+=1;continue
            a,b=expected[key][7],row[7]
            if not a or not b or datetime.fromisoformat(a)==datetime.fromisoformat(b):raise ValueError('Unresolved independent version conflict')
            older+=1
            if datetime.fromisoformat(b)>datetime.fromisoformat(a):expected[key]=row
        if count!=meta['exported_rows']:raise ValueError('Independent input count differs')
        raw+=count
    cc.check_coverage(manifests,m['start_inclusive'],m['end_exclusive'])
    actual={}
    for row in rows(root/'selected-records.csv'):
        if row[0] in actual:raise ValueError('Selected output contains repeated IDs')
        actual[row[0]]=row
    if actual!=expected or raw!=m['acquired_raw_rows'] or len(actual)!=m['unique_selected_rows'] or len(m['inputs'])!=m['batch_count']:
        raise ValueError('Independent combined identity/count proof failed')
    if m['overlap_policy_counts']!=dict(exact_repeated_records=exact,superseded_versions=older):raise ValueError('Overlap proof differs')
    profile=pc.read_json(root/'profile.json');status=Counter(row[4] or '<Unknown>' for row in actual.values())
    if dict(sorted(status.items()))!=profile['raw_outcomes'] or profile['unique_selected_rows']!=len(actual):raise ValueError('Independent outcome counts differ')
    for index,kind in enumerate(cc.TYPES):
        part={r[0]:r for r in rows(root/f'type-{index}.csv')}
        if part!={k:r for k,r in actual.items() if r[1]==kind}:raise ValueError('Per-type selected counts differ')
    return dict(status='PASS',batch_count=len(manifests),raw_rows=raw,unique_selected_rows=len(actual),
        exact_repeated_records=exact,superseded_versions=older,raw_outcomes=dict(sorted(status.items())),
        independent_wire_count_and_identity_proof=True,coverage_complete=True,atomic_snapshot_guaranteed=False)
