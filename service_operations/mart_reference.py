"""Independent raw-JSON reference calculations; no SQL/staging/rules imports."""
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo


def days(delta):
    micros = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    return Decimal(micros) / Decimal(86_400_000_000)


def source_cases(records, manifest, review, source_warnings, targets=None):
    """Positive eligibility evaluation directly from the original JSON objects."""
    targets = targets or {}
    as_of = datetime.fromisoformat(manifest['extraction_finished_at_utc']).astimezone(
        ZoneInfo('America/Chicago')).replace(tzinfo=None)
    warning_by_row = defaultdict(list)
    for index, code in source_warnings:
        warning_by_row[index].append(code)
    result = []
    for index, row in enumerate(records):
        dates = {name: datetime.fromisoformat(row[name]) if row.get(name) else None
                 for name in ['created_date','closed_date','last_modified_date']}
        created, closed, modified = (dates[f] for f in ['created_date','closed_date','last_modified_date'])
        kind = row.get('sr_type')
        exclusion = next((reason for condition, reason in [
            (row.get('duplicate') is True, 'source_duplicate'),
            (row.get('legacy_record') is True, 'legacy_record'),
            (kind == '311 INFORMATION ONLY CALL', 'information_only')] if condition), None)
        known = row.get('duplicate') is False and row.get('legacy_record') is False and bool(kind and kind.strip())
        operational = 0 if exclusion else (1 if known else None)
        operational_reason = exclusion or (None if known else 'unknown_operational_inputs')
        mapping = review['status_map'].get(row.get('status'))
        terminal = mapping['is_terminal'] if mapping else None
        outcome = mapping['outcome_category'] if mapping else None
        failures = [
            (operational == 0, 'operational_exclusion'),
            (operational is None, 'unknown_operational_inputs'),
            (created is None, 'missing_created_date'),
            (terminal is None, 'unmapped_status'),
            (created is not None and created > as_of, 'future_creation'),
            (terminal is True and closed is None, 'terminal_without_closure'),
            (terminal is False and closed is not None, 'nonterminal_with_closure'),
            (closed is not None and created is not None and closed < created, 'closure_before_creation'),
            (closed is not None and closed > as_of, 'future_closure'),
            (modified is not None and created is not None and modified < created, 'modification_before_creation'),
            (modified is not None and modified > as_of, 'future_modification'),
        ]
        reason = next((label for failed, label in failures if failed), None)
        state = 'excluded' if operational == 0 else ('invalid' if reason else ('closed' if terminal else 'open'))
        duration = days((closed if state == 'closed' else as_of) - created) if state in {'closed','open'} else None
        target = targets.get(kind)
        eligible = duration is not None and target is not None
        codes = sorted(warning_by_row[index])
        result.append(dict(row_index=index,sr_number=row['sr_number'],status=row.get('status'),sr_type=kind,
            created_day=created.date() if created else None,is_terminal=terminal,outcome_category=outcome,
            outcome_label=outcome or 'Unknown',operational_flag=operational,operational_reason=operational_reason,
            analytic_reason=reason,analytic_state=state,elapsed_days=duration,target_days=target,
            timing_eligible=duration is not None,demo_threshold_eligible=eligible,
            demo_threshold_breached=duration > Decimal(str(target)) if eligible else None,
            warning_codes=codes,warning_count=len(codes),has_warning=bool(codes),
            has_modification_before_closure_warning='modified_before_closed' in codes,
            community_area_key=str(int(Decimal(str(row['community_area'])))) if row.get('community_area') is not None else 'Unknown'))
    return result


def cohort_counts(rows):
    count = lambda predicate: sum(bool(predicate(r)) for r in rows)
    n = len(rows)
    result = dict(raw_source_rows=n,raw_profile_rows=n,audit_staged_rows=n,source_rejected_rows=0,
        staged_rows=n,operational_requests=count(lambda r:r['operational_flag']==1),
        excluded_requests=count(lambda r:r['operational_flag']==0),
        unknown_operational_requests=count(lambda r:r['operational_flag'] is None),
        timing_eligible_requests=count(lambda r:r['timing_eligible']),
        invalid_staged_rows=count(lambda r:r['analytic_state']=='invalid'),
        selected_cohort_open=count(lambda r:r['analytic_state']=='open'),
        completed_closed_requests=count(lambda r:r['analytic_state']=='closed' and r['outcome_category']=='administrative_completed'),
        canceled_closed_requests=count(lambda r:r['analytic_state']=='closed' and r['outcome_category']=='administrative_canceled'),
        warning_rows=count(lambda r:r['has_warning']),warning_entries=sum(r['warning_count'] for r in rows),
        open_threshold_eligible=count(lambda r:r['analytic_state']=='open' and r['demo_threshold_eligible']),
        closed_threshold_eligible=count(lambda r:r['analytic_state']=='closed' and r['demo_threshold_eligible']),
        open_demo_breaches=count(lambda r:r['analytic_state']=='open' and r['demo_threshold_breached'] is True),
        closed_demo_breaches=count(lambda r:r['analytic_state']=='closed' and r['demo_threshold_breached'] is True),
        timing_rows_without_target=count(lambda r:r['timing_eligible'] and r['target_days'] is None),
        count_reconciliation_pass=True)
    result['quality_exception_share'] = Decimal(result['invalid_staged_rows'])/n if n else None
    for state in ['open','closed']:
        denominator = result[f'{state}_threshold_eligible']
        result[f'{state}_demo_breach_rate'] = Decimal(result[f'{state}_demo_breaches'])/denominator if denominator else None
    return result


def percentile(values, fraction):
    values = sorted(values)
    if not values:
        return None
    position = Decimal(len(values)-1)*Decimal(str(fraction))
    low = int(position)
    high = min(low+1,len(values)-1)
    return values[low]+(values[high]-values[low])*(position-low)


def outcome_counts(rows):
    closed = [r['elapsed_days'] for r in rows if r['analytic_state']=='closed']
    opened = [r['elapsed_days'] for r in rows if r['analytic_state']=='open']
    return dict(staged_rows=len(rows),operational_requests=sum(r['operational_flag']==1 for r in rows),
        timing_eligible_requests=len(closed)+len(opened),closed_requests=len(closed),open_requests=len(opened),
        warning_rows=sum(r['has_warning'] for r in rows),median_closed_days=percentile(closed,.5),
        p90_closed_days=percentile(closed,.9),median_open_age_days=percentile(opened,.5),
        p90_open_age_days=percentile(opened,.9))


def duplicate_counts(records):
    counts = Counter('true' if r.get('duplicate') is True else 'false' if r.get('duplicate') is False
                     else 'unknown' if r.get('duplicate') is None else 'invalid_type' for r in records)
    n = len(records)
    return dict(source_duplicate_rows=counts['true'],source_nonduplicate_rows=counts['false'],
        unknown_duplicate_rows=counts['unknown'],invalid_duplicate_type_rows=counts['invalid_type'],
        source_duplicate_share=Decimal(counts['true'])/n if n else None)
