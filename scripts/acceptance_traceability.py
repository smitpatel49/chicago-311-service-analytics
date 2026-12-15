"""Standard-library technical acceptance gate; design export is never execution."""
def assess(spec,results,scope):
    requirements={r['functional_id']:r['priority'] for r in spec['functional_requirements']}
    requirements.update({r['id']:r['priority'] for r in spec['nonfunctional_requirements']})
    tests={r['test_id'] for r in spec['acceptance_cases']}
    coverage={r['requirement_id']:r for r in spec['coverage']}
    missing=[]
    for rid,priority in requirements.items():
        row=coverage.get(rid,{})
        ids=set(filter(None,row.get('test_ids','').split(';')))
        if priority=='Must' and (not row.get('feature') or not row.get('implementation_location') or not ids or not ids<=tests):missing.append(rid)
    pending=sorted(t for t in scope if results.get(t,{}).get('status') not in ('Passed','Deferred'))
    deferred=sorted(t for t in scope if results.get(t,{}).get('status')=='Deferred')
    invalid_deferrals=[t for t in deferred if t!='US50' or not results[t].get('reason')]
    # S08 scope readiness must not conceal untouched legacy/wider-feature acceptance.
    full_pending=sorted(t for t in tests if results.get(t,{}).get('status')!='Passed' and t not in ('US09','US50'))
    return dict(structural_pass=not missing,missing_must_links=sorted(missing),scope_pending=pending,
        deferred=deferred,invalid_deferrals=invalid_deferrals,
        scope_ready=not(missing or pending or invalid_deferrals),full_release_pending=full_pending,
        full_release_ready=not(missing or full_pending or invalid_deferrals),business_uat='Not run')
