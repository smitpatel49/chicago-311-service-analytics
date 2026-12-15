"""Compare actual synthetic Desktop DAX to labeled Python or live SQL truth."""
import argparse
import json
from pathlib import Path
from workflow_demo.reporting import write
from workflow_demo.reporting_sql import equivalent

def compare(manifest,actual,out):
    expected=json.loads(Path(manifest).read_text(encoding='utf-8-sig'))
    found=json.loads(Path(actual).read_text(encoding='utf-8-sig'))
    rows={r['name']:r['rows'] for r in found['cases']};errors=[];count=0
    assert len(rows)==len(expected['cases'])
    for case in expected['cases']:
        if len(rows.get(case['name'],[]))!=1:raise ValueError('Expected one metric row')
        values=case.get('sql',case.get('expected'))
        row=rows[case['name']][0]
        if set(values)!=set(row):raise ValueError('Measure coverage differs')
        for k,v in values.items():
            count+=1
            if not equivalent(v,row[k]):errors.append(dict(case=case['name'],measure=k,expected=v,actual=row[k]))
    tables={r['ID']:r['Name'] for r in found['tables']}
    relationships=found['relationships']
    expected_edges={('Events','Cases'),('Episodes','Cases')}
    actual_edges={(tables[r['FromTableID']],tables[r['ToTableID']]) for r in relationships}
    structure=(set(tables.values())=={'Cases','Events','Episodes','Provenance'} and len(relationships)==2 and
               actual_edges==expected_edges and all(r['IsActive'] and r['CrossFilteringBehavior']==1 and r['FromCardinality']==2 and r['ToCardinality']==1 for r in relationships))
    result=dict(status='PASS' if not errors and structure else 'FAIL',scenarios=len(rows),comparisons=count,
                reference='Actual live PostgreSQL' if 'sql' in expected['cases'][0] else 'Independent Python retained-snapshot reference;not fresh SQL',
                actual='Actual Power BI Desktop DAX',errors=errors,structure_pass=structure,
                tables=len(tables),active_one_way_many_to_one_relationships=len(relationships),tolerance='1e-8 UTC-hour or rate units')
    write(out,result)
    if result['status']!='PASS':raise ValueError('Synthetic report reconciliation failed')
    return result

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--manifest',required=True);p.add_argument('--actual',required=True);p.add_argument('--out',required=True)
    a=p.parse_args();print(json.dumps(compare(a.manifest,a.actual,a.out),indent=2))
