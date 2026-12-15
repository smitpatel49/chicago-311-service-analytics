"""One explicit original-fictional fixture set; no source imports or resets."""
import argparse
import json
from pathlib import Path
from uuid import uuid4

from workflow_demo.admin import create_personas,provision
from workflow_demo.repository import ROOT
from workflow_demo.service import Workflow


class Scenario:
    def __init__(self,settings,accounts):
        self.settings=settings;self.accounts={a['login']:a for a in accounts};self.workflow=Workflow(settings)

    def command(self,login,action,case=None,**payload):
        raw=dict(environment_id=self.settings.environment_id,operation_id=str(uuid4()),action=action,
                 expected_version=case['version'] if case else 0,reason='Original synthetic demonstration: '+action,payload=payload)
        raw['case_id' if case else 'create_token']=case['case_id'] if case else str(uuid4())
        return self.workflow.submit(self.accounts[login]['user_id'],raw)[1]

    def create(self,summary='Original synthetic example'):
        return self.command('triage','CREATE',summary=summary)

    def triage(self,case,parent=None,duplicate=False):
        return self.command('triage','TRIAGE',case,category='CAT_A',priority='NORMAL',triage_rationale='Original fictional classification review',
            duplicate_disposition='DUPLICATE' if duplicate else 'NOT_DUPLICATE',parent_case_id=parent,
            unlinked_reason='Original synthetic duplicate; parent not established' if duplicate and parent is None else None)

    def assigned(self,case,worker='worker1'):
        return self.command('lead','ASSIGN',case,worker_id=self.accounts[worker]['user_id'])

    def started(self,case,worker='worker1'):return self.command(worker,'START',case)

    def resolved(self,case,worker='worker1'):
        return self.command(worker,'RESOLVE',case,resolution_summary='Fictional demo work submitted for independent review',
            evidence_ref='DEMO-EVIDENCE-'+str(uuid4()),evidence_note='Original synthetic note: the fictional checklist was reviewed. This is not evidence of real City service.')

    def closed(self,case):
        from workflow_demo.queries import detail
        r=detail(self.settings,self.accounts['verifier']['user_id'],case['case_id'])['resolution']
        return self.command('verifier','VERIFY_PASS',case,resolution_event_id=r['event_id'],evidence_ref=r['payload']['evidence_ref'])


def seed(settings,accounts,manifest_path):
    manifest_path=Path(manifest_path)
    if manifest_path.exists():return json.loads(manifest_path.read_text())
    with settings.connect() as conn:
        if conn.execute('SELECT count(*) AS n FROM workflow.demo_cases').fetchone()['n']:
            raise ValueError('Queue already contains cases; refusing to reseed or reset.')
    s=Scenario(settings,accounts);cases=[]
    cases.append(s.create('Fictional intake awaiting classification'))
    cases.append(s.triage(s.create('Synthetic category review complete')))
    cases.append(s.assigned(s.triage(s.create('Fictional task assigned to demo Worker'))))
    active=s.started(s.assigned(s.triage(s.create('Synthetic case with an explicit blocked note'))))
    cases.append(s.command('worker1','SET_BLOCK',active,blocked=True))
    cases.append(s.resolved(s.started(s.assigned(s.triage(s.create('Fictional resolution awaiting independent verification')),'worker2'),'worker2'),'worker2'))
    cases.append(s.closed(s.resolved(s.started(s.assigned(s.triage(s.create('Synthetic completed episode with retained evidence')))))))
    cases.append(s.command('lead','CANCEL',s.create('Synthetic intake canceled before triage'),reason_code='OTHER'))
    reviewed=s.triage(s.create('Fictional duplicate canceled as a distinct outcome'),parent=cases[0]['case_id'],duplicate=True)
    cases.append(s.command('lead','CANCEL',reviewed,reason_code='DUPLICATE'))
    result=dict(environment_id=settings.environment_id,seed_version='original-synthetic-v1',case_count=len(cases),cases=cases,
                statement='Invented non-personal cases only; no source rows cloned. No achieved service or business outcome claimed.')
    with manifest_path.open('x',encoding='utf-8') as f:json.dump(result,f,indent=2)
    return result


def main():
    q=ROOT/'artifacts/private/s08-2026-12-05-run001'
    q.mkdir(parents=True,exist_ok=True)
    settings,_=provision()
    accounts=create_personas(settings,q/'demo-credentials.json')
    result=seed(settings,accounts,q/'seed-manifest.json')
    print(json.dumps({k:result[k] for k in ('environment_id','seed_version','case_count')}))


if __name__=='__main__':main()
