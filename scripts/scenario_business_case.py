"""Pure S11 scenario arithmetic. No database, network or workflow access."""
import argparse
from fractions import Fraction
import json
import math
from pathlib import Path

CASE_KEYS={'adoption','minutes_reduction','discovery_hours','build_hours','training_hours','qa_hours_month','maintenance_hours_month'}
COMMON_KEYS={'monthly_requests','baseline_minutes','ramp_months','ramp_fraction'}

def number(value,name):
    if type(value) not in (int,float) or not math.isfinite(value):
        raise ValueError('Required finite numeric assumption: '+name)
    return Fraction(str(value))

def calculate(common,case,months=12):
    if type(months) is not int or months!=12:raise ValueError('This contract models exactly12 illustrative months')
    if set(common)!=COMMON_KEYS or set(case)!=CASE_KEYS:raise ValueError('Missing or extra assumption keys')
    p={k:number(v,k) for k,v in {**common,**case}.items()}
    if any(p[k]<0 for k in p if k!='minutes_reduction'):raise ValueError('Nonnegative volume/time/effort required')
    if not 0<=p['adoption']<=1 or not 0<=p['ramp_fraction']<=1:raise ValueError('Fractions must be within0..1')
    if p['ramp_months']!=int(p['ramp_months']) or not 0<=p['ramp_months']<=months:raise ValueError('Ramp must be an integer within0..12')
    if not -p['baseline_minutes']<=p['minutes_reduction']<=p['baseline_minutes']:raise ValueError('Reduction outside +/- baseline minutes')
    setup=sum(p[k] for k in ['discovery_hours','build_hours','training_hours'])
    overhead=p['qa_hours_month']+p['maintenance_hours_month'];cumulative=Fraction(0);records=[]
    for month in range(1,months+1):
        adoption=p['adoption']*(p['ramp_fraction'] if month<=p['ramp_months'] else 1)
        adopted=p['monthly_requests']*adoption
        reference=p['monthly_requests']*p['baseline_minutes']/60
        gross=adopted*p['minutes_reduction']/60
        proposed=reference-gross+overhead
        recurring_net=gross-overhead;one_off=setup if month==1 else Fraction(0)
        net=recurring_net-one_off;cumulative+=net
        records.append(dict(month=month,adoption=adoption,adopted_requests=adopted,reference_hours=reference,gross_hours=gross,
            recurring_overhead_hours=overhead,proposed_recurring_hours=proposed,net_recurring_hours=recurring_net,setup_hours=one_off,net_hours=net,cumulative_net_hours=cumulative))
    total={k:sum(r[k] for r in records) for k in ['adopted_requests','reference_hours','gross_hours','recurring_overhead_hours','proposed_recurring_hours','net_recurring_hours','setup_hours','net_hours']}
    total['first_nonnegative_cumulative_month']=next((r['month'] for r in records if r['cumulative_net_hours']>=0),None)
    total['break_even_minutes_reduction']=((total['recurring_overhead_hours']+total['setup_hours'])*60/total['adopted_requests'] if total['adopted_requests'] else None)
    return dict(monthly=records,total=total)

def json_ready(value):
    if isinstance(value,Fraction):return float(value)
    if isinstance(value,dict):return {k:json_ready(v) for k,v in value.items()}
    if isinstance(value,list):return [json_ready(v) for v in value]
    return value

def run(contract):
    return {name:calculate(contract['common'],case,contract['horizon_months']) for name,case in contract['cases'].items()}

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--contract',required=True,type=Path);parser.add_argument('--out',required=True,type=Path)
    args=parser.parse_args();contract=json.loads(args.contract.read_text(encoding='utf-8-sig'))
    result=json_ready(run(contract))
    with args.out.open('x',encoding='utf-8') as f:json.dump(dict(status='Modeled only;not measured benefits',results=result),f,indent=2)
    print(json.dumps({k:v['total'] for k,v in result.items()},indent=2))
