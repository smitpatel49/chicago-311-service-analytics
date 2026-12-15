"""Independent scenario identities, horizon/ramp boundaries and missing-vs-zero."""
from decimal import Decimal as D
import json
from pathlib import Path
import unittest
from scripts.scenario_business_case import calculate,run

ROOT=Path(__file__).resolve().parents[1]
class ScenarioCase(unittest.TestCase):
    def setUp(self):
        self.contract=json.loads((ROOT/'planning/S11 Scenario Contract - 2026-12-13.json').read_text())
        self.common=dict(self.contract['common']);self.base=dict(self.contract['cases']['Base'])
    def test_independent_fixed_case_totals(self):
        expected={'Low':('21.875','120','36','-134.125',None),'Base':('87.5','80','36','-28.5',None),'High':('196.875','60','48','88.875',6)}
        for name,r in run(self.contract).items():
            gross,setup,overhead,net,month=expected[name];t=r['total']
            self.assertEqual([t[k] for k in ['gross_hours','setup_hours','recurring_overhead_hours','net_hours']],[D(gross),D(setup),D(overhead),D(net)])
            self.assertEqual(t['first_nonnegative_cumulative_month'],month)
    def test_ramp_and_oneoff_timing(self):
        r=calculate(self.common,self.base)['monthly']
        self.assertEqual([x['adoption'] for x in r[:4]],[D('.25'),D('.25'),D('.25'),D('.5')])
        self.assertEqual([x['setup_hours'] for x in r],[D(80)]+[D(0)]*11)
    def test_no_ramp(self):
        self.common['ramp_months']=0;r=calculate(self.common,self.base)['total'];self.assertAlmostEqual(float(r['net_hours']),-16,places=10)
    def test_full_horizon_ramp(self):
        self.common['ramp_months']=12;r=calculate(self.common,self.base)['total'];self.assertEqual(r['gross_hours'],D(50));self.assertEqual(r['net_hours'],D(-66))
    def test_zero_minutes_is_real_zero(self):
        self.base['minutes_reduction']=0;t=calculate(self.common,self.base)['total'];self.assertEqual(t['gross_hours'],0);self.assertEqual(t['net_hours'],-116)
    def test_zero_adoption_keeps_costs(self):
        self.base['adoption']=0;t=calculate(self.common,self.base)['total'];self.assertEqual(t['net_hours'],-116);self.assertIsNone(t['break_even_minutes_reduction'])
    def test_zero_volume_keeps_costs(self):
        self.common['monthly_requests']=0;t=calculate(self.common,self.base)['total'];self.assertEqual(t['net_hours'],-116);self.assertIsNone(t['first_nonnegative_cumulative_month'])
    def test_missing_and_bool_rejected(self):
        for value in [None,'',True,float('nan'),float('inf')]:
            with self.subTest(value=value),self.assertRaises(ValueError):calculate(self.common,{**self.base,'minutes_reduction':value})
    def test_bounds_rejected(self):
        for patch in [{'adoption':1.1},{'minutes_reduction':9},{'training_hours':-1}]:
            with self.subTest(patch=patch),self.assertRaises(ValueError):calculate(self.common,{**self.base,**patch})
    def test_negative_effect_is_retained(self):
        self.base['minutes_reduction']=-1;t=calculate(self.common,self.base)['total'];self.assertEqual(t['gross_hours'],D('-43.75'));self.assertEqual(t['net_hours'],D('-159.75'))
    def test_workload_and_benefit_identity(self):
        for r in run(self.contract).values():
            for m in r['monthly']:
                self.assertEqual(m['reference_hours']-m['proposed_recurring_hours']-m['setup_hours'],m['net_hours'])
            self.assertEqual(r['monthly'][-1]['cumulative_net_hours'],r['total']['net_hours'])
    def test_break_even_minutes(self):
        t=calculate(self.common,self.base)['total'];self.base['minutes_reduction']=float(t['break_even_minutes_reduction']);z=calculate(self.common,self.base)['total'];self.assertAlmostEqual(float(z['net_hours']),0,places=10)
if __name__=='__main__':unittest.main()
