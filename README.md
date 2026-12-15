# Chicago 311: Service Analytics & Workflow Design

An independent data and business analysis case study: immutable public observations, explicit eligibility rules, SQL-reconciled Power BI reporting, and a separate fictional workflow prototype.

**183,769 selected requests. 135 SQL/DAX filter scenarios. Completed and Canceled kept separate.**

- Portfolio: https://smitpatel49.github.io/projects/chicago-311
- Interactive evidence replay: https://smitpatel49.github.io/dashboards/chicago-311.html
- Official data and required publisher notice: [NOTICE.md](NOTICE.md)

## What I built

Python validation and immutable acquisition manifests; PostgreSQL analytical marts; three separate Power BI models; current-state process documentation, gap analysis and proposed future-state workflow; an isolated synthetic queue with roles, retained history, optimistic versioning, retries, independent verification and recovery; technical acceptance evidence; and a low/base/high modeled business case.

This is a portfolio case study, not a City system. Public-source latest-state observations and original synthetic events never share a reporting grain or a join.

## Verified results

| Observation | Raw/staged | Operational | Timing eligible | Completed | Canceled | Open | Warnings |
|---|---:|---:|---:|---:|---:|---:|---:|
| Original smoke | 257 | 251 | 251 | 240 | 9 | 2 | 4 |
| Selected 2025 wider cohort | 183,769 | 175,604 | 175,604 | 173,046 | 837 | 1,721 | 3,457 |

Completed, Canceled and Open above use timing-eligible denominators. The original four warnings (3 Completed, 1 Canceled) and wider 3,457 warnings are different observations, never added. Source duplicates remain in raw/staged counts and are excluded under the reviewed operational/timing rules. Unconfigured breach rates stay blank.

The wider cohort is 2025 creations for Graffiti Removal Request, Street Light Out Complaint and Abandoned Vehicle Complaint, observed in 36 batches on 12 December 2026. It is not a historical lifecycle, atomic snapshot, total City demand or total City backlog. Source administrative completion/cancellation does not verify work performed. Floating timestamps support nominal calendar-day analysis, with unresolved DST meaning.

The fictional reporting fixture has 10 cases, 39 events and 39 operations. Current outcomes are 2 Completed / 2 Canceled / 6 Nonterminal; retained episodes are 2 Completed / 3 Canceled / 6 Nonterminal. These are original invented cases, not City requests.

## Verification and business decision

The private independent-environment rebuild passed 288 analytical tests, 20 workflow regression tests and 27 formal technical cases. Actual Desktop DAX matched PostgreSQL across 37 smoke, 67 wider and 31 synthetic scenarios: 5,652 measure comparisons. Three native data-only refresh/save/fresh-reopen checks passed. The public evidence files preserve those results; they are not newly executed live checks on every page visit.

The scenario model keeps assumptions explicit, includes setup/ramp/QA/maintenance, retains negative outcomes and guards sensitivity bounds. Low/Base/High first-year modeled net effort is -134.125 / -28.5 / +88.875 hours. These are hypothetical effort balances, not measured savings, cash ROI or causal effects. The supported decision is to measure touch time, adoption, quality and implementation effort before claiming benefits.

## Reproduce what is public

No account, database, network or private data is needed to view `demo/index.html`. It replays retained aggregate/filter evidence and original fictional command sequences. It is not an embedded live Power BI report or editable City queue.

The pure scenario arithmetic can be checked with Python 3.12 and the standard library:

```powershell
python -m unittest discover -s tests -p test_scenario_business_case.py -v
python -m scripts.scenario_business_case --contract "planning/S11 Scenario Contract - 2026-12-13.json" --out scenario-results.json
```

The output command refuses an existing file. Full database/Power BI reproduction needs PostgreSQL, dependencies in requirements-release-lock.txt and validated observations acquired from the official source. The retained private observation bundles, credentials, report caches, database backups, owner records and machine-specific release tooling are deliberately excluded. A new source download is a new observation; it cannot promise the same hashes or counts. Review the code guards and [reproduction boundaries](docs/REPRODUCIBILITY.md) before configuring a database. Do not point experimental runs at an existing operational server.

## Scope and limitations

This demonstrates analysis, requirements, traceability, reporting and a controlled synthetic prototype. Stakeholder discovery is hypothetical; no City endorsement, production deployment or new external business acceptance is claimed. Native Excel recalculation and optional workflow reset were not exercised. Public-source elapsed durations are not staff effort. See [NOTICE.md](NOTICE.md) for source conditions.

## Publisher notice

This site provides applications using data that has been modified for use from its original source, www.cityofchicago.org, the official website of the City of Chicago. The City of Chicago makes no claims as to the content, accuracy, timeliness, or completeness of any of the data provided at this site. The data provided at this site is subject to change at any time. It is understood that the data provided at this site is being used at one’s own risk.
