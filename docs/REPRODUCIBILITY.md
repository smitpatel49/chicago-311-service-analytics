# Reproduction boundaries

The code preserves the tested analytical definitions. Exact historical counts depend on immutable retained observations, not on a future live download. Per-record City data, model caches, credentials and local owner-review evidence are not distributed.

`service_operations/public_csv.py`, `cohort_csv.py` and `cohort_collection.py` implement the anonymous public CSV acquisition route with versioned READY manifests, hashes, interval clocks and failure/recovery gates. `database.py`, `csv_database.py` and `cohort_database.py` enforce Chicago-only configured targets; `marts.py` and `cohort_marts.py` reconcile every case and grouped eligibility/outcome totals. Read their CLI help and source contracts before a new observation.

`powerbi_export.py`, `powerbi_build.py`, `cohort_powerbi.py` and `powerbi_check.py` contain the SQL export/model/check logic. Report generators reference local verified snapshots and need their theme reference assets when used; no data-containing PBIP/cache is included here. Use TMSL/model.bim and data-only refresh; the schema-and-data cyclic-reference path remains unaccepted.

`workflow_demo/` is a separate synthetic service. Its runtime credentials, environment identity, maintenance lock, test database provisioning and backup keys are private prerequisites. Do not run it against City endpoints or clone City requests into it. No shared City/source workflow event history is inferred.

The source-only public release is not the private one-click rebuild distribution or a production deployment. The offline demo and pure-model unit tests are the supported no-account reproduction path in this public package.
