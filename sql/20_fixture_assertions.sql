DO $$
BEGIN
 IF (SELECT COUNT(*) FROM mart.case_snapshot)<>8 THEN RAISE EXCEPTION 'Staged grain'; END IF;
 IF (SELECT SUM(source_rows) FROM audit.run_counts)<>9 THEN RAISE EXCEPTION 'Raw source count'; END IF;
 IF (SELECT COUNT(*) FROM mart.case_snapshot WHERE operational_flag=1)<>6 THEN
  RAISE EXCEPTION 'Operational exclusions'; END IF;
 IF (SELECT COUNT(*) FROM mart.case_snapshot WHERE analytic_state IN ('open','closed'))<>3 THEN
  RAISE EXCEPTION 'Timing eligibility'; END IF;
 IF NOT EXISTS(SELECT 1 FROM mart.case_snapshot WHERE sr_number='DEMO_A'
  AND analytic_state='closed' AND elapsed_days=7 AND demo_threshold_breached=FALSE) THEN
  RAISE EXCEPTION 'Threshold equality'; END IF;
 IF NOT EXISTS(SELECT 1 FROM mart.case_snapshot WHERE sr_number='DEMO_B'
  AND analytic_state='open' AND elapsed_days=31 AND demo_threshold_breached=TRUE) THEN
  RAISE EXCEPTION 'Open age'; END IF;
 IF (SELECT COUNT(*) FROM mart.case_snapshot WHERE sr_number IN ('DEMO_C','DEMO_E','DEMO_G','DEMO_H')
  AND analytic_state='invalid' AND elapsed_days IS NULL)<>4 THEN
  RAISE EXCEPTION 'Unknown status, contradictory dates, future creation or unknown flag'; END IF;
 IF NOT EXISTS(SELECT 1 FROM mart.case_snapshot WHERE sr_number='DEMO_D'
  AND analytic_state='excluded' AND operational_flag=0) THEN RAISE EXCEPTION 'Duplicate exclusion'; END IF;
 IF NOT EXISTS(SELECT 1 FROM mart.case_snapshot WHERE sr_number='DEMO_F'
  AND analytic_state='open' AND elapsed_days=31 AND demo_threshold_breached IS NULL) THEN
  RAISE EXCEPTION 'Missing target must preserve age'; END IF;
END $$;
