# Screenshots

Proof that the pipeline is deployed and runs repeatedly.

| File | Shows |
|---|---|
| 01_s3_bucket.png | S3 bucket with raw/, curated/, config/ zones |
| 02_s3_raw_obf_dates.png | raw/obf/ with one ingest_date folder per run |
| 03_lambda_eventbridge.png | Lambda function with the EventBridge trigger (rate 1 day) |
| 04_glue_job_runs.png | Glue job run history (Succeeded) and schedule |
| 05_athena_run_history.png | ingest_runs: manual + schedule runs |
| 06_athena_run_summary.png | run_summary: one row per Glue run |
| 07_athena_business_result.png | Dry-skin ingredients: lift + OBF market share |
| 08_athena_kpi5.png | KPI 5 vocabulary coverage |
