# DiCRA ETL, AWS infrastructure

Five scheduled geospatial pipelines running as long-lived Fargate tasks on the
existing `dicra-cluster`, with config pulled from S3 at container start and a
realtime ops dashboard.

## Why Fargate scheduled tasks

The pipelines download from CDS / Earth Engine / MOSDAC, process with GDAL, and
loop over 36 states. Runs are measured in hours and need tens of GB of scratch,
that rules out Lambda (15 min) and Glue (no GDAL/tippecanoe). AWS Batch would add
a job queue and compute environment for retry semantics these jobs don't want
(a retried 8-hour job double-writes). EventBridge Scheduler to ECS RunTask is the
smallest thing that holds.

| pipeline   | shards | vCPU | RAM   | scratch | timeout | schedule (IST) |
|------------|--------|------|-------|---------|---------|----------------|
| era5       | 1      | 4    | 16 GB | 80 GiB  | 8 h     | 3rd, 01:00     |
| smap       | 1      | 4    | 16 GB | 60 GiB  | 6 h     | 4th, 02:00     |
| lst        | 4      | 2    | 8 GB  | 40 GiB  | 3 h     | 5th, 02:00     |
| sentinel5p | 4      | 2    | 8 GB  | 40 GiB  | 3 h     | 5th, 06:00     |
| sentinel2  | 4      | 4    | 16 GB | 60 GiB  | 6 h     | 6th, 01:00     |

## Sharding

`lst`, `sentinel5p` and `sentinel2` take `--shard-index/--shard-count` and split
the 36 states round-robin, with one schedule per shard on the same cron. Four
divides evenly and spreads the large states 1/1/2/2; six clumps three into a
single straggler shard.

Measured on lst: **1814 s sequential on one 4-vCPU task -> 661 s worst shard on
four 2-vCPU tasks**, so 2.7x faster wall clock for 46% less compute. Each shard
is single-threaded, which is why the per-task size drops rather than rising.

era5 is unsharded because its cost is CDS queue wait, and smap because it
finishes in 479 s and every shard would re-download the same India-wide inputs.

## Sentinel-2: direct download, not the Drive round trip

The repo carries two Sentinel-2 paths. The scheduled one is
`sentinel2_pipeline.py`, which downloads straight from Earth Engine using
`geemap.download_ee_image` (geedim) to tile around the 48 MB `getDownloadURL`
cap - measured at 45 tiles and 203 s for Karnataka, and roughly 2.8 h per shard
for all 36 states x 8 indices.

`sentinel2_submit_tasks.py` / `sentinel2_process_drive.py` export via Google
Drive instead. Their task definitions stay deployed but unscheduled.

**This fallback is not currently usable, and no Drive has been chosen for it.**
`Export.image.toDrive(folder="DICRA_S2_EXPORTS")` writes to the My Drive of
whichever identity runs the export - here the service account
`your_service_account@your_project.iam.gserviceaccount.com`, which has no Drive storage
quota of its own. `folder=` is only a folder name inside that identity's own
Drive, so sharing a human's folder with the service account does not redirect
the export into it. Meanwhile `sentinel2_process_drive.py` searches with
`supportsAllDrives=True`, so it would look in the shared folder the export never
wrote to.

Making it work needs one of:
- **domain-wide delegation**, so the service account impersonates a real Workspace
  user and exports into that user's Drive; or
- a real user's own OAuth credentials for the export instead of the service
  account; or
- `Export.image.toCloudStorage` into a GCS bucket in `dicra-477505` and pulling
  from there, which sidesteps Drive quotas entirely and is the cleanest option.

Until one of those is set up, the scheduled direct path above is the only
working Sentinel-2 route.

Each run processes the **previous** month (`PERIOD=previous`) by default, so a month-start
schedule never processes a half-finished month (`era5` is configured for `PERIOD=current`).
Staggered across four days so two 8-vCPU tasks never overlap. Tasks get a public IP, this VPC has no NAT.

## Deploy

```bash
./infra/deploy.sh              # stack + dashboard code + image build
./infra/deploy.sh --no-build   # stack + dashboard only
```

Idempotent. Prints the dashboard URL (with its token) when done.

## Config

`.env` and the Earth Engine key live in `s3://dicra-etl-config-<account>/etl/`
and are pulled by `docker/entrypoint.sh` at container start.

1. `cp infra/env.example infra/env.local` and fill in CDS, MOSDAC and GEE values.
2. Drop the GEE service-account key at `infra/gee-service-account.json`.
3. `./infra/deploy.sh` uploads both (they are gitignored).

The entrypoint strips `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `PROJ_LIB`
and `BASE_DIR` from whatever `.env` it downloads: S3 access comes from the ECS
task role, and the other two are Windows paths from the original dev setup.

For non-secret tweaks, add plain env vars to the task definition in
`template.yaml`, `python-dotenv` does not override the environment, so
container env vars win over the `.env`.

## Dashboard

API Gateway HTTP API in front of a Lambda, gated by `?t=<token>` (token in `infra/.dashboard-token`).
Shows per-pipeline status, run history, live log tail, CloudFormation stack
events and CodeBuild image builds. Polls every 5 s (state) / 2 s (logs).

Run history comes from CloudWatch log streams rather than ECS, which only keeps
stopped tasks for about an hour. Each run ends with a
`DICRA_RESULT status=… exit=… duration_s=…` marker line that the dashboard reads
back, so outcomes survive as long as log retention (90 days).

## Running one by hand

```bash
aws ecs run-task --profile dicra --cluster dicra-cluster --launch-type FARGATE \
  --task-definition dicra-etl-lst \
  --network-configuration 'awsvpcConfiguration={subnets=[subnet-08e36c9349cd2b737],securityGroups=[<sg>],assignPublicIp=ENABLED}' \
  --overrides '{"containerOverrides":[{"name":"etl","environment":[{"name":"PERIOD","value":"current"}]}]}'
```

```bash
aws logs tail /dicra/etl --follow --profile dicra
```

Lambda Function URLs are not usable in this account, with `AuthType: NONE` and
a correct resource policy they still return 403 to every caller, signed or
anonymous, and the request never reaches the function. Hence the HTTP API.

## Known upstream issue

`run_scripts/run_all.py` passes `--year/--start-month/--end-month` to
`run_smap.py`, which does not define them, `--scripts smap` via `run_all` exits
on an argparse error. The scheduled jobs call each `run_<pipeline>.py` directly
and are unaffected.
