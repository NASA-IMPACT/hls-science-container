# hls-submit

Operator tooling for running HLS science experiments (LaSRC, Fmask, the
Sentinel-2 workflow) on the AWS Batch infrastructure deployed by
`hls-orchestration`, e.g. for performance testing or validating algorithm
changes. It is not installed in the container image.

Job queues and job definitions are looked up in the orchestration
CloudFormation stack (`--stack-name` or `HLS_STACK_NAME`) by CDK construct name,
i.e. the logical ID without its hash suffix, so no ARNs are hardcoded:

- Default names per `--sensor` are hls-orchestration's (S30:
  `BatchSentinelJobQueue` / `SentinelTaskBatchJob`, L30:
  `BatchLandsatAcJobQueue` / `LandsatTaskBatchJob`)
- `--job-queue-name` and `--job-definition-name` look up other constructs in
  the stack; a name that does not match lists the available logical IDs
- `--job-queue` and `--job-definition` take a name or ARN as is and skip the
  lookup

Job definitions are always submitted without a revision, so Batch runs the
latest ACTIVE one.

## Usage

```text
pixi run -e dev hls-submit --help
# or, outside of pixi
uv run --project src/hls-submit hls-submit --help
```

Every submit command is a dry run unless `--submit` is given:

```text
export HLS_STACK_NAME=hls-mcp-development-viirs

# A CSV with several columns: name the one holding L1 input granule IDs
hls-submit fmask Belmanip2_HLS_sample_Jan_L1.csv --granule-column L1_ID --sensor L30

# A plain list of L1 IDs, one per line, with or without a header
hls-submit lasrc Belmanip2_HLS_sample_S2.csv --sensor S30 --lasrc-impl rust \
    --input-bucket my-s2-bucket --submit

# Tag jobs for metrics (HLS_EXPERIMENT_FMASK_BUILD=baseline) and read
# Sentinel-2 inputs from a requester-pays bucket in another account
hls-submit fmask Belmanip2_HLS_sample_S2.csv --sensor S30 --rows 5 \
    --experiment fmask_build=baseline \
    --input-bucket hls-validation-datasets --input-prefix datasets/belmanip2/S30/ \
    --requester-pays --submit

# Full workflows in debug mode: intermediates go to the debug bucket
hls-submit sentinel granules.txt --rows 1 \
    --input-bucket hls-validation-datasets --input-prefix datasets/belmanip2/S30/ \
    --debug-bucket hls-validation-datasets --lasrc-impl rust --submit
hls-submit landsat-ac granules.txt --rows 1 \
    --debug-bucket hls-validation-datasets --submit

# Upload products again over a completed upload claim
hls-submit sentinel <(echo S2A_MSIL1C_...) --input-bucket my-s2-bucket --replace-existing --submit

# Compare LaSRC implementations: each writes under its own prefix
for impl in c rust; do
    hls-submit sentinel <(echo S2A_MSIL1C_...) --input-bucket my-s2-bucket --lasrc-impl $impl \
        --output-prefix lasrc/$impl --submit
done

# Another queue in the stack
hls-submit sentinel granules.txt --input-bucket my-s2-bucket \
    --job-queue-name BatchSentinelHistoricJobQueue

hls-submit terminate --sensor S30
hls-submit terminate --job-queue-name BatchSentinelHistoricJobQueue
hls-submit terminate --sensor S30 --terminate
```

`--sensor` filters rows by the L1 ID (`LC08`/`LC09` for L30, `S2A`-`S2D` for
S30), so a CSV mixing both sensors works. `sentinel` (S30) and `landsat-ac`
(L30) have a fixed sensor and no `--sensor` option. `.SAFE` suffixes are removed.

L30 jobs read from `usgs-landsat` by default. S30 jobs need `--input-bucket`.
Add `--input-prefix` when the Sentinel-2 ZIPs are not at the bucket root.

A twin row (`A+B`) gives one `sentinel` job that processes both granules
(`GRANULE_LIST=A,B`). Its job name ends in `-twin`. The other commands use only
the first granule of a twin row.

`--experiment KEY=VALUE` (repeatable) sets `HLS_EXPERIMENT_<KEY>=VALUE`, which
the workflows record as a CloudWatch metrics dimension; the values are also
added to job names. `lasrc` additionally tags each job with
`HLS_EXPERIMENT_LASRC_IMPL=<c|rust>`, and `sentinel` and `landsat-ac` with
`HLS_EXPERIMENT_LASRC_IMPL=<c|rust>`.

`sentinel` and `landsat-ac` upload their products to `--output-bucket`
(Sentinel GIBS and VI outputs included). With `--debug-bucket`, the workflow
runs in debug mode instead: no products are uploaded, and the intermediates go
to:

- `sentinel`: the whole working directory, to
  `s3://<debug bucket>/<HLS granule ID>/`
- `landsat-ac`: the whole granule directory, to
  `s3://<debug bucket>/<granule>_<timestamp>/`

`--output-prefix <prefix>` puts every key of a job under `<prefix>/`:
products, GIBS and VI outputs, upload claims and debug uploads. Jobs with
different prefixes never share outputs or claims. Job names include the LaSRC
implementation.

Metrics go to `/hls-orchestration/<stack>/log-metrics` unless
`--metric-log-group` is given; with neither a stack nor a log group, jobs do
not record metrics.

AWS credentials and profile come from the usual environment (`AWS_PROFILE`,
etc).
