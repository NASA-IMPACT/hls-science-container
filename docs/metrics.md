# Batch Job Metrics

`scripts/batch_metrics.py` fetches task metrics from AWS Batch jobs and plots them. It reads the CloudWatch EMF
records that instrumented tasks write. See "Task Metrics" in [the hls-workflows README](../src/hls-workflows/README.md)
for how tasks emit them.

Use it to compare runs, for example the C and Rust LaSRC implementations on the same granules.

## Setup

Run the script in the pixi `debug` environment. It needs `matplotlib`, which only that environment has.

```bash
pixi run -e debug python scripts/batch_metrics.py --help
```

The `fetch` command calls CloudWatch Logs Insights. Set `AWS_PROFILE` to the account that runs the jobs.

## Workflow

1. Submit jobs with an experiment tag, so each run has a label to compare on.
2. Fetch the metrics to a Parquet file.
3. Plot from the Parquet file. Plotting needs no AWS access.

### 1. Tag the jobs

Each `HLS_EXPERIMENT_<NAME>` variable on a job becomes a `<name>` field on every metric record. `hls-submit` sets
these:

- `--experiment key=value` adds `HLS_EXPERIMENT_<KEY>=value` to every job.
- `sentinel` and `landsat-ac` add `HLS_EXPERIMENT_LASRC_VERSION=<c|rust>` from `--lasrc-version`.

Jobs submitted without a tag have no field to compare on.

### 2. Fetch

```bash
pixi run -e debug python scripts/batch_metrics.py fetch lasrc.parquet \
    --log-group /hls-orchestration/<stack>/log-metrics \
    --since 2026-12-01 \
    --dimension lasrc_version
```

Options:

- `OUTPUT` (argument): the Parquet file to write. Default: `metrics.parquet`.
- `--log-group`: the metrics log group. `hls-submit` uses `/hls-orchestration/<stack>/log-metrics`.
- `--since`: the start time in ISO format. Default: 48 hours ago. Times without a zone are UTC.
- `--chunk-hours`: the time window of each query. Default: 4. Each query returns at most 10000 records. Make the
  window smaller if a busy period hits that limit.
- `--tasks`: a comma-separated list of `task_name` values to keep, for example `LaSRC,Fmask`.
- `--dimension`: keep only records with this experiment field, for example `lasrc_version`.

The file has one row per task run. It has a column for each field of the metric record:

- `timestamp`
- `task_class`, `task_name` and `workflow`
- one column for each experiment field, for example `lasrc_version`
- `job_id`, `git_sha` and `input_granule_id`
- `runtime_seconds`, `peak_memory_mb`, `avg_cpu_percent` and `exit_code`

A column is empty for records that do not have that field.

### 3. Plot

Each plot command opens a window. Use `--output FILE` to save the figure to a file.

**Paired scatter.** One point for each granule, with one value of a dimension on each axis. There is one panel for
each metric and task. Points on the diagonal mean equal results.

```bash
pixi run -e debug python scripts/batch_metrics.py plot scatter lasrc.parquet \
    --dimension lasrc_version --x c --y rust \
    --tasks LaSRC --tasks Fmask \
    --output lasrc-scatter.png
```

- `INPUTS` (arguments): one or more Parquet files. The command joins them.
- `--dimension`, `--x`, `--y`: the column and the two values to compare.
- `--tasks`: the tasks to plot. Give it once for each task. Default: all tasks.

A granule needs a record for both values. If a granule ran more than once for a value, the plot uses the latest run.

**Time series.** The total of one metric over time, stacked by task. The lower panel shows each task's share in
percent.

```bash
pixi run -e debug python scripts/batch_metrics.py plot timeseries lasrc.parquet \
    --metric runtime_seconds --freq 1h
```

- `--metric`: `runtime_seconds`, `peak_memory_mb` or `avg_cpu_percent`. Default: `runtime_seconds`.
- `--freq`: the time bin, as a pandas offset alias such as `30min`, `1h` or `1D`. Default: `1h`.
