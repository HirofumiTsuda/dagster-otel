# dagster-otel

[![PyPI](https://img.shields.io/pypi/v/dagster-otel)](https://pypi.org/project/dagster-otel/)
[![Python versions](https://img.shields.io/pypi/pyversions/dagster-otel)](https://pypi.org/project/dagster-otel/)
[![Release](https://img.shields.io/github/v/release/HirofumiTsuda/dagster-otel)](https://github.com/HirofumiTsuda/dagster-otel/releases/latest)
[![CI](https://github.com/HirofumiTsuda/dagster-otel/actions/workflows/ci.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-otel/actions/workflows/ci.yml)
[![CodeQL](https://github.com/HirofumiTsuda/dagster-otel/actions/workflows/codeql.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-otel/actions/workflows/codeql.yml)
[![k8s e2e](https://github.com/HirofumiTsuda/dagster-otel/actions/workflows/k8s-e2e.yml/badge.svg)](https://github.com/HirofumiTsuda/dagster-otel/actions/workflows/k8s-e2e.yml)
[![License: MIT](https://img.shields.io/github/license/HirofumiTsuda/dagster-otel)](LICENSE)

OpenTelemetry tracing and observability for Dagster ops and assets -- with trace/span IDs
correlated into your own log lines -- without giving up ownership of your op/asset definitions to a
third-party decorator, and without monkeypatching Dagster internals.

> Need tracing without adding `@traced()` calls -- pipelines you don't own the
> source of? See
> [opentelemetry-instrumentation-dagster](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster),
> a separate, explicitly-riskier monkeypatch-based companion package built for
> that one use case. This project's own core stays decorator-based; see
> [Why this exists](#why-this-exists) for why.

![Grafana: run metrics from dagster-prometheus-exporter next to traces from dagster-otel, then a cursor opens one trace and scrolls to its spans](https://raw.githubusercontent.com/HirofumiTsuda/dagster-otel/main/docs/images/combined-demo.gif)
*One dashboard, two projects: run metrics from
[dagster-prometheus-exporter](https://github.com/HirofumiTsuda/dagster-prometheus-exporter)
and traces from this project. Opening a trace shows the run's own span, and under it a dbt
step as a `step → asset → check` tree. Run it yourself with the
[combined demo](#combined-demo-this-project--dagster-prometheus-exporter).*

What you get in your tracing backend:

- One span per op or asset step, named after the node Dagster runs, with the run, job, step and asset keys as attributes.
- All the steps of a run share one trace, including the ones with no upstream, even when the steps run in different processes or on different nodes.
- By default a step's span is the child of its upstream step's span, and a step that depends on several others gets a link to each one beyond its parent. With [`traced_executor()`](#one-span-for-the-whole-run-optional) the run gets a span of its own and every step is its child, with a link to each upstream step.
- A retry is linked to the attempt before it.
- For `@dbt_assets`, a `step -> asset -> check` tree: one span per dbt model and per dbt test.
- Sensor and schedule ticks get a span, and the run a tick launches nests under it.
- Log lines written through `context.log` carry the span's `trace_id` and `span_id`, for a logger that reads them.

## The family

| Project | Does |
| --- | --- |
| **dagster-otel** (this one) | Traces: a span per op/asset step, and log lines that carry the trace id, with an explicit `@traced()` decorator. |
| [`opentelemetry-instrumentation-dagster`](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster) | The same traces with no `@traced()` in your code: it applies `dagster-otel` to your decorators for you. |
| [`dagster-prometheus-exporter`](https://github.com/HirofumiTsuda/dagster-prometheus-exporter) | Metrics: run counts and durations, schedules and sensors, asset status. It polls Dagster's GraphQL API, so it needs no change to your pipeline. |
| [`dagster-access-gate`](https://github.com/HirofumiTsuda/dagster-access-gate) | Who did what: an audit log and role-based access control for Dagster OSS, as a reverse proxy in front of `dagster-webserver`. The user comes from your SSO login (JWT/OIDC), and Dagster is not changed. |

## Table of Contents

- [Quick start](#quick-start)
- [Usage](#usage)
- [When it does not apply](#when-it-does-not-apply)
- [Configuration](#configuration)
- [Compatibility](#compatibility)
- [Why this exists](#why-this-exists)
- [Contributing](#contributing)
- [Roadmap](#roadmap)
- [License](#license)

## Quick start

```sh
pip install dagster-otel
```

```python
from dagster import asset
from dagster_otel import traced

@asset
@traced()
def my_asset(context) -> None:
    ...
```

```sh
OTEL_SERVICE_NAME=my_pipeline \
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
dagster dev -f definitions.py
```

That is all the set-up there is. There is no `@resource` to add and no root step to mark. Spans are sent only when an endpoint is set. See [Usage](#usage) for ops, dbt, sensors and schedules.

Want one span for the whole run, with every step under it? Wrap your executor
([details](#one-span-for-the-whole-run-optional)):

```python
from dagster import Definitions, multiprocess_executor
from dagster_otel import traced_executor

defs = Definitions(assets=[my_asset], executor=traced_executor(multiprocess_executor))
```

## Usage

### Ops and assets


```python
from dagster import asset, job, op

from dagster_otel import traced

@op(...)                # Dagster's own @op still owns op-ness; @traced() is a thin
@traced()                # layer underneath. No @resource/required_resource_keys, no
def upstream_op(context) -> int:  # manual "root" step -- the first @traced() step to
    ...                            # run in a given run just becomes the root.

@op(...)
@traced()
def downstream_op(context, x: int) -> int:
    ...

@asset(...)
@traced()  # same decorator, works for assets too
def downstream_asset(context) -> None:
    ...

@op(...)
@traced  # bare works too, like @op/@asset themselves -- same as @traced()
def another_op(context) -> None:
    ...

@job(...)
def my_job():
    downstream_op(upstream_op())
```

Works across Dagster's `multiprocess` and `k8s_job_executor` executors: each step
usually runs in its own process, sometimes on its own node, so trace context reaches
a step through Dagster's own run storage (run tags) rather than in-process memory. With
[`traced_executor()`](#one-span-for-the-whole-run-optional) it is derived from the run id
instead, and nothing is written. See [docs/design.md](docs/design.md) for how, and what's
verified vs. still assumed.

### What is on a span

Every step span carries which run, job, step and attempt it belongs to, and, when they apply, which assets and which partition:

| Attribute | Value |
| --- | --- |
| `dagster.run_id`, `dagster.job_name`, `dagster.step_key`, `dagster.retry_number` | the run, job, step and attempt |
| `dagster.asset_keys`, `dagster.asset_check_keys` | comma-separated, sorted; absent for an op that is neither |
| `dagster.partition_key` | the partition a step runs, for a partitioned asset or op. A multi-dimensional key renders as Dagster does (`2024-01-02\|us`) |
| `dagster.partition_key.<dimension>` | the same, one attribute per dimension of a multi-dimensional key, to filter on one of them |
| `dagster.partition_key_range` | `start...end`, for a step that runs several partitions at once (a single-run backfill) |

A step with no partition has no `dagster.partition_*` attribute, not an empty one.

#### Your own attributes

Pass `attributes=` to add some of your own, with a function that takes the step's context and returns a dict:

```python
@asset
@traced(attributes=lambda context: {"my.source": "crm", "my.run": context.run_id})
def customers(context): ...

@dbt_assets(manifest=...)
@traced_dbt(attributes=lambda context: {"my.team": "analytics"})
def my_dbt_assets(context, dbt: DbtCliResource): ...
```

It is called once, as the span opens, so it sees what the context knows (config, tags, partition, resources) and not what the function returns. A value you only have afterwards goes on the span from inside the function:

```python
from opentelemetry import trace

@asset
@traced()
def customers():
    rows = load()
    trace.get_current_span().set_attribute("my.row_count", len(rows))
    return rows
```

The built-in `dagster.*` attributes are set after yours and win on a clash. A callback that raises, or returns something that is not a dict, loses the span its custom attributes and logs a warning (logger `dagster_otel._tracing`); it never fails the step. A value OpenTelemetry cannot hold is dropped by it with a warning. With `traced_dbt()`, only the step's span gets them, not the per-model spans.

### What the trace looks like

The actual trace shape for a multi-root, fan-in graph (`root_a`/`root_b` independent,
`merge_op` depending on both) -- verified against real Dagster + Jaeger, not just
drawn for illustration:

```mermaid
graph TD
    root_a[root_a] --> child_a[child_a]
    root_b[root_b] --> child_b[child_b]
    root_a --> merge_op[merge_op]
    root_b -.->|Link| merge_op
```

`merge_op` gets a real parent (`root_a`, deterministic) plus a `Link` to the other
dependency it can't have as a second parent -- both relationships stay visible on
the span, not just whichever upstream happened to be found first.

With [`traced_executor()`](#one-span-for-the-whole-run-optional) the same graph has a span
for the run, and every step is its child; what a step depends on is a `Link`, however many
roots or upstreams it has:

```mermaid
graph TD
    run[run] --> root_a[root_a]
    run --> root_b[root_b]
    run --> child_a[child_a]
    run --> child_b[child_b]
    run --> merge_op[merge_op]
    root_a -.->|Link| child_a
    root_b -.->|Link| child_b
    root_a -.->|Link| merge_op
    root_b -.->|Link| merge_op
```

With a `@graph_asset` (or a `@graph`), `traced_executor()` also gives it a span between the
run and its steps, nested like the graphs are: `run -> graph asset -> inner graph -> op`.

```mermaid
graph TD
    run[run] --> ga[graph my_graph_asset]
    run --> downstream[downstream]
    ga --> extract[extract]
    ga --> transform[transform]
    ga --> inner[graph inner_graph]
    inner --> load[load]
```

### One span for the whole run (optional)

By default a step nests under its upstream step, and a run has no span of its own. Wrap
your executor in `traced_executor()` to get one span per run, with every step under it:

```python
from dagster import Definitions, multiprocess_executor
from dagster_otel import traced_executor

defs = Definitions(
    jobs=[...],
    executor=traced_executor(multiprocess_executor),  # or k8s_job_executor, etc.
)
```

The run span covers the run from its start to its end, and it is the parent of every
`@traced()` step -- however many roots the run has. It is named `run <job name>`; an
implicit asset job (`__ASSET_JOB`) is named after its assets instead, `run <asset keys>`. A step's real dependencies are
`Link`s to its upstream steps instead of parents. On `k8s_job_executor` that makes the
time before a step's pod starts visible as the gap between the run span's start and the
step's. The run span is a child of the external trace context if the run has one (see
[Nest a run under an external trace](#nest-a-run-under-an-external-trace)), and a retry
run links back to the run it retried.

- **No run tags are written.** In this mode a step publishes nothing: its own span id,
  its parent and its Links are all derived from the run id, the step key and the attempt.
  A step links only to the upstream steps that are `@traced()` (or `traced_dbt()`): an untraced one has no span to link to. The one case it cannot see is an upstream that is `@traced()` but runs with `OTEL_SDK_DISABLED=true` in its own process: it emits no span, so a Link to it points at nothing.
- **It runs in the run worker**, so that process needs the same `OTEL_*` settings the
  steps have. With `K8sRunLauncher`, that means the run pod's environment, not only the
  step pods'.
- **A job with its own `executor_def`** ignores the one on `Definitions`; wrap that one.
- **If the run worker itself dies** (OOM, node loss) the run span is never ended, so it
  is never exported, and the steps that did run show a parent that is missing.
- **`execute_in_process()`** ignores the job's executor, so it emits no run span.

To add attributes that vary per run, pass `attributes=`; it gets the `DagsterRun` and
returns a dict for the run span only:

```python
executor=traced_executor(
    multiprocess_executor,
    attributes=lambda run: {"team": run.tags.get("team", "")},
)
```

Built-in `dagster.*` attributes win on clashes, and a broken callback logs a warning
without failing the run. Use [`configure(resource_attributes=...)`](#resource-attributes-in-code)
for deployment-wide values on every span, and `@traced(attributes=...)` for a step span.

### dbt

For `@dbt_assets`, `dagster_otel.dbt.traced_dbt()` is a drop-in replacement for
`@traced()` that additionally opens a child span per dbt node (model/seed/test),
keyed by the real Dagster asset_key/check_name -- no changes needed to the function
body:

```python
from dagster_otel.dbt import traced_dbt

@dbt_assets(manifest=...)
@traced_dbt()
def my_dbt_assets(context, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()
```

In Jaeger, that's a real `step → asset → check` tree, not one opaque span for the
whole `dbt build` -- the real jaffle_shop example below has 18 spans: the run, 1 step,
3 assets with 12 checks (dbt tests) under it, and one separate Dagster `@asset_check`.
Each has the accurate duration dbt itself measured.

![A Jaeger trace: a run span on top, the jaffle_shop_dbt_assets step under it, and a span per dbt model and per dbt test below that](https://raw.githubusercontent.com/HirofumiTsuda/dagster-otel/main/docs/images/jaeger-trace-dbt.png)
*The example uses `traced_executor()`, so the run span is on top. The empty stretch before
the dbt step is the time its process took to start.*

### Sensors and schedules

For `@sensor`/`@schedule` tick evaluation -- what decides whether a run happens,
before any run_id exists, so `@traced()` itself doesn't apply -- use
`traced_sensor()`/`traced_schedule()`:

```python
from dagster_otel import traced_sensor, traced_schedule

@sensor(job=my_job)
@traced_sensor()
def my_sensor(context: SensorEvaluationContext):
    ...
    return RunRequest(...)

@schedule(cron_schedule="0 * * * *", job=my_job)
@traced_schedule()
def my_schedule(context: ScheduleEvaluationContext):
    ...
    return RunRequest(...)
```

Each tick gets its own span (a fresh root -- a tick has no run_id or upstream step
to attach to, unlike `@traced()`). Any `RunRequest` the tick returns/yields gets
tagged so the run it launches (if any) nests under that tick's span in the trace
backend -- so "why did/didn't this run fire" is answerable from the trace directly.
See [docs/design.md](docs/design.md) for the full design and real-Jaeger
verification.

### Not for `@graph_asset`

Under [`traced_executor()`](#one-span-for-the-whole-run-optional) a `@graph_asset` (and every
`@graph` inside it) gets a span of its own, `graph <name>`, from its first step's start to
its last step's end, with `dagster.asset_keys` on a graph asset's. It is marked as an error
if a step in it failed, and an inner `@op` without `@traced()` still counts towards its
duration. Each instance of a dynamically mapped graph (`.map(my_graph)`) gets its own span, `graph my_graph[a]`, with `dagster.mapping_key`. Without `traced_executor()` there is no graph span. Either way,
`@traced()` doesn't belong on a `@graph_asset`'s own decorated function --
that function is a definition-time *composition* of other ops (it wires up
which `@op` depends on which, called once at definition time), not a
per-run `compute_fn`, so it never receives a runtime `context` for `traced()`
to use in the first place. Put `@traced()` on the individual `@op`s the
`graph_asset` composes instead -- those run at execution time with a real
`context`, same as any other op, and tracing them already covers everything
that actually executes under the graph asset.

## When it does not apply

- **No endpoint set.** Without `OTEL_EXPORTER_OTLP_ENDPOINT` (or `..._TRACES_ENDPOINT`), spans are created but not sent, so nothing shows up in your backend.
- **`OTEL_SDK_DISABLED=true`.** The decorators call your function as it is: no spans, no run tags.
- **You already have a `TracerProvider`.** A run with several independent root steps is split across traces unless that provider uses `DeterministicRunIdGenerator`, see [Already have a `TracerProvider`](#already-have-a-tracerprovider).
- **`@graph_asset`.** Its own function is not a step, so `@traced()` does not go on it, and the graph's own span needs `traced_executor()`, see [Not for `@graph_asset`](#not-for-graph_asset).
- **Dagster 1.9 and older.** Not supported, see [Compatibility](#compatibility).

## Configuration

### Environment variables

Standard OTel environment variables -- nothing bespoke:

| Variable | Purpose |
| --- | --- |
| `OTEL_SERVICE_NAME` | Names your service in the trace backend. |
| `OTEL_RESOURCE_ATTRIBUTES` | Extra resource attributes as comma-separated `key=value` pairs (e.g. `deployment.environment.name=staging`). Can also be set in code with [`configure(resource_attributes=...)`](#resource-attributes-in-code). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` (or `..._TRACES_ENDPOINT`) | Where to send spans (e.g. `http://localhost:4317`). Required -- without one of these set, no real exporter is attached at all (see below). |
| `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` / `..._TIMEOUT` | Per-export timeout. Set this yourself if the default (2s) doesn't fit -- see [docs/design.md](docs/design.md) for why a default exists at all (an unreachable collector otherwise blocked every step for ~7s). |
| `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` / `..._PROTOCOL` | Transport to export over: `grpc` (default) or `http/protobuf` -- e.g. for a collector that only exposes HTTP ingest, or an environment that blocks gRPC egress. Any other value raises rather than silently keeping gRPC. |
| `OTEL_SDK_DISABLED` | Set to `true` to turn dagster-otel off. `traced()`, `traced_dbt()`, `traced_sensor()` and `traced_schedule()` then just call your function: no spans, no run-tag reads or writes, no ancestor-run lookups. Read on every call, so it takes effect on the next step. |

`@traced()` reads these itself (idempotently) the first time it runs in a process --
there's nothing else to wire up, no `@resource`/`required_resource_keys` needed. Call
`configure()` yourself only to initialize eagerly (e.g. at `Definitions` load time)
or to pass [`resource_attributes=`](#resource-attributes-in-code).

Without `OTEL_EXPORTER_OTLP_ENDPOINT`/`..._TRACES_ENDPOINT` set, no real OTLP exporter
is created at all -- spans are still created (propagation and log correlation keep
working), just never sent anywhere, so trying `@traced()` with zero setup never makes
a surprise network call. See [docs/design.md](docs/design.md) for the one deliberate
tradeoff this makes.

### Resource attributes in code

Pass `resource_attributes=` to `configure()` instead of setting
`OTEL_RESOURCE_ATTRIBUTES`:

```python
import dagster_otel

dagster_otel.configure(
    resource_attributes={
        "deployment.environment.name": "staging",
        "service.name": "my_pipeline",
    },
)
```

Values merge onto `Resource.create()`: env-derived attributes and SDK defaults remain,
and code values win on clashes. Every span from the provider -- including the root run
span -- carries them.

Resource attributes are static and process-wide. Call `configure(...)` before the first
traced step in each process. For values that vary per run, use
[`traced_executor(attributes=...)`](#one-span-for-the-whole-run-optional) for the run span
or [`@traced(attributes=...)`](#your-own-attributes) for a step span. If a provider
already exists, a warning is logged and the attributes are ignored.
`resource_attributes` cannot be combined with `tracer_provider`; give that provider your
own `Resource` instead.

### Already have a `TracerProvider`?

If your process already has a `TracerProvider` (your own app set-up, `opentelemetry-instrument`,
another instrumented library), dagster-otel cannot replace it, and a run with several independent
root steps would be split into several traces. dagster-otel logs one warning when it sees this.
Give that provider `DeterministicRunIdGenerator` and the run stays in one trace:

```python
from dagster_otel import DeterministicRunIdGenerator

provider = TracerProvider(id_generator=DeterministicRunIdGenerator(), ...)
```

Under `opentelemetry-instrument`, which builds the provider from env vars, select it by name instead:

```sh
OTEL_PYTHON_ID_GENERATOR=dagster_otel opentelemetry-instrument dagster ...
```

### Send spans to a provider that is not the global one

To send dagster-otel's spans to a provider that is not the global one (a test harness with
its own exporter, an app that keeps one provider per subsystem), pass it in. Nothing is installed
globally, and the `OTEL_*` variables above are not read, because the provider is yours:

```python
import dagster_otel

dagster_otel.configure(tracer_provider=my_provider)  # my_provider uses DeterministicRunIdGenerator
```

### Nest a run under an external trace

Nesting a whole run's trace under an external caller's (a CI/CD pipeline, a
scheduler, another OTel-instrumented system) is a run tag, not an env var -- set
`EXTERNAL_TRACE_CONTEXT_TAG_KEY` (exported from `dagster_otel`) at launch time:

```python
from dagster_otel import EXTERNAL_TRACE_CONTEXT_TAG_KEY

carrier: dict[str, str] = {}
TraceContextTextMapPropagator().inject(carrier)  # from your own active span
my_job.execute_in_process(tags={EXTERNAL_TRACE_CONTEXT_TAG_KEY: json.dumps(carrier)})
```

Every root step in the run (the ones that would otherwise seed a fresh trace) checks
for this tag first. See [docs/design.md](docs/design.md) for the full verification.

### Trace backends checked

No backend-specific code exists here -- `configure()` constructs `OTLPSpanExporter()`
with no `endpoint=`/`headers=`/`credentials=`, so anything speaking OTLP should work
purely via the env vars above. What's actually been checked end-to-end, not just
assumed to work by construction:

| Backend | License | Status |
| --- | --- | --- |
| Jaeger | Apache-2.0 | ✅ Verified -- `multiprocess`/`k8s_job_executor`/retry-from-failure/`traced_dbt()`/external trace context, see [docs/design.md](docs/design.md) |
| Grafana Tempo | AGPL-3.0 | ✅ Verified -- real `@dbt_assets` jaffle_shop pipeline, through a real OTel Collector (not sent directly), see [docs/design.md](docs/design.md) |
| SigNoz | MIT | ⬜ Not yet -- [#43](https://github.com/HirofumiTsuda/dagster-otel/issues/43) |

Should work the same way against any other OTLP-compatible backend (Honeycomb,
Datadog, New Relic, ...) -- just not individually checked off here yet. [Open an
issue](https://github.com/HirofumiTsuda/dagster-otel/issues/new/choose) if you hit
something backend-specific.

### Combined demo: this project + dagster-prometheus-exporter

`docker compose up -d` also starts a full traces-and-metrics demo: this project's
traces and [dagster-prometheus-exporter](https://github.com/HirofumiTsuda/dagster-prometheus-exporter)'s
metrics, both flowing through the same real OTel Collector into Grafana
(`http://localhost:3002`, both Prometheus and Tempo datasources provisioned, plus a
pre-built "dagster-otel combined demo" dashboard) -- see
[examples/README.md](examples/README.md#combined-demo-traces--dagster-prometheus-exporters-metrics-in-grafana)
for how to run the example pipeline against it. The exporter needs zero changes; it's
referenced as an external published image, not vendored here. See
[docs/design.md](docs/design.md) for the full verification writeup.

## Compatibility

Built and verified against **Dagster 1.13.22** and **`opentelemetry-sdk` 1.44.0**
(`pyproject.toml`/`uv.lock`) -- this is the combination every behavior described here
has actually been checked against, including the `multiprocess`/`k8s_job_executor`/
retry-from-failure verification in [docs/design.md](docs/design.md).

The declared floor is **`dagster >= 1.10`**. CI runs the full test suite against both
the locked version and the newest 1.10 patch. 1.10.21 was also checked with a
multiprocess run against a real Jaeger. Dagster 1.9 and older aren't supported:
`dagster_otel.dbt` can't be imported there (see [#86](https://github.com/HirofumiTsuda/dagster-otel/issues/86)).
If you hit an incompatibility on another version, please
[open an issue](https://github.com/HirofumiTsuda/dagster-otel/issues/new/choose).

Requires Python 3.10+ (matches Dagster's own floor).

## Why this exists

Dagster does not produce OpenTelemetry traces, and the request for it ([dagster-io/dagster#12353](https://github.com/dagster-io/dagster/issues/12353)) has been open since 2023. `dagster-otel` adds them in a way that leaves your definitions alone:

- A decorator that stacks under your own `@op` or `@asset`. Dagster still owns your definitions.
- No monkeypatching of Dagster.
- Trace context travels in Dagster's own run tags, so it crosses processes and nodes without a side channel.
- Log correlation goes through a public `logging.Filter` on `context.log`.

See [docs/design.md](docs/design.md) for the full rationale, including a comparison against prior art ([formenergy-observability](https://github.com/Form-Energy/formenergy-observability), a monkeypatch-based prototype).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for how to set up your toolchain, run checks
locally, and submit a pull request. Bug reports and feature requests go through
[GitHub issues](https://github.com/HirofumiTsuda/dagster-otel/issues/new/choose); a
security vulnerability goes to [SECURITY.md](SECURITY.md) instead. See
[CHANGELOG.md](CHANGELOG.md) for what changed in each release.

## Roadmap

- [x] `@traced()` for `@op`/`@asset`, bare or parameterized, with automatic root
      detection (no manual `publish_trace_context()` call needed)
- [x] Cross-process propagation via Dagster run tags -- verified across
      `multiprocess` and `k8s_job_executor`, and across retry-from-failure
- [x] Log/trace correlation via a public `logging.Filter` on `context.log`
- [x] `traced_dbt()` for per-dbt-node (model/seed/test) spans
- [x] `traced_sensor()` / `traced_schedule()` for tick evaluation
- [x] Optional run-level root span with `traced_executor()` ([#136](https://github.com/HirofumiTsuda/dagster-otel/issues/136)),
      whose steps write no run tags ([#138](https://github.com/HirofumiTsuda/dagster-otel/issues/138))
- [x] External trace context nesting (`EXTERNAL_TRACE_CONTEXT_TAG_KEY`)
- [x] Deterministic multi-root trace_id, so independent roots in the same run
      never land in separate traces
- [x] Configurable OTLP transport (`grpc` / `http/protobuf`)
- [x] Jaeger and Grafana Tempo verified end-to-end
- [ ] SigNoz verification ([#43](https://github.com/HirofumiTsuda/dagster-otel/issues/43))
- [x] User-supplied callback for custom span attributes ([#39](https://github.com/HirofumiTsuda/dagster-otel/issues/39))
- [x] `dagster.partition_key` span attribute for partitioned assets ([#36](https://github.com/HirofumiTsuda/dagster-otel/issues/36))
- [x] A span per `@graph_asset` / `@graph`, between the run span and its steps ([#139](https://github.com/HirofumiTsuda/dagster-otel/issues/139))
- [x] Link only to upstream steps that are traced, under `traced_executor()` ([#141](https://github.com/HirofumiTsuda/dagster-otel/issues/141))
- [ ] Correlate a `k8s_job_executor` step's trace with its Pod's Kubernetes events ([#135](https://github.com/HirofumiTsuda/dagster-otel/issues/135))
- [x] Automated `k8s_job_executor` e2e CI job ([#34](https://github.com/HirofumiTsuda/dagster-otel/issues/34)) -- scheduled + on-demand, not per-PR (see the workflow's own comment for why)

## License

MIT -- see [LICENSE](LICENSE).
