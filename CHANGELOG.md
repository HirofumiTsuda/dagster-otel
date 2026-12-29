# Changelog

All notable changes to this project are documented here. Format loosely
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions
follow [Semantic Versioning](https://semver.org/).

## [0.9.1](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.9.1) - 2026-12-30

### Fixed

- **Under `traced_executor()`, a run is now sampled or not as a whole** ([#172](https://github.com/HirofumiTsuda/dagster-otel/issues/172)). With a parent-based sampler such as `parentbased_traceidratio`, a run that was sampled out still exported its step and graph spans, without their run span, and the ratio had no effect on them. They now follow the same decision as the run span, so expect fewer spans at the same ratio. A custom sampler that decides by the span's name or attributes can still answer differently for the run span and its steps.

## [0.9.0](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.9.0) - 2026-12-29

### Added

- **`traced_executor(..., attributes=...)`: your own attributes on the run span** ([#161](https://github.com/HirofumiTsuda/dagster-otel/issues/161), [#162](https://github.com/HirofumiTsuda/dagster-otel/pull/162)). A function that takes the `DagsterRun` and returns a dict, for values that differ per run, such as run tags. It is called once in the run worker as the run span opens. The built-in `dagster.*` attributes win on a clash, and a callback that raises, or returns something that is not a dict, costs the run span its custom attributes and logs a warning, never the run. The attributes go on the run span only, not on graph or step spans (use `traced(attributes=...)` for a step). Wrapping an already wrapped executor again with `attributes=` raises `ValueError`.
- **`configure(resource_attributes=...)`: resource attributes set in code** ([#162](https://github.com/HirofumiTsuda/dagster-otel/pull/162)). For values that are the same for the whole deployment but have to be computed, such as `deployment.environment.name`. They are merged onto `Resource.create()`, so `OTEL_RESOURCE_ATTRIBUTES` still applies and the value in code wins on a clash. Every span of the process carries them. Call it before the first traced step in every process, for example at the top of the module that defines your `Definitions`. If a `TracerProvider` already exists they are ignored with a warning, and passing them together with `tracer_provider=` raises `ValueError`.

### Thanks

- [@OneCyrus](https://github.com/OneCyrus) asked for this in #161 and wrote both features in #162.

## [0.8.0](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.8.0) - 2026-12-09

### Added

- **A span per `@graph_asset` / `@graph` under `traced_executor()`** ([#139](https://github.com/HirofumiTsuda/dagster-otel/issues/139)). A trace now reads `run -> graph asset -> inner graph -> op`: each graph that ran a step gets a `graph <name>` span between the run span and its steps, nested like the graphs are, with `dagster.asset_keys` on a graph asset's and an error status if a step in it failed. Each instance of a dynamically mapped graph (`.map(my_graph)`) gets its own, `graph my_graph[a]`, with `dagster.mapping_key`. The run worker emits them when the run ends, from the step events in the event log, so their times are the steps' own, and a step finds its parent from its own node handle, so nothing is published. Checked on `multiprocess_executor` and `k8s_job_executor` against Jaeger, and added to the k8s e2e workflow. Nothing changes unless you wrap the executor.
- **`dagster.partition_key` on the span of a partitioned step** ([#36](https://github.com/HirofumiTsuda/dagster-otel/issues/36)). A multi-dimensional key renders as Dagster does (`2024-01-02|us`) and also gets one `dagster.partition_key.<dimension>` attribute per dimension, to filter on one of them. A step that runs several partitions at once (a single-run backfill) gets `dagster.partition_key_range` (`start...end`) instead. An unpartitioned step gets none.
- **`traced(attributes=...)` and `traced_dbt(attributes=...)`** ([#39](https://github.com/HirofumiTsuda/dagster-otel/issues/39)). A function that takes the step's context and returns a dict of attributes of your own, called once as the span opens. A value you only have after the function ran goes on the span from inside it, with `trace.get_current_span().set_attribute(...)`. The built-in `dagster.*` attributes are set after yours and win on a clash; a callback that raises, or returns something that is not a dict, costs the span its custom attributes and logs a warning, and never fails the step.

### Fixed

- **Under `traced_executor()`, a step no longer links to an upstream step that is not traced** ([#141](https://github.com/HirofumiTsuda/dagster-otel/issues/141)). The `Link` pointed at a span that does not exist, which a backend shows as an unresolvable link. It is read off the upstream's compute function in the job definition, for an op, an asset, a multi-asset, an op inside a graph asset and a dynamically mapped step, and `traced_dbt()` counts as traced. When it cannot tell, it keeps the `Link`. An upstream that is `@traced()` but runs with `OTEL_SDK_DISABLED=true` in its own process still emits no span, and a `Link` to it points at nothing.

### Changed

- The reads of Dagster that are not `@public` API, for the graph spans and the traced-upstream check, now live in one module, `_dagster_compat.py`, with a test that fails when a Dagster release changes one of them. If one does break at run time, dagster-otel falls back to a plainer trace and logs a warning once per process, instead of staying silent ([#150](https://github.com/HirofumiTsuda/dagster-otel/pull/150)). The older reads are tracked in [#151](https://github.com/HirofumiTsuda/dagster-otel/issues/151).
- The README intro and the PyPI description mention observability ([#146](https://github.com/HirofumiTsuda/dagster-otel/pull/146)).

## [0.7.0](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.7.0) - 2026-12-08

### Added

- **`traced_executor()`: one span for the whole run, with every step under it** ([#136](https://github.com/HirofumiTsuda/dagster-otel/issues/136)). Wrap your executor, `Definitions(executor=traced_executor(multiprocess_executor))`, and each run gets a root span that every `@traced()` step is a child of. A step's dependencies become `Link`s instead of parents, so a run with several roots or a fan-in reads the same as any other, and on `k8s_job_executor` the time before a step's Pod starts shows up as the gap between the run span and the step. The span is named `run <job name>`; a run of the implicit asset job (`__ASSET_JOB`) is named after its assets. It is a child of the external trace context if the run was seeded with one (`EXTERNAL_TRACE_CONTEXT_TAG_KEY`, which `traced_sensor()` and `traced_schedule()` also write), and a retry-from-failure run links back to the run it retried. Nothing changes unless you wrap the executor.
- **Under `traced_executor()`, a step writes no run tags** ([#138](https://github.com/HirofumiTsuda/dagster-otel/issues/138)). Its own `span_id`, its parent and the `Link`s to its upstream steps and to its previous attempt are all derived from the run id, the step key and the attempt, so there is no per-step tag write or run-storage read, and none of the races that came with them. After a retry-from-failure, the attempt of an upstream step that ran in a parent run is read from that run's event log, because Dagster does not hand it down.

### Known limits of `traced_executor()`

- The run span is emitted by the run worker, so that process needs the same `OTEL_*` settings the steps have. Under `K8sRunLauncher`, that includes the run pod's environment.
- If the run worker itself dies (OOM, node loss) the run span is never exported. A step Pod dying is fine: the run worker sees it and ends the span as an error.
- `execute_in_process()` ignores the job's executor, so it emits no run span.
- A `Link` to an upstream step that is not `@traced()` points at a span that does not exist ([#141](https://github.com/HirofumiTsuda/dagster-otel/issues/141)).

### Changed

- The README, the jaffle_shop example and every screenshot, plus the demo GIF, now show the run span on top of a trace ([#142](https://github.com/HirofumiTsuda/dagster-otel/pull/142)). The example wraps its executor in `traced_executor()`.

## [0.6.1](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.6.1) - 2026-11-30

### Changed

- The PyPI page is fuller ([#130](https://github.com/HirofumiTsuda/dagster-otel/pull/130)). It lists Source, Issues and Documentation links, keywords for dbt, Jaeger and Tempo, and Python 3.10 to 3.13 classifiers, so the "Python versions" badge shows the versions instead of just `3`. The suite passes on each of those versions. No code changed.

## [0.6.0](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.6.0) - 2026-11-30

### Added

- **`DeterministicRunIdGenerator` is public, and selectable by name** ([#87](https://github.com/HirofumiTsuda/dagster-otel/issues/87)). The per-run `trace_id` that keeps a run's independent root steps in one trace comes from this ID generator, and it only works on a `TracerProvider` built with it. When something installed a provider first (your own set-up, `opentelemetry-instrument`, another instrumented library), dagster-otel's own install was a silent no-op and one run showed up as several traces. Now you can pass it yourself, `TracerProvider(id_generator=DeterministicRunIdGenerator())`, or set `OTEL_PYTHON_ID_GENERATOR=dagster_otel` under `opentelemetry-instrument`: it is registered in the SDK's `opentelemetry_id_generator` entry-point group.
- **`configure(tracer_provider=...)`** sends dagster-otel's spans to a provider that is not the global one ([#92](https://github.com/HirofumiTsuda/dagster-otel/issues/92)), for example a test harness with its own exporter. Nothing is installed globally and the `OTEL_*` variables are not read. Without it, spans go to the global provider as before. `opentelemetry-instrumentation-dagster` can forward its `tracer_provider` kwarg to this.

### Changed

- If a `TracerProvider` is already installed and does not use `DeterministicRunIdGenerator`, dagster-otel now logs one warning per process saying so and how to fix it, instead of staying silent ([#87](https://github.com/HirofumiTsuda/dagster-otel/issues/87)). It also stops trying to install a provider over an existing one, which ends the SDK's "Overriding of current TracerProvider is not allowed" line on every step under `in_process`. A provider passed to `configure(tracer_provider=...)` gets the same warning.
- `_DeterministicRunIdGenerator` is now `DeterministicRunIdGenerator`. The old name was private and is gone; nothing else is affected.

## [0.5.2](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.5.2) - 2026-11-30

### Changed

- **`OTEL_SDK_DISABLED=true` now turns dagster-otel off, not only the export** ([#89](https://github.com/HirofumiTsuda/dagster-otel/issues/89)). `traced()`, `traced_dbt()`, `traced_sensor()` and `traced_schedule()` call your function as is: no spans, no ancestor-run lookups, no run-tag reads, and no tag written to every run or added to a sensor's `RunRequest`s. Before, only the exporter was left out, so the run-storage I/O and the run tags kept happening. The variable is read on every call. Nothing changes when it is unset or not `true`.

### Fixed

- `@traced()` no longer leaks its OTel context into the next step or run in the same process ([#85](https://github.com/HirofumiTsuda/dagster-otel/issues/85)). Under `in_process` execution (`execute_in_process()`, `in_process_executor`), a step with no traced upstream became a child of an unrelated earlier step instead of a root, and a second run in the same process landed in the first run's trace. The context and the run ID are now restored when the step ends. `multiprocess` and `k8s_job_executor` were not affected.
- A run tag that doesn't hold a trace context no longer fails the step ([#88](https://github.com/HirofumiTsuda/dagster-otel/issues/88)). `EXTERNAL_TRACE_CONTEXT_TAG_KEY` is set by whatever launches the run, and one badly formatted value used to fail every traced step of it. Invalid JSON, anything but an object of strings, and a carrier with no valid `traceparent` (including `{}`) are now ignored with a warning that names the tag, not its value. The step becomes a root, as when no context was published.

## [0.5.1](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.5.1) - 2026-09-27

### Fixed

- The declared Dagster floor is now `dagster >= 1.10`, matching reality ([#86](https://github.com/HirofumiTsuda/dagster-otel/issues/86)). The old `dagster >= 1.5` let pip install dagster-otel next to a Dagster it can't even be imported with: `import dagster_otel` fails on 1.5/1.6, and `import dagster_otel.dbt` fails below 1.10. 1.10.21 is verified with the full test suite and a multiprocess run against Jaeger. A new CI job, `test-dagster-floor`, runs the suite against `dagster==1.10.*` so the floor can't drift again.

## [0.5.0](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.5.0) - 2026-09-27

### Changed

- **Default span name is now the Dagster node's name, not the Python function's name** ([#95](https://github.com/HirofumiTsuda/dagster-otel/issues/95)). With no explicit `span_name`, `@traced()` resolves the name at run time from the running node's `op_handle.name`, so it follows `@asset(key=...)`/`key_prefix=`/`name=`, `@op(name=...)`, `@multi_asset(name=...)`, `.alias()`, and asset checks (`<asset>_<check>`). Factory-built assets (`@asset(key=[..., table])` on one inner function) previously all shared one span name. **Span names change** for any function whose name differs from its node name, including every `@asset_check`. An explicit `@traced("name")` is unaffected. The `op_handle` dependency is tracked in [#100](https://github.com/HirofumiTsuda/dagster-otel/issues/100).
- `dagster.asset_check_keys` is now also set on `@asset` spans whose asset declares inline `check_specs`, not only on `@asset_check` spans. Both `dagster.asset_keys` and `dagster.asset_check_keys` are now read from the step's underlying op context, without branching on the context type.

### Fixed

- `@traced()` on a compute function without a `context` parameter (`@asset def x(): ...`, Dagster's own canonical form) no longer fails at run time with `x() missing 1 required positional argument: 'context'` ([#94](https://github.com/HirofumiTsuda/dagster-otel/issues/94)). The context is now fetched with Dagster's public `OpExecutionContext.get()` when the function doesn't take one. Works for `@op`, `@asset` and `@asset_check`, plain and generator functions. Type hints accept context-less functions too. Fixes the same crash under `opentelemetry-instrumentation-dagster`, which applies `traced()` automatically ([opentelemetry-instrumentation-dagster#32](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/32)).
- `@traced()` on an `async def` compute function no longer breaks the step ([#93](https://github.com/HirofumiTsuda/dagster-otel/issues/93)). The wrapper used to be a plain `def`, so Dagster didn't recognize it as async and took the never-awaited coroutine as the step's output (`TypeError: cannot pickle 'coroutine' object`). Coroutines and async generators now each get a matching async wrapper, and the span covers the awaited work. For async generators, the span stays current across `yield`s, even though Dagster steps each item in a fresh asyncio Task. Fixes the same failure under `opentelemetry-instrumentation-dagster` ([opentelemetry-instrumentation-dagster#33](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/33)).
- `@traced()`/`@traced_dbt()` applied to a function that's already traced no longer wraps it again ([#96](https://github.com/HirofumiTsuda/dagster-otel/issues/96)). Previously each step got two spans, and the inner layer's published trace context overwrote the outer's, so downstream steps parented onto the inner span. Now the already-traced function is returned unchanged, so the innermost (user-written) decorator and its explicit span name win. The marker is shared, so an explicit `@traced()` on a `@dbt_assets` body also stops an outer `traced_dbt()`, and vice versa. This is the normal state under `opentelemetry-instrumentation-dagster`, which applies `traced()` on top of every compute function ([opentelemetry-instrumentation-dagster#34](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/34)).

## [0.4.1](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.4.1) - 2026-09-23

### Added

- Automated `k8s_job_executor` e2e CI job (`.github/workflows/k8s-e2e.yml`, [#34](https://github.com/HirofumiTsuda/dagster-otel/issues/34)) -- a real `kind` cluster running the multi-root/fan-in job from `dev/kubernetes/`, asserting the actual trace shape in a real Jaeger via its HTTP API. Scheduled + `workflow_dispatch`, not per-PR, matching `dagster-prometheus-exporter`'s own `helm-e2e.yml` tradeoff. This is the job that would have caught #80 automatically going forward.

### Fixed

- Concurrent steps publishing trace context under `k8s_job_executor` could silently lose one side's context, breaking multi-root/fan-in trace shape ([#80](https://github.com/HirofumiTsuda/dagster-otel/issues/80), [#81](https://github.com/HirofumiTsuda/dagster-otel/pull/81)). Root cause was a lost-update race in Dagster's own `SqlRunStorage.add_run_tags()` (a read-modify-write on the run's serialized tags blob, no locking) -- worked around by reading a step's published context from the `run_tags` index table directly (safe, per-key inserts) instead of `DagsterRun.tags`, for `SqlRunStorage`-backed instances (Postgres and sqlite). Verified against a real `kind` cluster, not just a unit test.

## [0.4.0](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.4.0) - 2026-09-22

### Added

- **`traced_sensor()` / `traced_schedule()`** (`dagster_otel`) -- wrap a `@sensor`/`@schedule` tick-evaluation function in an OTel span, each tick a fresh root span ([#38](https://github.com/HirofumiTsuda/dagster-otel/issues/38), [#75](https://github.com/HirofumiTsuda/dagster-otel/pull/75)). Any `RunRequest` the tick returns/yields gets `EXTERNAL_TRACE_CONTEXT_TAG_KEY` injected into its tags, nesting the run it launches under the tick's span. Sets `dagster.sensor_name`/`dagster.schedule_name` (and `dagster.scheduled_execution_time`, when available) on the span. Usable bare, like `@traced()`/`@traced_dbt()`.
- **`AssetCheckExecutionContext` support** -- `@traced()` no longer crashes (`AttributeError: 'AssetCheckExecutionContext' object has no attribute 'job_name'`) when applied to a real `@asset_check` function ([#72](https://github.com/HirofumiTsuda/dagster-otel/issues/72), [#73](https://github.com/HirofumiTsuda/dagster-otel/pull/73), [#74](https://github.com/HirofumiTsuda/dagster-otel/pull/74)). Adds a `dagster.asset_check_keys` span attribute for asset checks (`AssetCheckKey` isn't an `AssetKey`, so it's kept separate from `dagster.asset_keys`). No behavior change for existing `@op`/`@asset` users.

## [0.3.2](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.3.2) - 2026-09-21

### Fixed

- `AssetExecutionContext.run_id` deprecation warning, introduced in dagster 1.13.23 ([#68](https://github.com/HirofumiTsuda/dagster-otel/issues/68), [#69](https://github.com/HirofumiTsuda/dagster-otel/pull/69)). Switched to `context.run.run_id`, which carries no deprecation on either `OpExecutionContext` or `AssetExecutionContext` and has been available since this library's declared `dagster >= 1.5` floor.

## [0.3.1](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.3.1) - 2026-09-20

### Fixed

- Root spans no longer carry a fake, dangling `parentSpanId` ([#63](https://github.com/HirofumiTsuda/dagster-otel/issues/63), [#64](https://github.com/HirofumiTsuda/dagster-otel/pull/64)). Trace-id determinism for a Dagster run is now achieved via a custom `IdGenerator` instead of seeding a placeholder parent span -- fixes backends like Tempo failing to resolve `rootServiceName`, which also caused Grafana's native traces panel to show no data for affected traces.

## [0.3.0](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.3.0) - 2026-09-18

### Added

- Honor `OTEL_EXPORTER_OTLP_PROTOCOL` / `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` (`grpc` or `http/protobuf`) when configuring the OTLP exporter ([#48](https://github.com/HirofumiTsuda/dagster-otel/issues/48), [#59](https://github.com/HirofumiTsuda/dagster-otel/pull/59)).

### Chore

- Add PyPI keywords and Topic classifiers for discoverability ([#58](https://github.com/HirofumiTsuda/dagster-otel/pull/58)).

## [0.2.1](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.2.1) - 2026-09-16

### Changed

- Deduped redundant run-storage fetches ([#35](https://github.com/HirofumiTsuda/dagster-otel/issues/35), [#40](https://github.com/HirofumiTsuda/dagster-otel/pull/40)) -- `_ancestor_runs()` now fetches each `DagsterRun` in the retry-from-failure ancestor chain exactly once and reuses it across every lookup that needs it, instead of independently re-walking and re-fetching the same chain. A single `_traced_span()` call with `U` real upstream dependencies on a run with `N` ancestor hops previously issued on the order of `(U + 1) * 2N` `get_run_by_id` calls where `N` suffices. No public API or behavior change -- purely fewer round-trips to run storage.

## [0.2.0](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.2.0) - 2026-09-16

### Added

- **`traced_dbt()`** (`dagster_otel.dbt`) -- per-dbt-node spans for `@dbt_assets`, keyed by the real Dagster `asset_key`/`check_name` (not dbt's internal `unique_id`), nested `step -> asset -> check`. Drop-in for `@traced()`, zero changes to your `@dbt_assets` function body. Verified: 16 spans against the real jaffle_shop example (1 step + 3 assets + 12 checks), accurate durations matching what dbt itself measured.
- **Span attributes** -- every span now carries `dagster.run_id`, `dagster.job_name`, `dagster.step_key`, and `dagster.retry_number`, matching the same attribute set Airflow's native tracing and Leoflow's ADR 0010 independently converge on.
- **RetryPolicy attempts are linked** -- a retried step's span now carries a `Link` back to the attempt it retried, alongside its real dependency-graph parent (unchanged).
- **Externally-provided trace context** -- set `EXTERNAL_TRACE_CONTEXT_TAG_KEY` as a run tag at launch time to nest a whole Dagster run's trace under an external caller's (a CI/CD pipeline, a scheduler, another OTel-instrumented system), instead of always starting a fresh, unrelated trace.
- **Bare `@traced`/`@traced_dbt`** -- both now work without parens, matching `@op`/`@asset`. (Bare use previously failed silently rather than raising.)

### Fixed

- **No surprise network calls** -- `configure()` no longer installs a real OTLP exporter unless `OTEL_EXPORTER_OTLP_ENDPOINT`/`..._TRACES_ENDPOINT` (or `OTEL_SDK_DISABLED`) is actually set. Trying `@traced()` with zero setup now costs nothing, instead of a bounded-but-real network attempt on every step.

### Chore

- `docker-compose.yaml` for a local Jaeger (`docker compose up -d`).
- `CONTRIBUTING.md`, `SECURITY.md`, issue/PR templates, README restructuring (Installation/Configuration/Compatibility/Contributing sections).
- Dependabot enabled (`uv` + `github-actions` ecosystems).

## [0.1.0](https://github.com/HirofumiTsuda/dagster-otel/releases/tag/v0.1.0) - 2026-09-15

First release.

OpenTelemetry tracing for Dagster ops and assets, via a `@traced()` decorator that stacks under Dagster's own `@op`/`@asset` -- no monkeypatching, no giving up ownership of your op/asset definitions.

### Highlights

- **Cross-process trace propagation** via Dagster's own run storage -- verified against `multiprocess`, `k8s_job_executor` (real `kind` cluster, separate pods), and retry-from-failure runs. Correct parent-span attribution for multi-root and fan-in graphs (real dependency graph, not subgraph-path guessing).
- **Log correlation** -- `trace_id`/`span_id` available to any `@logger` via a public `logging.Filter` on `context.log` (and `get_dagster_logger()`).
- **Self-configuring** -- `@traced()` alone is enough; no `@resource`/`required_resource_keys` wiring, honors standard `OTEL_*` env vars.
- Verified against a real `@dbt_assets` pipeline (`examples/`), not just hand-written toy fixtures.

See [docs/design.md](docs/design.md) for the full design rationale, prior-art comparison, and every verification writeup.
