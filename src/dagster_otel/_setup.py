"""OpenTelemetry SDK bootstrap.

Kept deliberately small: honor the standard OTEL_* env vars
(https://opentelemetry.io/docs/languages/sdk-configuration/otlp-exporter/,
https://opentelemetry.io/docs/languages/sdk-configuration/general/) rather than
inventing our own config surface -- including service name. Verified:
`Resource.create()` (unlike the plain `Resource(attributes=...)` constructor) reads
`OTEL_SERVICE_NAME` automatically, and adds standard attributes for free
(`telemetry.sdk.*`, `service.instance.id`) that a bare `Resource(...)` doesn't.

By default `configure()` defers to these env vars rather than requiring a parallel
config surface: set OTEL_SERVICE_NAME / OTEL_EXPORTER_OTLP_ENDPOINT (or
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT) in the environment. For callers that configure in
code, `configure(resource_attributes=...)` adds resource attributes on top of
`Resource.create()`'s env-derived defaults, and `configure(tracer_provider=...)`
accepts a fully configured provider.
"""

import contextvars
import functools
import hashlib
import os
from collections.abc import Mapping

from dagster import get_dagster_logger
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
    OTLPSpanExporter as _GrpcOTLPSpanExporter,
)
from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
    OTLPSpanExporter as _HttpOTLPSpanExporter,
)
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter
from opentelemetry.sdk.trace.id_generator import IdGenerator, RandomIdGenerator
from opentelemetry.sdk.trace.sampling import Sampler
from opentelemetry.util.types import AttributeValue

#: Set by _propagation.py's _seed_run_root_context(), immediately before starting a
#: span that found no real parent to attach to -- read by
#: DeterministicRunIdGenerator below. `_traced_span` puts the previous value back when
#: the step ends (Issue #85), so one step's run ID can't reach whatever starts next in
#: the process. The value is only ever *consulted* (via generate_trace_id(), itself only called by
#: the SDK for a span with no valid parent context at all) on the same code path
#: that always sets a fresh, correct value immediately beforehand -- a span with a
#: real parent never triggers generate_trace_id() in the first place (see
#: opentelemetry-sdk's Tracer.start_span, verified 1.44.0: the parent branch reads
#: parent_span_context.trace_id directly, the id_generator is only consulted in the
#: no-valid-parent branch).
_current_run_id: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "dagster_otel_current_run_id", default=None
)


#: Issue #136/#138: set around the one `start_span` call of a span whose span_id is
#: derived rather than random (the run span, a step span), so the generator hands out
#: that id for exactly that span. Reset straight after.
_forced_span_id: contextvars.ContextVar[int | None] = contextvars.ContextVar(
    "dagster_otel_forced_span_id", default=None
)


def _derived_span_id(*parts: str) -> int:
    """A 64-bit span_id derived from `parts` (never 0, which is invalid). The parts are
    joined with NUL, which cannot occur in a run_id or a step key, so different parts
    cannot join to the same string."""
    digest = hashlib.sha256("\0".join(parts).encode()).digest()
    return int.from_bytes(digest[:8], "big") or 1


def _span_id_from_run_id(run_id: str) -> int:
    """Deterministic span_id for a run's root span."""
    return _derived_span_id("run", run_id)


def _graph_span_id(run_id: str, graph_path: tuple[str, ...], mapping_key: str | None = None) -> int:
    """Deterministic span_id for a `@graph`/`@graph_asset` of a run (Issue #139), from its
    node path (`("outer", "inner")`) and, for an instance of a dynamically mapped graph,
    its mapping key: a step finds its parent graph span from its own handle, and the run
    worker emits that span under the same id."""
    name = ".".join(graph_path)
    return _derived_span_id(
        "graph", run_id, name if mapping_key is None else f"{name}[{mapping_key}]"
    )


def _step_span_id(run_id: str, step_key: str, attempt: int) -> int:
    """Deterministic span_id for one attempt of one step of a run (Issue #138): what lets
    a step build a `Link` to another step's span without that step having published
    anything."""
    return _derived_span_id("step", run_id, step_key, str(attempt))


def _trace_id_from_run_id(run_id: str) -> int:
    """Deterministically derive a 128-bit OTel trace_id from a Dagster run_id.

    Hashed rather than parsed as a UUID directly -- this doesn't assume run_id is
    always UUID-shaped, only that it's some string that uniquely identifies the
    run. SHA-256's first 16 bytes (128 bits, matching OTel's trace_id size),
    big-endian (the byte order `format_trace_id`/OTLP exporters use elsewhere).
    """
    return int.from_bytes(hashlib.sha256(run_id.encode()).digest()[:16], "big")


class DeterministicRunIdGenerator(IdGenerator):
    """span_id is ordinary random (delegated to RandomIdGenerator); trace_id is
    deterministic -- derived from `_current_run_id` when set, so every step of a run
    that has no real parent to attach to still lands in the same trace as the rest
    of that run, the same property `_seed_run_root_context` has always provided.

    Issue #63: the previous approach got that shared trace_id by *attaching a fake
    parent span context* (a `NonRecordingSpan` with a placeholder `span_id=0x1`)
    before starting the span -- which the SDK dutifully recorded as a real
    `parent_span_id` on the resulting span, even though no span with that ID was
    ever created. Trace-tree tools that structurally resolve a trace's root
    (confirmed: Grafana's native traces panel, backed by Tempo) then wait
    indefinitely for a parent span that will never arrive. Generating the trace_id
    at the SDK's `IdGenerator` level instead avoids that entirely: per
    `Tracer.start_span` (verified against opentelemetry-sdk 1.44.0), a span created
    with no valid parent context always gets `parent_span_id` left unset,
    regardless of what `generate_trace_id()` returns -- there's no parent-context
    object here for the SDK to record a reference to in the first place.

    Public (Issue #87) because it only takes effect on a TracerProvider built with it,
    and `configure()` cannot do that to a provider somebody else installed first. Use
    it when you create the provider yourself:

        TracerProvider(id_generator=DeterministicRunIdGenerator(), ...)

    or, under `opentelemetry-instrument` (which builds the provider from env vars),
    select it by its entry-point name:

        OTEL_PYTHON_ID_GENERATOR=dagster_otel

    Without it on the provider, every step of a run with no real parent gets its own
    random trace_id, so one run is split into several traces.
    """

    def __init__(self) -> None:
        self._random = RandomIdGenerator()

    def generate_span_id(self) -> int:
        forced = _forced_span_id.get()
        if forced is not None:
            return forced
        return self._random.generate_span_id()

    def generate_trace_id(self) -> int:
        run_id = _current_run_id.get()
        if run_id is None:
            return self._random.generate_trace_id()
        return _trace_id_from_run_id(run_id)


#: The only two OTLP transports opentelemetry-python itself implements -- the spec
#: (https://opentelemetry.io/docs/languages/sdk-configuration/otlp-exporter/) also
#: lists "http/json", but there's no exporter class for it to select in this SDK, so
#: it isn't a value this module can honor either. Confirmed against opentelemetry-sdk
#: 1.44.0's own private _get_exporter_entry_point (used by the "otlp" auto-instrument
#: entry point) that "grpc"/"http/protobuf" are the only two it maps -- not relying on
#: that private helper here (leading underscore, not public API), just matching its
#: behavior with our own small mapping instead of inventing different values.
_OTLP_EXPORTER_BY_PROTOCOL = {
    "grpc": _GrpcOTLPSpanExporter,
    "http/protobuf": _HttpOTLPSpanExporter,
}

#: Verified (2026-09-15): with an unreachable OTLP endpoint and the exporter's own
#: default timeout (10s, OTEL_EXPORTER_OTLP_TRACES_TIMEOUT's spec default), every
#: single @traced() step blocked for ~7s -- SimpleSpanProcessor exports synchronously
#: inline with the step, retrying (up to 6x, exponential backoff) before giving up.
#: Not a hang, but "forgot to point this at a collector" turning into "every step is
#: now several seconds slower" is a bad default for something meant to be safe to just
#: add. 2s (confirmed: caps the same failure at well under 1s) is used *only* when the
#: caller hasn't set a timeout via the standard env vars -- an explicit
#: OTEL_EXPORTER_OTLP_TRACES_TIMEOUT/OTEL_EXPORTER_OTLP_TIMEOUT is always honored
#: instead, same as this module's general policy of not overriding standard env vars.
_DEFAULT_OTLP_TIMEOUT_SECONDS = 2.0


def _build_otlp_exporter(timeout: float | None) -> SpanExporter:
    """Build the OTLPSpanExporter for whatever transport
    `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL`/`OTEL_EXPORTER_OTLP_PROTOCOL` selects
    (signal-specific var wins, matching the spec's own precedence for every other
    OTEL_EXPORTER_OTLP_* pair this module already honors).

    Defaults to the gRPC exporter when neither is set, preserving this project's
    existing documented/verified behavior for anyone not setting the var (Issue #48).
    """
    protocol = (
        os.environ.get("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL")
        or os.environ.get("OTEL_EXPORTER_OTLP_PROTOCOL")
        or "grpc"
    ).strip()
    try:
        exporter_class = _OTLP_EXPORTER_BY_PROTOCOL[protocol]
    except KeyError:
        raise ValueError(
            f"Unsupported OTLP protocol {protocol!r} (from OTEL_EXPORTER_OTLP_TRACES_PROTOCOL "
            "/ OTEL_EXPORTER_OTLP_PROTOCOL) -- dagster-otel supports 'grpc' and "
            "'http/protobuf', the two opentelemetry-python itself implements."
        ) from None
    return exporter_class(timeout=timeout)


def _sdk_disabled() -> bool:
    """Whether `OTEL_SDK_DISABLED=true` is set -- the spec's own kill switch (Issue #89).

    Read on every call rather than once at import: the decorators run in whatever
    process Dagster starts for a step, and a user flipping the variable (during an
    incident, a load test) expects the next run to honor it.

    The decorators check this first and then just call the wrapped function: no
    `configure()`, no ancestor-run walk, no run-tag read or write, no span. The spec says
    a disabled SDK is a no-op, and the expensive, side-effecting parts here are the
    run-storage I/O and the tag written to every run, not span creation.
    """
    return os.environ.get("OTEL_SDK_DISABLED", "").strip().lower() == "true"


def _export_configured() -> bool:
    """Whether the caller has actually opted into sending spans somewhere.

    `OTEL_SDK_DISABLED` (the spec's own explicit kill switch, checked first) always
    wins. Otherwise, gated on `OTEL_EXPORTER_OTLP_ENDPOINT`/`..._TRACES_ENDPOINT`
    presence rather than trying anything cleverer -- see `configure()`'s docstring
    for the real tradeoff this makes (and doesn't try to detect).
    """
    if _sdk_disabled():
        return False
    return bool(
        os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT")
        or os.environ.get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
    )


class _Settings:
    """What `configure()` was told, kept as class attributes: one set per process, no
    instances. Only the TracerProvider the caller handed in, if any (Issue #92)."""

    tracer_provider: trace.TracerProvider | None = None


@functools.cache
def _tracer_for(name: str, provider: trace.TracerProvider | None) -> trace.Tracer:
    return trace.get_tracer(name, tracer_provider=provider)


def get_tracer(name: str) -> trace.Tracer:
    """The tracer the decorators open their spans with, resolved when a span starts
    rather than when the module is imported (Issue #92).

    With a provider given to `configure(tracer_provider=...)`, spans go there. Otherwise
    the global provider, which is what the module-level `trace.get_tracer(...)` calls
    this replaces did: `trace.get_tracer()` before any provider is installed returns a
    proxy that follows a global provider installed later.
    """
    return _tracer_for(name, _Settings.tracer_provider)


def current_sampler() -> Sampler | None:
    """The sampler of the provider `get_tracer()` uses, or None if it has none to read
    (not an SDK `TracerProvider`)."""
    provider: object = _Settings.tracer_provider or trace.get_tracer_provider()
    return getattr(provider, "sampler", None)


def _warn_if_run_traces_will_split(provider: object) -> None:
    """Issue #87: say so when the TracerProvider that is already installed doesn't use
    `DeterministicRunIdGenerator`.

    Everything else keeps working in that case, which is what made it silent: spans are
    created, parented and exported. Only the run-scoped trace_id is lost, so steps with
    no real parent each start their own trace and one run shows up as several. A provider
    that has no `id_generator` attribute is not an SDK `TracerProvider`; there is nothing
    to check on it, so it is left alone.
    """
    generator = getattr(provider, "id_generator", None)
    if generator is None or isinstance(generator, DeterministicRunIdGenerator):
        return
    _warn_about_generator(type(generator).__name__)


@functools.cache
def _warn_about_generator(generator_name: str) -> None:
    """The warning itself. Cached so it is logged once per process (and once more only
    if the installed generator's type changes): `configure()` runs on every step, and
    under `in_process` that is the same process every time."""
    get_dagster_logger().warning(
        "dagster-otel: a TracerProvider was already installed in this process, and it does "
        f"not use DeterministicRunIdGenerator (it uses {generator_name}). Steps "
        "with no traced upstream will each start their own trace, so one run can be split "
        "across several. Build your provider with "
        "`id_generator=dagster_otel.DeterministicRunIdGenerator()`, or set "
        "OTEL_PYTHON_ID_GENERATOR=dagster_otel when using `opentelemetry-instrument`."
    )


def _warn_resource_attributes_ignored() -> None:
    get_dagster_logger().warning(
        "dagster-otel: configure(resource_attributes=...) was called, but a "
        "TracerProvider was already configured in this process, so the resource "
        "attributes were not applied. Build a provider with "
        "Resource.create(resource_attributes) and pass it to "
        "configure(tracer_provider=...) instead."
    )


def configure(
    *,
    tracer_provider: trace.TracerProvider | None = None,
    resource_attributes: Mapping[str, AttributeValue] | None = None,
) -> None:
    """Set up a TracerProvider for the current process, from env vars
    (OTEL_SERVICE_NAME, OTEL_EXPORTER_OTLP_ENDPOINT / _TRACES_ENDPOINT, etc. -- see
    module docstring), optionally with extra resource attributes set in code.

    Called automatically by `traced()` the first time it runs in a given process, so
    **you don't need to call this yourself** for ordinary use. Exported for the one
    case that isn't ordinary: calling it eagerly (e.g. from a @resource) if you want
    configuration to happen before any step runs rather than lazily on first use.

    :param tracer_provider: Send dagster-otel's spans to this provider instead of the
        global one (Issue #92). Nothing is installed globally, and the OTEL_* env vars
        above are not read: the provider is yours, so its exporter, resource and ID
        generator are too. Give it `DeterministicRunIdGenerator()` or a run with several
        independent root steps is split across traces (a warning says so). Calling
        `configure(tracer_provider=...)` again replaces the provider.

    :param resource_attributes: Extra OpenTelemetry resource attributes for the
        provider `configure()` builds, e.g.
        `{"deployment.environment.name": "staging"}`. They are merged on top of
        `Resource.create()` with the same rules as `OTEL_RESOURCE_ATTRIBUTES`: the
        env-derived defaults and SDK attributes remain, and code values win on a key
        clash. Every span created by that provider in this process -- run, graph and
        step -- carries them. Call `configure(resource_attributes=...)` before the
        first `@traced()` call in every process that should carry them (for example at
        the top of the module defining your `Definitions`). If a TracerProvider was
        already installed, its resource cannot be changed and a warning says so. Cannot
        be combined with `tracer_provider`; build that provider with your own
        `Resource` instead.

    Safe to call more than once, from as many places as you like:
    `trace.set_tracer_provider()` is already idempotent by itself (a second call logs
    "Overriding of current TracerProvider is not allowed" and is a no-op, verified
    against opentelemetry-sdk 1.44.0) -- no need for this module to track "already
    configured" state of its own.

    Uses SimpleSpanProcessor rather than BatchSpanProcessor: Dagster's multiprocess
    and k8s executors mean a step's process usually exits shortly after its work is
    done, and BatchSpanProcessor can drop the final batch on exit. If span volume
    becomes a bottleneck for high-throughput jobs, revisit this.

    No real OTLP exporter is attached at all unless `_export_configured()` says the
    caller has actually opted into one (Issue #16) -- confirmed: `OTLPSpanExporter()`
    defaults to `localhost:4317` even with zero OTEL_* env vars set, so someone who
    just `pip install`s this and tries `@traced()` with no setup at all would
    otherwise get a real (if now-bounded-to-2s) network attempt on every single step,
    forever, for a collector they never asked for. A bare `TracerProvider` with no
    span processor attached still produces genuinely valid, recording spans with real
    span_ids (verified) -- nothing here about span creation, propagation, or
    `publish_trace_context`'s invariants changes; only whether anything actually
    tries to *send* a span anywhere.

    Known tradeoff, not attempted to detect: someone running a real OTel Collector as
    a sidecar at the literal default `localhost:4317`, deliberately relying on the
    SDK's own built-in default instead of setting the endpoint env var explicitly,
    now gets silent no-export instead of real export. Set
    `OTEL_EXPORTER_OTLP_ENDPOINT` explicitly (already true, standard OTel advice) to
    opt back in -- picked as the safer default of the two failure modes: a
    surprise-to-a-brand-new-user network stall on every step vs. a one-line env var
    for a more sophisticated deployment.

    Transport defaults to gRPC, same as always, but honors
    `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL`/`OTEL_EXPORTER_OTLP_PROTOCOL` if set (Issue
    #48) -- see `_build_otlp_exporter()`. Only `grpc` and `http/protobuf` are
    supported (the two opentelemetry-python itself implements); anything else raises
    rather than silently falling back, so a typo'd protocol value fails loudly instead
    of quietly keeping gRPC.

    Uses `DeterministicRunIdGenerator` (Issue #63) rather than the SDK's default
    `RandomIdGenerator`, so `_propagation.py`'s `_seed_run_root_context` can give
    every parentless step of a run the same `trace_id` without attaching a fake
    parent span context to carry it -- see that class's docstring for the full
    story. Both branches above construct their own `TracerProvider`, so this
    applies regardless of whether a real exporter ends up attached.
    """
    if tracer_provider is not None:
        if resource_attributes is not None:
            raise ValueError(
                "pass either `resource_attributes` or a configured `tracer_provider`, "
                "not both: the given provider owns its resource; build it with "
                "`TracerProvider(resource=Resource.create(resource_attributes), ...)` "
                "instead."
            )
        # Issue #92: send dagster-otel's spans to this provider, and leave the global one
        # alone. Not installed globally, and later `configure()` calls (`traced()` makes
        # one on first use) don't install one either, so the caller's choice stands.
        # The warning is the same as for a pre-existing global provider: a provider
        # without `DeterministicRunIdGenerator` splits a run's root steps across traces.
        _Settings.tracer_provider = tracer_provider
        _warn_if_run_traces_will_split(tracer_provider)
        return
    if _Settings.tracer_provider is not None:
        if resource_attributes is not None:
            _warn_resource_attributes_ignored()
        return

    existing = trace.get_tracer_provider()
    if not isinstance(existing, trace.ProxyTracerProvider):
        # Somebody got there first (the app's own set-up, `opentelemetry-instrument`,
        # another instrumented library), or an earlier call here did. Installing is a
        # no-op either way, and the SDK logs "Overriding of current TracerProvider is
        # not allowed" on each attempt -- once per step under `in_process`. Leave it.
        if resource_attributes is not None:
            _warn_resource_attributes_ignored()
        _warn_if_run_traces_will_split(existing)
        return

    resource = Resource.create(
        dict(resource_attributes) if resource_attributes is not None else None
    )

    if not _export_configured():
        trace.set_tracer_provider(
            TracerProvider(resource=resource, id_generator=DeterministicRunIdGenerator())
        )
        return

    has_explicit_timeout = bool(
        os.environ.get("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT")
        or os.environ.get("OTEL_EXPORTER_OTLP_TIMEOUT")
    )
    timeout = None if has_explicit_timeout else _DEFAULT_OTLP_TIMEOUT_SECONDS

    provider = TracerProvider(resource=resource, id_generator=DeterministicRunIdGenerator())
    provider.add_span_processor(SimpleSpanProcessor(_build_otlp_exporter(timeout)))
    trace.set_tracer_provider(provider)
