"""OpenTelemetry traces across the decision path (Phase 10, ADR 0018).

Trace context travels in the W3C ``traceparent`` Kafka header. Every request already has a deterministic 32-hex
``trace_id`` (the generator's). The *root* span, "hospital.submit", uses the first 16 hex digits of that trace id
as its span id, so any hop can name its parent without having seen the root. Each later hop records one span that
starts at its input record's broker timestamp and ends when it emits, so consecutive spans tile the request's
journey: hospital.submit -> temporal-join -> request-features -> decide.

Tracing is off unless ``tracing.otlp_endpoint`` is set in the profile (or ``PULSE_OTLP_ENDPOINT``); then spans go
to an OTLP/HTTP endpoint (Tempo at Tier A) through a batch processor. Nothing on the decision path waits for it.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.id_generator import IdGenerator, RandomIdGenerator
from opentelemetry.trace import NonRecordingSpan, SpanContext, SpanKind, TraceFlags

from pulse.common.config import profile

HEADER = "traceparent"


class _RootIds(IdGenerator):
    """Random ids, except while a root span with a chosen (trace id, span id) is being started."""

    def __init__(self) -> None:
        self._random = RandomIdGenerator()
        self._next = threading.local()

    def choose(self, trace_id: int, span_id: int) -> None:
        self._next.ids = (trace_id, span_id)

    def generate_trace_id(self) -> int:
        ids = getattr(self._next, "ids", None)
        return ids[0] if ids else self._random.generate_trace_id()

    def generate_span_id(self) -> int:
        ids = getattr(self._next, "ids", None)
        if ids:
            self._next.ids = None
            return int(ids[1])
        return self._random.generate_span_id()


class Tracing:
    """A tracer for one service, or a no-op if no endpoint is configured."""

    def __init__(self, service: str, endpoint: str | None = None) -> None:
        endpoint = (
            endpoint or os.environ.get("PULSE_OTLP_ENDPOINT") or profile().get("tracing", {}).get("otlp_endpoint")
        )
        self.enabled = bool(endpoint)
        self._ids = _RootIds()
        self._provider: TracerProvider | None = None
        if self.enabled:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter  # noqa: PLC0415

            self._provider = TracerProvider(resource=Resource.create({"service.name": service}), id_generator=self._ids)
            self._provider.add_span_processor(
                BatchSpanProcessor(OTLPSpanExporter(endpoint=str(endpoint), timeout=5), schedule_delay_millis=1000)
            )
            self.tracer = self._provider.get_tracer("pulse", "1")
        else:
            self.tracer = trace.NoOpTracer()

    # -------------------------------------------------------------- headers
    @staticmethod
    def parse(traceparent: str | None) -> SpanContext | None:
        if not traceparent:
            return None
        parts = traceparent.strip().split("-")
        if len(parts) != 4 or len(parts[1]) != 32 or len(parts[2]) != 16:
            return None
        sc = SpanContext(int(parts[1], 16), int(parts[2], 16), is_remote=True, trace_flags=TraceFlags(0x01))
        return sc if sc.is_valid else None

    @staticmethod
    def header(span_context: SpanContext) -> str:
        return f"00-{span_context.trace_id:032x}-{span_context.span_id:016x}-01"

    @staticmethod
    def root_header(trace_id_hex: str) -> str:
        """The traceparent of a request's root span (span id = the trace id's first 16 hex digits)."""
        return f"00-{trace_id_hex}-{trace_id_hex[:16]}-01"

    # -------------------------------------------------------------- spans
    def root(self, name: str, trace_id_hex: str, start_ns: int, end_ns: int, attrs: dict[str, Any]) -> str:
        """Record the root span of a request with its deterministic ids; returns its traceparent."""
        header = self.root_header(trace_id_hex)
        if self.enabled and len(trace_id_hex) == 32:
            self._ids.choose(int(trace_id_hex, 16), int(trace_id_hex[:16], 16))
            span = self.tracer.start_span(name, kind=SpanKind.PRODUCER, start_time=start_ns, attributes=attrs)
            span.end(end_time=end_ns)
        return header

    @contextmanager
    def hop(self, name: str, parent: str | None, start_ns: int, attrs: dict[str, Any]) -> Iterator[Any]:
        """A hop span under ``parent`` (a traceparent), started at ``start_ns``; yields the span (or None)."""
        sc = self.parse(parent)
        if not self.enabled or sc is None:
            yield None
            return
        ctx = trace.set_span_in_context(NonRecordingSpan(sc))
        span = self.tracer.start_span(name, context=ctx, kind=SpanKind.CONSUMER, start_time=start_ns, attributes=attrs)
        try:
            yield span
        finally:
            span.end()

    def start(self, name: str, parent: str | None, start_ns: int, attrs: dict[str, Any]) -> Any:
        """Start a hop span under ``parent`` at ``start_ns`` (the caller ends it); None when off or no parent."""
        sc = self.parse(parent)
        if not self.enabled or sc is None:
            return None
        ctx = trace.set_span_in_context(NonRecordingSpan(sc))
        return self.tracer.start_span(name, context=ctx, kind=SpanKind.CONSUMER, start_time=start_ns, attributes=attrs)

    def header_of(self, span: Any, fallback: str | None = None) -> str | None:
        """The traceparent of ``span`` for an output record's header (``fallback`` when there is no span)."""
        if span is None:
            return fallback
        return self.header(span.get_span_context())

    def child(self, name: str, parent_span: Any, attrs: dict[str, Any] | None = None) -> Any:
        """Start a child span of ``parent_span`` now (the caller ends it)."""
        if parent_span is None:
            return None
        ctx = trace.set_span_in_context(parent_span)
        return self.tracer.start_span(name, context=ctx, attributes=attrs or {})

    def flush(self) -> None:
        if self._provider is not None:
            self._provider.force_flush(10_000)

    def shutdown(self) -> None:
        if self._provider is not None:
            self._provider.shutdown()
