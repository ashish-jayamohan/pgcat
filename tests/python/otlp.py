"""Fake OTLP/HTTP trace collector and protobuf decoder shared by tracing tests."""

import http.server
import os
import queue
import struct
import threading
import time

import pytest

SPAN = "b7ad6b7169203331"
# OTEL_BSP_SCHEDULE_DELAY is the OpenTelemetry batch processor's export
# interval, honored as the spec says: export quickly in tests.
ENV = {"OTEL_BSP_SCHEDULE_DELAY": "50"}

SPAN_KIND_SERVER = 2
STATUS_ERROR = 2


def new_trace():
    return os.urandom(16).hex()


def comment(trace, flags="01", span=SPAN):
    # As sqlcommenter clients write it: sorted keys, URL-encoded values.
    return f"/*application='api',route='%2Fv1%2Fitems',traceparent='00-{trace}-{span}-{flags}'*/"


class Collector:
    """A fake OTLP/HTTP collector: queues each export request it receives."""

    def __init__(self):
        self.requests = queue.Queue()
        self.status = 200
        self.spans = []
        self.headers = []
        collector = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                headers = {name.lower(): value for name, value in self.headers.items()}
                collector.headers.append(headers)
                collector.requests.put((self.path, headers.get("content-type"), body))
                self.send_response(collector.status)
                self.send_header("Content-Type", "application/x-protobuf")
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def endpoint(self):
        return f"http://127.0.0.1:{self.server.server_port}/v1/traces"

    def request(self, timeout=10):
        path, content_type, body = self.requests.get(timeout=timeout)
        assert path == "/v1/traces", path
        assert content_type == "application/x-protobuf", content_type
        return list(export_spans(body))

    def spans_until(self, trace, timeout=10, count=1):
        """Every span received until `count` in `trace` have arrived."""
        deadline = time.monotonic() + timeout
        while sum(span["trace_id"] == trace for span in self.spans) < count:
            self.spans.extend(self.request(timeout=max(0, deadline - time.monotonic())))
        return self.spans

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture(autouse=True)
def no_inherited_otel(monkeypatch):
    # pgcat inherits the runner's environment, where an OTEL_SERVICE_NAME
    # would change the spans checked here. A test's own go through `env`.
    for name in [name for name in os.environ if name.startswith("OTEL_")]:
        monkeypatch.delenv(name)


# OTLP protobuf, decoded just enough to read spans
# (opentelemetry/proto/collector/trace/v1 and trace/v1).


def varint(data, i):
    value = shift = 0
    while True:
        byte = data[i]
        i += 1
        value |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            return value, i


def fields(data):
    i = 0
    while i < len(data):
        key, i = varint(data, i)
        number, wire = key >> 3, key & 7
        if wire == 0:
            value, i = varint(data, i)
        elif wire == 1:
            value, i = data[i : i + 8], i + 8
        elif wire == 2:
            length, i = varint(data, i)
            value, i = data[i : i + length], i + length
        elif wire == 5:
            value, i = data[i : i + 4], i + 4
        else:
            raise ValueError(f"wire type {wire}")
        yield number, value


def any_value(data):
    for number, value in fields(data):
        if number == 1:
            return value.decode()
        if number == 2:
            return bool(value)
        if number == 3:
            return value - (1 << 64) if value >= 1 << 63 else value
        if number == 4:
            return struct.unpack("<d", value)[0]
    return None


def key_values(messages):
    result = {}
    for message in messages:
        parts = dict(fields(message))
        result[parts[1].decode()] = any_value(parts.get(2, b""))
    return result


def export_spans(request):
    for number, resource_spans in fields(request):
        if number != 1:
            continue
        resource = {}
        scopes = []
        for kind, value in fields(resource_spans):
            if kind == 1:
                resource = key_values(v for n, v in fields(value) if n == 1)
            elif kind == 2:
                scopes.append(value)
        for scope_spans in scopes:
            scope = {}
            for kind, value in fields(scope_spans):
                if kind == 1:
                    scope = {n: v.decode() for n, v in fields(value) if n in (1, 2)}
                elif kind == 2:
                    yield span(value, resource, scope)


def span(data, resource, scope):
    result = {"resource": resource, "scope": scope, "status": 0, "trace_state": "", "attrs": []}
    for number, value in fields(data):
        if number == 1:
            result["trace_id"] = value.hex()
        elif number == 2:
            result["span_id"] = value.hex()
        elif number == 3:
            result["trace_state"] = value.decode()
        elif number == 4:
            result["parent_span_id"] = value.hex()
        elif number == 5:
            result["name"] = value.decode()
        elif number == 6:
            result["kind"] = value
        elif number == 7:
            result["start"] = struct.unpack("<Q", value)[0]
        elif number == 8:
            result["end"] = struct.unpack("<Q", value)[0]
        elif number == 9:
            result["attrs"].append(value)
        elif number == 15:
            result["status"] = dict(fields(value)).get(3, 0)
    result["attributes"] = key_values(result.pop("attrs"))
    return result


def only(spans, trace):
    matching = [span for span in spans if span["trace_id"] == trace]
    assert len(matching) == 1, matching
    return matching[0]
