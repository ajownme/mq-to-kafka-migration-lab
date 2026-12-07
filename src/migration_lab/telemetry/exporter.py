"""Prometheus exporter for the lab's telemetry (P3). No dependencies, read-only.

Every service already writes its signals to /telemetry/<component>.jsonl every 10 s; the incident
recorder reads the same files. This exporter serves the latest line of each file in the
Prometheus text format, so dashboards and the dataset come from one source of truth:

    lab_<signal>{component="modern"} 42.0
    lab_fact{component="modern",key="dlq_error_class",value="schema_validation"} 1
    lab_telemetry_age_seconds{component="modern"} 3.2       # how old the latest line is

    python -m migration_lab.telemetry.exporter [--dir /telemetry] [--port 9108]
"""
from __future__ import annotations

import argparse
import json
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

TAIL_BYTES = 16384


def last_line(path: Path) -> dict | None:
    """The last complete JSON line of a file, reading only its tail."""
    try:
        with path.open("rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - TAIL_BYTES))
            lines = f.read().splitlines()
    except OSError:
        return None
    for raw in reversed(lines):
        try:
            return json.loads(raw)
        except ValueError:
            continue                    # a line still being written, or a cut first line
    return None


def _name(s: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_]", "_", s)


def _label(v) -> str:
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")[:120]


def render(lines: dict[str, dict], now: float) -> str:
    """Prometheus text format for {component: latest telemetry line}."""
    gauges: dict[str, list[str]] = {}
    facts, ages = [], []
    for component, line in sorted(lines.items()):
        c = _label(line.get("component", component))
        for sig, v in sorted((line.get("signals") or {}).items()):
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                continue
            gauges.setdefault(f"lab_{_name(sig)}", []).append(f'{{component="{c}"}} {float(v)}')
        for key, v in sorted((line.get("facts") or {}).items()):
            facts.append(f'lab_fact{{component="{c}",key="{_label(key)}",value="{_label(v)}"}} 1')
        if isinstance(line.get("ts"), (int, float)):
            ages.append(f'lab_telemetry_age_seconds{{component="{c}"}} {now - line["ts"]:.1f}')
    out = []
    for metric, samples in sorted(gauges.items()):
        out += [f"# TYPE {metric} gauge"] + [metric + s for s in samples]
    if facts:
        out += ["# TYPE lab_fact gauge"] + facts
    if ages:
        out += ["# TYPE lab_telemetry_age_seconds gauge"] + ages
    return "\n".join(out) + "\n"


def collect(directory: Path) -> dict[str, dict]:
    out = {}
    for p in sorted(directory.glob("*.jsonl")):
        if (line := last_line(p)) is not None:
            out[p.stem] = line
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="/telemetry")
    ap.add_argument("--port", type=int, default=9108)
    a = ap.parse_args()
    directory = Path(a.dir)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            body = render(collect(directory), time.time()).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):   # one line per scrape every 10 s is noise
            pass

    print(f"exporter: {directory}/*.jsonl on :{a.port}/metrics", flush=True)
    ThreadingHTTPServer(("", a.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
