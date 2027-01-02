"""Breaks sampled traces of a run into the segments of the payment path, per ramp step.

  python load-test/traces.py <run-dir> <step> [<step> ...]

Reads the traces from Tempo (http://localhost:3200) inside the time window of each step of a
ramping run and prints the median of every segment over the traces that reached the decision:
  post          duration of the POST /payments server span
  to_outbox     from the end of the POST to the start of the outbox publish (relay polling)
  send          duration of the Kafka send of payments.created.v1
  to_risk       from the end of that send to the start of the risk-service consumer span
  risk          duration of the risk-service consumer span
  to_decision   from the end of the decision send to the start of the payment-api consumer span
  decision      duration of the payment-api consumer span (transaction and commit)
  total         from the start of the POST to the end of the payment-api consumer span
"""

import json
import statistics
import sys
import urllib.parse
import urllib.request
from pathlib import Path

TEMPO = "http://localhost:3200"
QUERY = '{ resource.service.name = "payment-api" && name = "http post /payments" }'


def get(path, **params):
    with urllib.request.urlopen(f"{TEMPO}{path}?{urllib.parse.urlencode(params)}", timeout=30) as response:
        return json.load(response)


def spans(trace_id):
    trace = get(f"/api/v2/traces/{trace_id}")["trace"]
    result = []
    for resource in trace["resourceSpans"]:
        service = next(a["value"]["stringValue"] for a in resource["resource"]["attributes"]
                       if a["key"] == "service.name")
        for scope in resource["scopeSpans"]:
            for span in scope["spans"]:
                result.append((service, span["name"], int(span["startTimeUnixNano"]) / 1e6,
                               int(span["endTimeUnixNano"]) / 1e6))
    return result


def find(all_spans, service, name):
    matches = [s for s in all_spans if s[0] == service and s[1] == name]
    return min(matches, key=lambda s: s[2]) if matches else None


def segments(all_spans):
    post = find(all_spans, "payment-api", "http post /payments")
    outbox = find(all_spans, "payment-api", "outbox publish")
    send = find(all_spans, "payment-api", "payments.created.v1 send")
    risk = find(all_spans, "risk-service", "payments.created.v1 process")
    risk_send = find(all_spans, "risk-service", "risk.decisions.v1 send")
    decision = find(all_spans, "payment-api", "risk.decisions.v1 process")
    if None in (post, outbox, send, risk, risk_send, decision):
        return None
    return {
        "post": post[3] - post[2],
        "to_outbox": outbox[2] - post[3],
        "send": send[3] - send[2],
        "to_risk": risk[2] - send[3],
        "risk": risk[3] - risk[2],
        "to_decision": decision[2] - risk_send[3],
        "decision": decision[3] - decision[2],
        "total": decision[3] - post[2],
    }


def main():
    run = Path(sys.argv[1])
    steps = [int(s) for s in sys.argv[2:]]
    config = dict(l.split(": ", 1) for l in (run / "config.txt").read_text(encoding="utf-8").splitlines() if ": " in l)
    timing = dict(l.split(": ", 1) for l in (run / "timing.txt").read_text(encoding="utf-8").splitlines() if ": " in l)
    start = int(timing["measured_start_ms"]) // 1000
    first, step_rate = float(config["k6_START_RATE"]), float(config["k6_STEP_RATE"])
    length = int(config.get("k6_STEP_SECONDS", 60))
    names = ["post", "to_outbox", "send", "to_risk", "risk", "to_decision", "decision", "total"]
    print(f"{run.name}: median ms per segment (traces that reached the decision)")
    print(f"{'req/s':>6} {'traces':>6} " + " ".join(f"{n:>11}" for n in names))
    for step in steps:
        begin = start + int((step - first) / step_rate) * length
        found = get("/api/search", q=QUERY, start=begin, end=begin + length, limit=200).get("traces", [])
        rows = [r for r in (segments(spans(t["traceID"])) for t in found) if r]
        if not rows:
            print(f"{step:>6} {0:>6}")
            continue
        print(f"{step:>6} {len(rows):>6} " + " ".join(f"{statistics.median(r[n] for r in rows):>11.0f}" for n in names))


if __name__ == "__main__":
    main()
