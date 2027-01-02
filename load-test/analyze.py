"""Recomputes the results of load-test runs from their raw files.

  python load-test/analyze.py run <run-dir>        writes <run-dir>/summary.json and prints it
  python load-test/analyze.py report <session-dir> prints the markdown tables for every run

Buckets are 5 seconds long, counted from the start of the measured k6 run. A request belongs to
the bucket in which k6 recorded its sample; a payment belongs to the bucket of its created_at.
The decision time ends at the commit of the decision (pg_xact_commit_timestamp), not at the
application clock before the commit, so batching commits cannot hide the wait for the disk.

Degradation is defined before measuring: for 30 seconds in a row (6 buckets), any of
  - p95 of POST /payments above 500 ms,
  - more than 1% of requests with 5xx or without a response (timeout or connection error),
  - p95 of the time from creation to the decision above 5 s.
For the decision p95, a payment that expired or was still PENDING after the drain counts as
slower than any limit: it was not decided, so leaving it out would make the queue look faster.
"""

import csv
import gzip
import json
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path

BUCKET_MS = 5000
WINDOW_BUCKETS = 6
POST_P95_LIMIT_MS = 500
FAILURE_LIMIT = 0.01
DECISION_P95_LIMIT_MS = 5000


def percentile(values, p):
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(p / 100 * len(ordered)))
    return ordered[rank - 1]


def read_keyed(path):
    result = {}
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        if ": " in line:
            key, value = line.split(": ", 1)
            result[key.strip()] = value.strip()
    return result


def read_k6(run):
    requests, dropped = [], []
    with gzip.open(run / "k6-samples.csv.gz", "rt", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            name = row["metric_name"]
            if name == "http_req_duration":
                requests.append((int(row["timestamp"]), row["status"], float(row["metric_value"]),
                                 row.get("error_code", "")))
            elif name == "dropped_iterations":
                dropped.append((int(row["timestamp"]), float(row["metric_value"])))
    return requests, dropped


def read_payments(run):
    with gzip.open(run / "db-payments.csv.gz", "rt", encoding="utf-8", newline="") as f:
        return [(int(r["created_ms"]), r["status"], int(r["decided_ms"]) if r["decided_ms"] else None)
                for r in csv.DictReader(f)]


def failed(status):
    return status == "0" or status.startswith("5")


def target_rate(config, offset_s):
    scenario = config["scenario"]
    if scenario == "ramping":
        start, step, length = (float(config["k6_START_RATE"]), float(config["k6_STEP_RATE"]),
                               float(config.get("k6_STEP_SECONDS", 60)))
        steps = int(config["k6_STEPS"])
        return start + min(int(offset_s // length), steps - 1) * step
    return float(config["k6_RATE"])


def analyze_run(run):
    run = Path(run)
    config = read_keyed(run / "config.txt")
    timing = read_keyed(run / "timing.txt")
    start_ms, end_ms = int(timing["measured_start_ms"]), int(timing["measured_end_ms"])
    requests, dropped = read_k6(run)
    payments = read_payments(run)
    origin = int(min((r[0] - r[2] for r in requests), default=start_ms))

    buckets = defaultdict(lambda: {"requests": 0, "failures": 0, "durations": [], "dropped": 0.0,
                                   "created": 0, "decision_ms": [], "expired": 0, "pending": 0})
    statuses = defaultdict(int)
    for timestamp, status, duration, error_code in requests:
        b = buckets[(timestamp - origin) // BUCKET_MS]
        b["requests"] += 1
        b["durations"].append(duration)
        statuses[status if status != "0" else f"0 (error {error_code or 'unknown'})"] += 1
        if failed(status):
            b["failures"] += 1
    for timestamp, value in dropped:
        buckets[(timestamp - origin) // BUCKET_MS]["dropped"] += value
    final = defaultdict(int)
    decided_only = []
    for created, status, decided in payments:
        final[status] += 1
        if created < origin - BUCKET_MS:
            continue
        b = buckets[(created - origin) // BUCKET_MS]
        b["created"] += 1
        if status in ("APPROVED", "DECLINED") and decided is not None:
            b["decision_ms"].append(decided - created)
            decided_only.append(decided - created)
        elif status == "EXPIRED":
            b["expired"] += 1
            b["decision_ms"].append(math.inf)
        else:
            b["pending"] += 1
            b["decision_ms"].append(math.inf)

    measured_buckets = [i for i in sorted(buckets) if 0 <= i < math.ceil((end_ms - origin) / BUCKET_MS)]
    rows = []
    for i in measured_buckets:
        b = buckets[i]
        post_p95 = percentile(b["durations"], 95)
        failure_rate = b["failures"] / b["requests"] if b["requests"] else 0.0
        decision_p95 = percentile(b["decision_ms"], 95)
        reasons = []
        if post_p95 is not None and post_p95 > POST_P95_LIMIT_MS:
            reasons.append("post_p95")
        if failure_rate > FAILURE_LIMIT:
            reasons.append("failures")
        if decision_p95 is not None and decision_p95 > DECISION_P95_LIMIT_MS:
            reasons.append("decision_p95")
        rows.append({
            "offset_s": i * BUCKET_MS / 1000,
            "target_rate": target_rate(config, i * BUCKET_MS / 1000),
            "achieved_rate": b["requests"] / (BUCKET_MS / 1000),
            "post_p95_ms": post_p95,
            "failure_rate": failure_rate,
            "decision_p95_ms": None if decision_p95 is None else (
                "inf" if math.isinf(decision_p95) else decision_p95),
            "expired": b["expired"],
            "pending_after_drain": b["pending"],
            "dropped_iterations": b["dropped"],
            "violates": reasons,
        })

    first_by_criterion = {}
    for criterion in ("post_p95", "failures", "decision_p95"):
        run_length = 0
        for index, row in enumerate(rows):
            run_length = run_length + 1 if criterion in row["violates"] else 0
            if run_length == WINDOW_BUCKETS:
                first_by_criterion[criterion] = rows[index - WINDOW_BUCKETS + 1]["target_rate"]
                break

    degradation = None
    streak = 0
    for index, row in enumerate(rows):
        streak = streak + 1 if row["violates"] else 0
        if streak == WINDOW_BUCKETS:
            first = rows[index - WINDOW_BUCKETS + 1]
            window = rows[index - WINDOW_BUCKETS + 1:index + 1]
            degradation = {
                "offset_s": first["offset_s"],
                "target_rate": first["target_rate"],
                "criteria": sorted({reason for r in window for reason in r["violates"]}),
            }
            break

    dropped_total = sum(r["dropped_iterations"] for r in rows)
    dropped_before = sum(r["dropped_iterations"] for r in rows
                         if degradation is None or r["offset_s"] < degradation["offset_s"])
    durations = [r[2] for r in requests]
    summary = {
        "run": run.name,
        "scenario": config["scenario"],
        "variant": config["variant"],
        "git_commit": config.get("git_commit"),
        "requests": len(requests),
        "measured_seconds": (end_ms - origin) / 1000,
        "achieved_rate": len(requests) / ((end_ms - origin) / 1000),
        "statuses": dict(sorted(statuses.items())),
        "failure_rate": sum(1 for r in requests if failed(r[1])) / len(requests) if requests else None,
        "post_ms": {"p50": percentile(durations, 50), "p95": percentile(durations, 95),
                    "p99": percentile(durations, 99), "max": max(durations, default=None)},
        "decision_ms_decided_only": {"p50": percentile(decided_only, 50), "p95": percentile(decided_only, 95),
                                     "p99": percentile(decided_only, 99), "max": max(decided_only, default=None)},
        "final_status_counts": dict(sorted(final.items())),
        "dropped_iterations": dropped_total,
        "dropped_iterations_before_degradation": dropped_before,
        "degradation": degradation,
        "first_sustained_violation_by_criterion": first_by_criterion,
        "valid_as_system_limit": dropped_before == 0,
        "drain_seconds": timing.get("drain_seconds"),
        "k6_exit_code": timing.get("k6_exit_code"),
        "buckets": rows,
    }
    summary["decisions_per_commit"] = decisions_per_commit(run)
    summary["steps"] = steps(config, rows_by_step(buckets, origin, config, end_ms)) if config["scenario"] == "ramping" else None
    memory = run / "memory.csv"
    if memory.exists():
        samples = [r for r in csv.DictReader(memory.open(encoding="utf-8-sig")) if r.get("free_ram_mb")]
        if samples:
            summary["min_free_ram_mb"] = min(int(float(r["free_ram_mb"])) for r in samples)
            summary["max_vmmem_mb"] = max(int(float(r["vmmem_mb"] or 0)) for r in samples)
            summary["max_java_mb"] = max(int(float(r["java_mb"] or 0)) for r in samples)
    same_key = same_key_outcomes(run)
    if same_key is not None:
        summary["same_key_outcomes"] = same_key
        summary["idempotency"] = (run / "db-idempotency.csv").read_text(encoding="utf-8").strip()
    (run / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def decisions_per_commit(run):
    def values(name):
        path = run / "prometheus" / f"{name}.json"
        if not path.exists():
            return []
        result = json.loads(path.read_text(encoding="utf-8"))["data"]["result"]
        return [float(v) for r in result for _, v in r["values"] if v != "NaN"]
    sums, counts, maxima = values("decisions_per_commit_sum"), values("decisions_per_commit_count"), values("decisions_per_commit_max")
    if not sums or not counts or counts[-1] == counts[0]:
        return None
    return {"commits": counts[-1] - counts[0], "mean": (sums[-1] - sums[0]) / (counts[-1] - counts[0]),
            "max": max(maxima) if maxima else None}


def rows_by_step(buckets, origin, config, end_ms):
    length_ms = int(float(config.get("k6_STEP_SECONDS", 60)) * 1000)
    grouped = defaultdict(lambda: {"durations": [], "decision_ms": []})
    for index, b in buckets.items():
        offset = index * BUCKET_MS
        if offset < 0 or origin + offset >= end_ms:
            continue
        step = grouped[offset // length_ms]
        step["durations"].extend(b["durations"])
        step["decision_ms"].extend(b["decision_ms"])
    return grouped


def steps(config, grouped):
    start, step_rate = float(config["k6_START_RATE"]), float(config["k6_STEP_RATE"])
    result = []
    for step in sorted(grouped):
        g = grouped[step]
        decision = [d for d in g["decision_ms"] if not math.isinf(d)]
        result.append({
            "target_rate": start + step * step_rate,
            "post_p95_ms": percentile(g["durations"], 95),
            "decision_p50_ms": percentile(decision, 50),
            "decision_p95_ms": None if not g["decision_ms"] else (
                "inf" if math.isinf(percentile(g["decision_ms"], 95)) else percentile(g["decision_ms"], 95)),
        })
    return result


def same_key_outcomes(run):
    path = run / "k6-summary.json"
    if not path.exists():
        return None
    metrics = json.loads(path.read_text(encoding="utf-8")).get("metrics", {})
    outcomes = {name.split("outcome:")[1].rstrip("}"): int(values.get("count", 0))
                for name, values in metrics.items() if name.startswith("same_key_outcomes{outcome:")}
    return outcomes or None


def fmt(value, digits=0):
    if value is None:
        return "-"
    if isinstance(value, str):
        return value
    return f"{value:.{digits}f}"


def first(summary, criterion):
    value = summary.get("first_sustained_violation_by_criterion", {}).get(criterion)
    return "-" if value is None else f"{fmt(value)}/s"


def spread(values, digits=0):
    values = [v for v in values if v is not None]
    if not values:
        return "-"
    return f"{fmt(statistics.median(values), digits)} ({fmt(min(values), digits)} a {fmt(max(values), digits)})"


def report(session):
    session = Path(session)
    summaries = []
    for run in sorted(p for p in session.iterdir() if (p / "timing.txt").exists()):
        summaries.append(analyze_run(run))
    groups = defaultdict(list)
    for s in summaries:
        groups[(s["scenario"], s["variant"])].append(s)

    print("| Rodada | Cenário | Versão | Req. | Taxa obtida/s | p50 POST | p95 POST | p99 POST | Falhas | "
          "p95 decisão (só decididos) | EXPIRED | dropped | Degradou em | Critério | 1º estouro: POST / falhas / decisão | "
          "Vale como limite | RAM livre mín. |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for s in summaries:
        d = s["degradation"]
        print(f"| {s['run']} | {s['scenario']} | {s['variant']} | {s['requests']} | {fmt(s['achieved_rate'], 1)} | "
              f"{fmt(s['post_ms']['p50'])} ms | {fmt(s['post_ms']['p95'])} ms | {fmt(s['post_ms']['p99'])} ms | "
              f"{fmt(100 * s['failure_rate'], 2)}% | {fmt(s['decision_ms_decided_only']['p95'])} ms | "
              f"{s['final_status_counts'].get('EXPIRED', 0)} | {fmt(s['dropped_iterations'])} | "
              f"{'-' if d is None else fmt(d['target_rate']) + '/s'} | {'-' if d is None else ', '.join(d['criteria'])} | "
              f"{first(s, 'post_p95')} / {first(s, 'failures')} / {first(s, 'decision_p95')} | "
              f"{'sim' if s['valid_as_system_limit'] else 'não'} | {s.get('min_free_ram_mb', '-')} MB |")
    print()
    print("| Cenário | Versão | Rodadas | Degradou em (req/s alvo) | p95 POST | p99 POST | Falhas | p95 decisão |")
    print("|---|---|---|---|---|---|---|---|")
    for (scenario, variant), runs in sorted(groups.items()):
        degradations = [r["degradation"]["target_rate"] for r in runs if r["degradation"]]
        print(f"| {scenario} | {variant} | {len(runs)} | "
              f"{spread(degradations) if degradations else 'não degradou'}"
              f"{'' if len(degradations) in (0, len(runs)) else f' em {len(degradations)} de {len(runs)}'} | "
              f"{spread([r['post_ms']['p95'] for r in runs])} ms | {spread([r['post_ms']['p99'] for r in runs])} ms | "
              f"{spread([100 * r['failure_rate'] for r in runs], 2)}% | "
              f"{spread([r['decision_ms_decided_only']['p95'] for r in runs])} ms |")
    compare(groups)
    low_load(summaries)
    same_key = [s for s in summaries if "same_key_outcomes" in s]
    if same_key:
        print()
        print("| Rodada | Versão | created | replayed | 409 | 422 | 5xx | timeout | conexão | outro | chaves / pagamentos / sem resposta |")
        print("|---|---|---|---|---|---|---|---|---|---|---|")
        for s in same_key:
            o = s["same_key_outcomes"]
            print(f"| {s['run']} | {s['variant']} | {o.get('created', 0)} | {o.get('replayed', 0)} | "
                  f"{o.get('conflict_409', 0)} | {o.get('mismatch_422', 0)} | {o.get('server_error', 0)} | "
                  f"{o.get('timeout', 0)} | {o.get('connection_error', 0)} | {o.get('other', 0)} | "
                  f"{s['idempotency'].replace(',', ' / ')} |")


def verdict(before, after, lower_is_better=True):
    before, after = [v for v in before if v is not None], [v for v in after if v is not None]
    if not before or not after:
        return "sem dados"
    if max(after) < min(before):
        return "melhora" if lower_is_better else "piora"
    if min(after) > max(before):
        return "piora" if lower_is_better else "melhora"
    return "dentro da variação"


def compare(groups):
    variants = sorted({variant for _, variant in groups})
    if "baseline" not in variants or len(variants) < 2:
        return
    print()
    print("Comparação: só é melhora ou piora quando as faixas (mín. a máx.) das rodadas não se sobrepõem.")
    print()
    print("| Cenário | Métrica | baseline | mudança | Veredito |")
    print("|---|---|---|---|---|")
    for scenario in sorted({s for s, _ in groups}):
        base = groups.get((scenario, "baseline"), [])
        for variant in [v for v in variants if v != "baseline"]:
            other = groups.get((scenario, variant), [])
            if not base or not other:
                continue
            metrics = [
                ("p95 POST (ms)", lambda r: r["post_ms"]["p95"], True),
                ("p95 decisão, só decididos (ms)", lambda r: r["decision_ms_decided_only"]["p95"], True),
                ("falhas (%)", lambda r: 100 * r["failure_rate"], True),
                ("EXPIRED", lambda r: r["final_status_counts"].get("EXPIRED", 0), True),
            ]
            if scenario == "ramping":
                metrics.insert(0, ("degradou em (req/s)", lambda r: r["degradation"]["target_rate"] if r["degradation"] else None, False))
                metrics.insert(1, ("1º estouro da decisão (req/s)", lambda r: r["first_sustained_violation_by_criterion"].get("decision_p95"), False))
            for name, get, lower in metrics:
                b, o = [get(r) for r in base], [get(r) for r in other]
                print(f"| {scenario} ({variant}) | {name} | {spread(b)} | {spread(o)} | {verdict(b, o, lower)} |")


def low_load(summaries):
    ramps = [s for s in summaries if s.get("steps")]
    if not ramps:
        return
    print()
    print("Carga baixa na carga crescente (mediana das rodadas; mín. a máx.):")
    print()
    print("| req/s | Versão | p95 POST | p50 decisão | p95 decisão |")
    print("|---|---|---|---|---|")
    for rate in (1, 2, 3, 4, 5, 6):
        for variant in sorted({s["variant"] for s in ramps}):
            rows = [st for s in ramps if s["variant"] == variant for st in s["steps"] if st["target_rate"] == rate]
            numeric = lambda key: [r[key] for r in rows if isinstance(r[key], (int, float))]
            print(f"| {rate} | {variant} | {spread(numeric('post_p95_ms'))} ms | {spread(numeric('decision_p50_ms'))} ms | "
                  f"{spread(numeric('decision_p95_ms'))} ms |")


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ("run", "report"):
        print(__doc__)
        sys.exit(2)
    if sys.argv[1] == "run":
        summary = analyze_run(sys.argv[2])
        printable = {k: v for k, v in summary.items() if k != "buckets"}
        print(json.dumps(printable, indent=2))
    else:
        report(sys.argv[2])


if __name__ == "__main__":
    main()
