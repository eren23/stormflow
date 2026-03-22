#!/usr/bin/env python3
"""
StormFlow Stress Test with Terminal Visualizations
===================================================
1200+ jobs across 6 phases with live progress bars,
ASCII charts, latency histograms, and a final dashboard.
No external dependencies — stdlib only.
"""

import json
import math
import os
import shutil
import signal
import statistics
import subprocess
import sys
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
API = "http://127.0.0.1:8080/api/v1"
SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
BINARY = PROJECT_DIR / "stormflow" / "target" / "debug" / "stormflow"
SERVER_PROC = None

# ---------------------------------------------------------------------------
# Colours & drawing
# ---------------------------------------------------------------------------
RST = "\033[0m"
BOLD = "\033[1m"
DIM = "\033[2m"
RED = "\033[31m"
GRN = "\033[32m"
YEL = "\033[33m"
BLU = "\033[34m"
MAG = "\033[35m"
CYN = "\033[36m"
WHT = "\033[37m"
BG_GRN = "\033[42m"
BG_RED = "\033[41m"
BG_BLU = "\033[44m"
BG_YEL = "\033[43m"
BG_MAG = "\033[45m"
BG_CYN = "\033[46m"

SPARKS = "▁▂▃▄▅▆▇█"
HBAR = "█"
HBAR_HALF = "▌"
EMPTY = "░"

def term_width():
    return shutil.get_terminal_size((80, 24)).columns

def clamp(v, lo, hi):
    return max(lo, min(hi, v))

# ---------------------------------------------------------------------------
# Metric store (thread-safe)
# ---------------------------------------------------------------------------
metrics_lock = threading.Lock()
metrics = []          # list of dicts
job_ids = []          # submitted job IDs
health_samples = []   # (timestamp, ok: bool)

def record(phase, op, t_start, t_end, status_code, job_id=None, error=False):
    entry = {
        "phase": phase, "op": op,
        "t_start": t_start, "t_end": t_end,
        "latency_ms": (t_end - t_start) * 1000,
        "status_code": status_code,
        "job_id": job_id, "error": error,
    }
    with metrics_lock:
        metrics.append(entry)
    return entry

# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def api_post(path, body_dict):
    data = json.dumps(body_dict).encode()
    req = Request(f"{API}{path}", data=data, headers={"Content-Type": "application/json"}, method="POST")
    t0 = time.monotonic()
    try:
        with urlopen(req, timeout=10) as resp:
            t1 = time.monotonic()
            return t0, t1, resp.status, json.loads(resp.read())
    except URLError as e:
        t1 = time.monotonic()
        code = getattr(e, "code", 0) if hasattr(e, "code") else 0
        body = {}
        if hasattr(e, "read"):
            try:
                body = json.loads(e.read())
            except Exception:
                pass
        return t0, t1, code, body

def api_get(path):
    req = Request(f"{API}{path}", method="GET")
    t0 = time.monotonic()
    try:
        with urlopen(req, timeout=10) as resp:
            t1 = time.monotonic()
            return t0, t1, resp.status, json.loads(resp.read())
    except URLError as e:
        t1 = time.monotonic()
        code = getattr(e, "code", 0) if hasattr(e, "code") else 0
        body = {}
        if hasattr(e, "read"):
            try:
                body = json.loads(e.read())
            except Exception:
                pass
        return t0, t1, code, body

def api_delete(path):
    req = Request(f"{API}{path}", method="DELETE")
    t0 = time.monotonic()
    try:
        with urlopen(req, timeout=10) as resp:
            t1 = time.monotonic()
            return t0, t1, resp.status, json.loads(resp.read())
    except URLError as e:
        t1 = time.monotonic()
        code = getattr(e, "code", 0) if hasattr(e, "code") else 0
        body = {}
        if hasattr(e, "read"):
            try:
                body = json.loads(e.read())
            except Exception:
                pass
        return t0, t1, code, body

# ---------------------------------------------------------------------------
# Query pool
# ---------------------------------------------------------------------------
QUERY_TEMPLATES = [
    "SELECT {col}, COUNT(*) AS cnt FROM {tbl} GROUP BY {col}",
    "SELECT {col}, SUM(amount) AS total FROM {tbl} GROUP BY {col}",
    "SELECT {col}, AVG(value) AS avg_val FROM {tbl} GROUP BY {col}",
    "SELECT {col}, MAX(score) AS peak FROM {tbl} GROUP BY {col}",
    "SELECT {col}, MIN(price) AS low FROM {tbl} WHERE price > 0 GROUP BY {col}",
    "SELECT {col}, COUNT(DISTINCT user_id) AS uniq FROM {tbl} GROUP BY {col}",
    "SELECT * FROM {tbl} WHERE {col} = 'active'",
    "SELECT {col}, amount FROM {tbl} WHERE amount BETWEEN 100 AND 9999",
]
TABLES = ["events", "orders", "clicks", "sensors", "payments", "users", "logs", "metrics"]
COLUMNS = ["user_id", "region", "category", "device", "status", "country", "endpoint", "host"]
DOMAINS = ["analytics", "billing", "infra", "ml", "audit", "realtime", "batch", "etl"]

def make_query(i):
    tpl = QUERY_TEMPLATES[i % len(QUERY_TEMPLATES)]
    tbl = TABLES[i % len(TABLES)]
    col = COLUMNS[i % len(COLUMNS)]
    return tpl.format(col=col, tbl=tbl)

def make_name(i):
    domain = DOMAINS[i % len(DOMAINS)]
    return f"{domain}-job-{i:04d}"

# ---------------------------------------------------------------------------
# Progress bar
# ---------------------------------------------------------------------------
progress_lock = threading.Lock()
progress_done = 0
progress_total = 0
progress_phase = ""
progress_t0 = 0.0

def progress_reset(phase, total):
    global progress_done, progress_total, progress_phase, progress_t0
    with progress_lock:
        progress_done = 0
        progress_total = total
        progress_phase = phase
        progress_t0 = time.monotonic()

def progress_inc():
    global progress_done
    with progress_lock:
        progress_done += 1

def progress_draw():
    with progress_lock:
        done = progress_done
        total = progress_total
        phase = progress_phase
        t0 = progress_t0
    if total == 0:
        return
    elapsed = max(time.monotonic() - t0, 0.001)
    rate = done / elapsed
    pct = done / total
    w = min(term_width() - 40, 50)
    filled = int(w * pct)
    bar = f"{GRN}{HBAR * filled}{DIM}{EMPTY * (w - filled)}{RST}"
    sys.stderr.write(f"\r  [{bar}] {done:>{len(str(total))}}/{total}  {rate:6.0f} ops/sec  {phase}")
    sys.stderr.flush()

def progress_finish():
    sys.stderr.write("\r" + " " * (term_width() - 1) + "\r")
    sys.stderr.flush()

# ---------------------------------------------------------------------------
# Server management
# ---------------------------------------------------------------------------

def start_server():
    global SERVER_PROC
    if not BINARY.exists():
        print(f"{YEL}Building stormflow-cli...{RST}")
        subprocess.run(["cargo", "build", "-p", "stormflow-cli", "--quiet"],
                       cwd=PROJECT_DIR / "stormflow", check=True)
    SERVER_PROC = subprocess.Popen(
        [str(BINARY), "server", "--http", "127.0.0.1:8080", "--tcp", "127.0.0.1:9090"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    # Wait for health
    for _ in range(30):
        try:
            _, _, code, _ = api_get("/health")
            if code == 200:
                return True
        except Exception:
            pass
        time.sleep(0.1)
    return False

def stop_server():
    global SERVER_PROC
    if SERVER_PROC:
        SERVER_PROC.terminate()
        try:
            SERVER_PROC.wait(timeout=5)
        except subprocess.TimeoutExpired:
            SERVER_PROC.kill()
        SERVER_PROC = None

def cleanup(*_):
    stop_server()
    sys.exit(0)

signal.signal(signal.SIGINT, cleanup)
signal.signal(signal.SIGTERM, cleanup)

# ---------------------------------------------------------------------------
# Health monitor (background thread)
# ---------------------------------------------------------------------------

health_stop = threading.Event()

def health_monitor():
    while not health_stop.is_set():
        try:
            t0, t1, code, _ = api_get("/health")
            health_samples.append((time.time(), code == 200))
        except Exception:
            health_samples.append((time.time(), False))
        health_stop.wait(0.5)

# ---------------------------------------------------------------------------
# Phase runners
# ---------------------------------------------------------------------------

def submit_one(phase, idx):
    name = make_name(idx)
    query = make_query(idx)
    t0, t1, code, body = api_post("/submit", {"name": name, "query": query})
    jid = body.get("job_id", "")
    err = code not in (200, 201, 202)
    record(phase, "submit", t0, t1, code, jid, err)
    if jid:
        with metrics_lock:
            job_ids.append(jid)
    progress_inc()
    return jid

def phase_warmup():
    n = 20
    progress_reset("Warmup", n)
    for i in range(n):
        submit_one("warmup", i)
        progress_draw()
        time.sleep(0.05)
    progress_finish()

def phase_sustained():
    n = 400
    progress_reset("Sustained", n)
    rate = 50  # jobs/sec
    interval = 1.0 / rate
    base_idx = 100
    for i in range(n):
        t_target = progress_t0 + i * interval
        now = time.monotonic()
        if t_target > now:
            time.sleep(t_target - now)
        submit_one("sustained", base_idx + i)
        progress_draw()
    progress_finish()

def phase_burst():
    n = 300
    progress_reset("Burst", n)
    base_idx = 600
    with ThreadPoolExecutor(max_workers=20) as pool:
        futs = [pool.submit(submit_one, "burst", base_idx + i) for i in range(n)]
        for f in as_completed(futs):
            f.result()
            progress_draw()
    progress_finish()

def phase_mixed():
    total_ops = 200
    progress_reset("Mixed ops", total_ops)
    base_idx = 1000
    ops_done = 0

    def do_op(i):
        nonlocal ops_done
        r = i % 5
        if r < 3:
            submit_one("mixed", base_idx + i)
        elif r == 3:
            with metrics_lock:
                jid = job_ids[i % len(job_ids)] if job_ids else None
            if jid:
                t0, t1, code, _ = api_get(f"/jobs/{jid}")
                record("mixed", "inspect", t0, t1, code, jid, code != 200)
        else:
            with metrics_lock:
                jid = job_ids[i % len(job_ids)] if job_ids else None
            if jid:
                t0, t1, code, body = api_delete(f"/jobs/{jid}")
                err = code not in (200, 400)
                record("mixed", "cancel", t0, t1, code, jid, err)
        progress_inc()
        progress_draw()

    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(do_op, i) for i in range(total_ops)]
        for f in as_completed(futs):
            f.result()
    progress_finish()

def phase_spike():
    n = 200
    progress_reset("Spike", n)
    base_idx = 1300
    bursts = [67, 67, 66]
    idx = 0
    for burst_size in bursts:
        with ThreadPoolExecutor(max_workers=15) as pool:
            futs = [pool.submit(submit_one, "spike", base_idx + idx + i) for i in range(burst_size)]
            for f in as_completed(futs):
                f.result()
                progress_draw()
        idx += burst_size
        if idx < n:
            time.sleep(1.0)
    progress_finish()

def phase_drain():
    n = 80
    progress_reset("Drain", n)
    base_idx = 1600
    # Submit
    for i in range(n):
        submit_one("drain", base_idx + i)
        progress_inc()
        progress_draw()
    progress_finish()

    # Cancel all
    with metrics_lock:
        all_ids = list(job_ids)
    print(f"  {DIM}Cancelling {len(all_ids)} jobs...{RST}")
    cancelled = 0
    for jid in all_ids:
        t0, t1, code, _ = api_delete(f"/jobs/{jid}")
        record("drain", "cancel", t0, t1, code, jid, code not in (200, 400))
        cancelled += 1
    print(f"  {DIM}Sent cancel to {cancelled} jobs{RST}")

# ---------------------------------------------------------------------------
# Visualization helpers
# ---------------------------------------------------------------------------

def sparkline(values, width=None):
    if not values:
        return ""
    if width and len(values) > width:
        # Downsample
        factor = len(values) / width
        compressed = []
        for i in range(width):
            start = int(i * factor)
            end = int((i + 1) * factor)
            compressed.append(sum(values[start:end]) / max(1, end - start))
        values = compressed
    mx = max(values) if values else 1
    if mx == 0:
        return SPARKS[0] * len(values)
    return "".join(SPARKS[clamp(int(v / mx * 7), 0, 7)] for v in values)

def hbar_chart(label, value, max_val, width, color=GRN):
    if max_val == 0:
        bar_len = 0
    else:
        bar_len = int(value / max_val * width)
    bar = f"{color}{HBAR * bar_len}{RST}{DIM}{EMPTY * (width - bar_len)}{RST}"
    return f"  {label:>8s}  {bar}  {value:>6}"

def box_draw(title, lines, width=None):
    if width is None:
        width = max(len(l) for l in lines) + 4 if lines else 40
    width = max(width, len(title) + 6)
    out = []
    out.append(f"  {CYN}┌─ {BOLD}{title}{RST}{CYN} " + "─" * (width - len(title) - 4) + "┐" + RST)
    for line in lines:
        padding = width - 2 - len(line)
        out.append(f"  {CYN}│{RST} {line}" + " " * max(0, padding) + f" {CYN}│{RST}")
    out.append(f"  {CYN}└" + "─" * (width) + "┘" + RST)
    return "\n".join(out)

def section(title):
    w = term_width()
    print(f"\n  {BOLD}{CYN}{'━' * 3} {title} {'━' * (w - len(title) - 8)}{RST}\n")

# ---------------------------------------------------------------------------
# Visualization renderers
# ---------------------------------------------------------------------------

def viz_throughput_timeline():
    section("Throughput Timeline (ops/sec per second)")
    if not metrics:
        print("  (no data)")
        return
    t_min = min(m["t_start"] for m in metrics)
    t_max = max(m["t_end"] for m in metrics)
    duration = t_max - t_min
    if duration < 1:
        print("  (too short)")
        return
    buckets = int(math.ceil(duration))
    counts = [0] * buckets
    for m in metrics:
        sec = int(m["t_start"] - t_min)
        if 0 <= sec < buckets:
            counts[sec] += 1
    w = min(term_width() - 20, buckets)
    spark = sparkline(counts, w)
    print(f"  {BOLD}ops/sec{RST}  {spark}")
    peak = max(counts)
    avg = sum(counts) / len(counts)
    print(f"  {DIM}peak={peak}  avg={avg:.0f}  duration={duration:.1f}s  buckets={buckets}{RST}")

def viz_latency_histogram():
    section("Latency Distribution")
    lats = [m["latency_ms"] for m in metrics]
    if not lats:
        print("  (no data)")
        return
    buckets = [
        ("< 1ms", 0, 1),
        ("1-2ms", 1, 2),
        ("2-5ms", 2, 5),
        ("5-10ms", 5, 10),
        ("10-20ms", 10, 20),
        ("20-50ms", 20, 50),
        ("> 50ms", 50, float("inf")),
    ]
    counts = []
    for label, lo, hi in buckets:
        c = sum(1 for l in lats if lo <= l < hi)
        counts.append((label, c))
    mx = max(c for _, c in counts) if counts else 1
    w = min(term_width() - 30, 50)
    colors = [GRN, GRN, YEL, YEL, RED, RED, RED]
    for (label, count), color in zip(counts, colors):
        print(hbar_chart(label, count, mx, w, color))

def viz_latency_percentiles():
    section("Latency Percentiles")
    lats = sorted(m["latency_ms"] for m in metrics)
    if not lats:
        print("  (no data)")
        return
    def pct(p):
        idx = int(len(lats) * p / 100)
        return lats[min(idx, len(lats) - 1)]

    lines = [
        f"{GRN}p50{RST}   {pct(50):8.2f} ms",
        f"{GRN}p90{RST}   {pct(90):8.2f} ms",
        f"{YEL}p95{RST}   {pct(95):8.2f} ms",
        f"{RED}p99{RST}   {pct(99):8.2f} ms",
        f"{RED}max{RST}   {max(lats):8.2f} ms",
        f"{DIM}min{RST}   {min(lats):8.2f} ms",
        f"{DIM}avg{RST}   {statistics.mean(lats):8.2f} ms",
        f"{DIM}std{RST}   {statistics.stdev(lats):8.2f} ms" if len(lats) > 1 else "",
    ]
    print(box_draw("Latency", [l for l in lines if l], 36))

def viz_operations_breakdown():
    section("Operations Breakdown")
    ops = Counter(m["op"] for m in metrics)
    total = sum(ops.values())
    if total == 0:
        print("  (no data)")
        return
    colors = {"submit": GRN, "inspect": BLU, "cancel": RED, "list": YEL, "health": CYN}
    w = min(term_width() - 10, 70)
    bar_parts = []
    for op in ["submit", "inspect", "cancel", "list", "health"]:
        count = ops.get(op, 0)
        if count == 0:
            continue
        seg_len = max(1, int(count / total * w))
        c = colors.get(op, WHT)
        bar_parts.append(f"{c}{HBAR * seg_len}{RST}")
    print(f"  {''.join(bar_parts)}")
    print()
    for op in ["submit", "inspect", "cancel", "list", "health"]:
        count = ops.get(op, 0)
        if count == 0:
            continue
        c = colors.get(op, WHT)
        pct = count / total * 100
        print(f"  {c}{HBAR}{HBAR}{RST} {op:<10s} {count:>6d}  ({pct:5.1f}%)")

def viz_phase_table():
    section("Per-Phase Summary")
    phases = ["warmup", "sustained", "burst", "mixed", "spike", "drain"]
    phase_colors = {
        "warmup": DIM, "sustained": GRN, "burst": MAG,
        "mixed": BLU, "spike": YEL, "drain": RED,
    }

    hdr = f"  {BOLD}{'PHASE':<12s} {'OPS':>6s} {'SUBMIT':>7s} {'THR/s':>7s} {'p50ms':>7s} {'p99ms':>7s} {'ERRORS':>7s}{RST}"
    sep = f"  {'─' * 12} {'─' * 6} {'─' * 7} {'─' * 7} {'─' * 7} {'─' * 7} {'─' * 7}"
    print(hdr)
    print(sep)

    for phase in phases:
        entries = [m for m in metrics if m["phase"] == phase]
        if not entries:
            continue
        submits = sum(1 for m in entries if m["op"] == "submit")
        lats = sorted(m["latency_ms"] for m in entries)
        t_min = min(m["t_start"] for m in entries)
        t_max = max(m["t_end"] for m in entries)
        dur = max(t_max - t_min, 0.001)
        thr = len(entries) / dur
        p50 = lats[len(lats) // 2] if lats else 0
        p99 = lats[int(len(lats) * 0.99)] if lats else 0
        errs = sum(1 for m in entries if m["error"])
        c = phase_colors.get(phase, "")
        err_str = f"{RED}{errs}{RST}" if errs > 0 else f"{GRN}{errs}{RST}"
        print(f"  {c}{phase:<12s}{RST} {len(entries):>6d} {submits:>7d} {thr:>7.0f} {p50:>7.2f} {p99:>7.2f} {err_str:>17s}")

def viz_error_timeline():
    section("Error Rate Timeline")
    if not metrics:
        print("  (no data)")
        return
    t_min = min(m["t_start"] for m in metrics)
    t_max = max(m["t_end"] for m in metrics)
    duration = t_max - t_min
    if duration < 1:
        print("  (too short)")
        return
    buckets = int(math.ceil(duration))
    err_counts = [0] * buckets
    for m in metrics:
        if m["error"]:
            sec = int(m["t_start"] - t_min)
            if 0 <= sec < buckets:
                err_counts[sec] += 1
    total_errors = sum(err_counts)
    if total_errors == 0:
        print(f"  {GRN}No errors across {len(metrics)} operations{RST}  ✓")
        return
    w = min(term_width() - 20, buckets)
    spark = sparkline(err_counts, w)
    print(f"  {RED}errors{RST}   {spark}")
    print(f"  {DIM}total={total_errors}  peak={max(err_counts)}/sec{RST}")

def viz_health_pulse():
    section("Server Health Pulse")
    if not health_samples:
        print("  (no samples)")
        return
    w = min(term_width() - 20, len(health_samples))
    # Downsample if needed
    samples = health_samples
    if len(samples) > w:
        factor = len(samples) / w
        compressed = []
        for i in range(w):
            start = int(i * factor)
            end = int((i + 1) * factor)
            ok = all(s[1] for s in samples[start:end])
            compressed.append(ok)
        samples_bool = compressed
    else:
        samples_bool = [s[1] for s in samples]
    pulse = ""
    for ok in samples_bool:
        if ok:
            pulse += f"{GRN}█{RST}"
        else:
            pulse += f"{RED}█{RST}"
    up = sum(1 for b in samples_bool if b)
    total = len(samples_bool)
    pct = up / total * 100 if total else 0
    print(f"  {pulse}")
    print(f"  {DIM}{up}/{total} healthy ({pct:.0f}% uptime){RST}")

def viz_job_lifecycle():
    section("Job Lifecycle")
    # Show how many jobs were in each state at the end
    t0, t1, code, body = api_get("/jobs")
    jobs = body.get("jobs", [])
    states = Counter(j.get("status", "unknown") for j in jobs)
    total = len(jobs)
    if total == 0:
        print("  (no jobs)")
        return
    state_colors = {
        "completed": GRN, "running": BLU, "pending": YEL,
        "cancelled": RED, "failed": RED, "unknown": DIM,
    }
    w = min(term_width() - 10, 60)
    # Stacked bar
    bar_parts = []
    for state in ["completed", "running", "pending", "cancelled", "failed"]:
        count = states.get(state, 0)
        if count == 0:
            continue
        seg = max(1, int(count / total * w))
        c = state_colors.get(state, WHT)
        bar_parts.append(f"{c}{HBAR * seg}{RST}")
    print(f"  {''.join(bar_parts)}")
    print()
    for state in ["completed", "running", "pending", "cancelled", "failed"]:
        count = states.get(state, 0)
        if count == 0:
            continue
        c = state_colors.get(state, WHT)
        pct = count / total * 100
        print(f"  {c}{HBAR}{HBAR}{RST} {state:<12s} {count:>6d}  ({pct:5.1f}%)")
    print(f"\n  {DIM}Total: {total} jobs tracked by server{RST}")

def viz_final_dashboard():
    w = term_width()
    print()
    print(f"  {BOLD}{CYN}{'━' * (w - 4)}{RST}")
    print(f"  {BOLD}{CYN}  STORMFLOW STRESS TEST — FINAL REPORT{RST}")
    print(f"  {BOLD}{CYN}{'━' * (w - 4)}{RST}")
    print()

    total_ops = len(metrics)
    total_errors = sum(1 for m in metrics if m["error"])
    submits = sum(1 for m in metrics if m["op"] == "submit")
    lats = sorted(m["latency_ms"] for m in metrics) if metrics else [0]
    t_min = min(m["t_start"] for m in metrics) if metrics else 0
    t_max = max(m["t_end"] for m in metrics) if metrics else 0
    duration = max(t_max - t_min, 0.001)
    overall_thr = total_ops / duration

    def pct(p):
        idx = int(len(lats) * p / 100)
        return lats[min(idx, len(lats) - 1)]

    lines = [
        f"{BOLD}Total operations{RST}     {total_ops:>8,d}",
        f"{BOLD}  Submissions{RST}        {submits:>8,d}",
        f"{BOLD}  Errors{RST}             {RED if total_errors else GRN}{total_errors:>8,d}{RST}",
        f"{BOLD}Duration{RST}             {duration:>7.1f}s",
        f"{BOLD}Throughput{RST}           {overall_thr:>7.0f} ops/sec",
        "",
        f"{BOLD}Latency{RST}",
        f"  p50                {pct(50):>7.2f} ms",
        f"  p95                {pct(95):>7.2f} ms",
        f"  p99                {pct(99):>7.2f} ms",
        f"  max                {max(lats):>7.2f} ms",
        "",
        f"{BOLD}Server health{RST}        {GRN}{'OK' if all(s[1] for s in health_samples) else f'{RED}DEGRADED'}{RST}",
    ]
    print(box_draw("Summary", lines, 46))

    # Verdict
    print()
    if total_errors == 0:
        print(f"  {BG_GRN}{BOLD} PASS {RST}  All {total_ops:,d} operations completed without errors")
    else:
        err_rate = total_errors / total_ops * 100
        print(f"  {BG_RED}{BOLD} WARN {RST}  {total_errors} errors out of {total_ops:,d} ops ({err_rate:.1f}% error rate)")
    print()

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    w = term_width()
    print()
    print(f"  {BOLD}{MAG}╔{'═' * (w - 6)}╗{RST}")
    print(f"  {BOLD}{MAG}║{RST}  {BOLD}StormFlow Stress Test{RST} — 1200+ jobs, 6 phases, full metrics{' ' * max(0, w - 66)}{BOLD}{MAG}║{RST}")
    print(f"  {BOLD}{MAG}╚{'═' * (w - 6)}╝{RST}")
    print()

    # Start server
    print(f"  {CYN}Starting server...{RST}", end="", flush=True)
    if not start_server():
        print(f" {RED}FAILED{RST}")
        sys.exit(1)
    print(f" {GRN}OK{RST} (pid {SERVER_PROC.pid})")

    # Start health monitor
    ht = threading.Thread(target=health_monitor, daemon=True)
    ht.start()

    try:
        # Phase 1
        section("Phase 1: Warmup (20 jobs, sequential)")
        phase_warmup()
        print(f"  {GRN}Done{RST} — {len(job_ids)} jobs submitted")

        # Phase 2
        section("Phase 2: Sustained Load (400 jobs @ 50/sec)")
        phase_sustained()
        print(f"  {GRN}Done{RST} — {len(job_ids)} total jobs")

        # Phase 3
        section("Phase 3: Burst (300 jobs, 20 threads)")
        phase_burst()
        print(f"  {GRN}Done{RST} — {len(job_ids)} total jobs")

        # Phase 4
        section("Phase 4: Mixed Operations (200 ops: submit+inspect+cancel)")
        phase_mixed()
        print(f"  {GRN}Done{RST} — {len(metrics)} total ops")

        # Phase 5
        section("Phase 5: Spike Test (3 bursts of ~67)")
        phase_spike()
        print(f"  {GRN}Done{RST} — {len(job_ids)} total jobs")

        # Phase 6
        section("Phase 6: Final Burst + Drain (80 submit, cancel all)")
        phase_drain()
        print(f"  {GRN}Done{RST} — {len(metrics)} total ops")

    finally:
        health_stop.set()
        ht.join(timeout=2)

    # -----------------------------------------------------------------------
    # Visualizations
    # -----------------------------------------------------------------------
    print(f"\n  {BOLD}Generating visualizations...{RST}\n")
    time.sleep(0.3)

    viz_throughput_timeline()
    viz_latency_histogram()
    viz_latency_percentiles()
    viz_operations_breakdown()
    viz_phase_table()
    viz_error_timeline()
    viz_health_pulse()
    viz_job_lifecycle()
    viz_final_dashboard()

    # Cleanup
    stop_server()
    print(f"  {DIM}Server stopped{RST}")

if __name__ == "__main__":
    main()
