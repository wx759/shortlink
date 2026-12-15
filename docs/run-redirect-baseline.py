"""Run one local k6 stage and record HTTP, RabbitMQ, and MySQL results."""

import argparse
import base64
import json
import os
import subprocess
import threading
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "docs" / "performance-results"
RABBIT_API = "http://127.0.0.1:15672/api/queues/" + quote(os.getenv("PERF_RABBIT_VHOST", "/"), safe="")


def queue_snapshot():
    user = os.getenv("PERF_RABBIT_USER", "guest")
    password = os.getenv("PERF_RABBIT_PASSWORD", "guest")
    credentials = base64.b64encode(f"{user}:{password}".encode()).decode()
    request = Request(RABBIT_API, headers={"Authorization": f"Basic {credentials}"})
    with urlopen(request, timeout=3) as response:
        queues = json.load(response)
    names = {
        "shortlink.stats.queue": "main",
        "shortlink.stats.retry.queue": "retry",
        "shortlink.stats.dlq": "dead",
    }
    result = {"at": datetime.now().astimezone().isoformat()}
    for queue in queues:
        name = names.get(queue["name"])
        if name:
            result[name] = {
                "ready": queue.get("messages_ready", 0),
                "unacked": queue.get("messages_unacknowledged", 0),
                "publish": queue.get("message_stats", {}).get("publish", 0),
                "ack": queue.get("message_stats", {}).get("ack", 0),
            }
    if set(names.values()) - set(result):
        raise RuntimeError("RabbitMQ statistics queues are missing")
    return result


def saved_events():
    mysql = subprocess.run(
        [
            "/opt/homebrew/opt/mysql@8.0/bin/mysql",
            "-h", "127.0.0.1", "-u", "root", "-N",
            "-e", "SELECT COUNT(*) FROM link.t_link_stats_event_dedup",
        ],
        env={**os.environ, "MYSQL_PWD": os.getenv("PERF_MYSQL_PASSWORD", "root")},
        capture_output=True,
        text=True,
        check=True,
    )
    return int(mysql.stdout.strip())


def metric(summary, name, field):
    return summary.get("metrics", {}).get(name, {}).get(field)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workload", choices=("hot", "mixed", "unique"))
    parser.add_argument("rate", type=int)
    parser.add_argument("--duration", default="2m")
    parser.add_argument("--k6-config", type=Path, help="optional k6 configuration (for example, local host routing)")
    parser.add_argument("--k6-points", type=Path, help="optional raw k6 time series")
    parser.add_argument("--output-dir", type=Path, default=RESULTS)
    parser.add_argument("--expected-events-before", type=int)
    args = parser.parse_args()
    if args.rate < 1:
        parser.error("rate must be positive")

    fixture = json.loads((ROOT / "docs/performance-shortlinks.json").read_text())
    link = fixture["links"][0]
    script = ROOT / ("performance/redirect-baseline.js" if args.workload == "hot"
                     else "docs/redirect-mixed-baseline.js")
    args.output_dir.mkdir(exist_ok=True)
    stamp = datetime.now().astimezone().strftime("%Y%m%d-%H%M%S")
    prefix = args.output_dir / f"{stamp}-{args.workload}-{args.rate}rps"
    raw_summary = Path(f"{prefix}-k6.json")
    command = ["k6", "run", "--quiet", "--summary-export", str(raw_summary),
               "-e", f"RATE={args.rate}", "-e", f"DURATION={args.duration}"]
    if args.k6_config:
        command += ["--config", str(args.k6_config)]
    if args.k6_points:
        command += ["--out", f"json={args.k6_points}"]
    if args.workload == "hot":
        command += ["-e", f"SHORT_URL={link['shortUrl']}",
                    "-e", f"EXPECTED_LOCATION={link['expectedLocation']}"]
    elif args.workload == "unique":
        command += ["-e", "UNIQUE_ONCE=true"]
    command.append(str(script))

    before = saved_events()
    if args.expected_events_before is not None and before != args.expected_events_before:
        raise RuntimeError("MySQL event count changed before k6 launch; investigate concurrent writes")
    initial_queue = queue_snapshot()
    if any(initial_queue[name]["ready"] or initial_queue[name]["unacked"]
           for name in ("main", "retry", "dead")):
        raise RuntimeError("RabbitMQ queues are not empty before this stage")

    samples = []
    stop = threading.Event()

    def monitor():
        while not stop.is_set():
            try:
                samples.append(queue_snapshot())
            except Exception as error:
                samples.append({"at": datetime.now().astimezone().isoformat(),
                                "error": str(error)})
            stop.wait(1)

    thread = threading.Thread(target=monitor, daemon=True)
    thread.start()
    started = datetime.now().astimezone().isoformat()
    try:
        run = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
    finally:
        finished = datetime.now().astimezone().isoformat()
        stop.set()
        thread.join()

    drained_seconds = None
    for elapsed in range(31):
        snapshot = queue_snapshot()
        samples.append(snapshot)
        if not any(snapshot[name]["ready"] or snapshot[name]["unacked"]
                   for name in ("main", "retry")):
            drained_seconds = elapsed
            break
        time.sleep(1)
    after = saved_events()
    (Path(f"{prefix}-k6.log")).write_text(run.stdout + run.stderr)
    (Path(f"{prefix}-rabbit.json")).write_text(json.dumps(samples, indent=2))
    summary = json.loads(raw_summary.read_text()) if raw_summary.exists() else {}
    report = {
        "workload": args.workload,
        "target_rps": args.rate,
        "duration": args.duration,
        "k6_started_at": started,
        "k6_finished_at": finished,
        "rabbit_first_zero_after_k6_at": (snapshot["at"] if drained_seconds is not None else None),
        "rabbit_before": initial_queue,
        "k6_exit_code": run.returncode,
        "requests": metric(summary, "http_reqs", "count"),
        "checks_rate": metric(summary, "checks", "value"),
        "http_failed_rate": metric(summary, "http_req_failed", "value"),
        "dropped_iterations": metric(summary, "dropped_iterations", "count"),
        "latency_ms": {
            "p50": metric(summary, "http_req_duration", "med"),
            "p95": metric(summary, "http_req_duration", "p(95)"),
            "p99": metric(summary, "http_req_duration", "p(99)"),
        },
        "rabbit_peak_ready": max((s.get("main", {}).get("ready", 0) for s in samples), default=0),
        "rabbit_peak_unacked": max((s.get("main", {}).get("unacked", 0) for s in samples), default=0),
        "rabbit_retry_peak": max((s.get("retry", {}).get("ready", 0) for s in samples), default=0),
        "rabbit_dead_peak": max((s.get("dead", {}).get("ready", 0) for s in samples), default=0),
        "rabbit_drain_seconds": drained_seconds,
        "db_events_before": before,
        "db_events_after": after,
        "db_events_added": after - before,
        "rabbit_sample_errors": sum("error" in s for s in samples),
    }
    report["events_match_requests"] = report["db_events_added"] == report["requests"]
    Path(f"{prefix}-report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    if (run.returncode or report["rabbit_sample_errors"] or drained_seconds is None
            or report["rabbit_dead_peak"] or not report["events_match_requests"]
            or (args.workload == "unique" and report["requests"] != len(fixture["links"]))):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
