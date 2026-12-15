"""Reconcile a completed RabbitMQ budget experiment against local MySQL and summarize the trace."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess


MAIN_ROUTE = "shortlink.stats"
CONFIRM_STAGES = {"CONFIRM_ACK", "CONFIRM_NACK", "CONFIRM_TIMEOUT", "CONFIRM_ERROR", "CONFIRM_INTERRUPTED"}
MEASUREMENTS = {
    "executor_wait": {"TASK_STARTED"},
    "send": {"SEND_COMPLETED", "SEND_FAILED"},
    "confirm_wait": CONFIRM_STAGES,
    "attempt_total": {"ATTEMPT_FINISHED"},
    "worker_total": {"TASK_FINAL_SUCCESS", "TASK_FINAL_FAILURE"},
    "publish_total": {"CALLER_FINAL_SUCCESS", "CALLER_FINAL_FAILURE"},
}


def timestamp(value):
    iso = re.sub(r"\.(\d+)", lambda m: "." + m[1][:6].ljust(6, "0"), value)
    return datetime.fromisoformat(iso.replace("Z", "+00:00"))


def trace_events(trace, start):
    invocations = defaultdict(list)
    item = None
    with trace.open() as stream:
        for line in stream:
            item = json.loads(line)
            if item.get("routingKey") == MAIN_ROUTE:
                invocations[item["invocation"]].append(item)
    if item != {"dropped": 0}:
        raise ValueError(f"Trace lacks a clean shutdown or dropped records: {trace}")
    for stages in invocations.values():
        submit, = [stage for stage in stages if stage["stage"] == "TASK_SUBMIT_STARTED"]
        if timestamp(submit["at"]) >= start:
            yield sorted(stages, key=lambda stage: stage["nanoTime"])


def query_ids(events):
    if any(not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", value) for value in events):
        raise ValueError("Expected UUID event IDs")
    events = sorted(events)
    present = set()
    env = {**os.environ, "MYSQL_PWD": os.getenv("PERF_MYSQL_PASSWORD", "root")}
    for offset in range(0, len(events), 500):
        batch = ",".join(f"'{event}'" for event in events[offset:offset+500])
        sql = "SELECT event_id FROM link.t_link_stats_event_dedup WHERE event_id IN (" + batch + ")"
        result = subprocess.check_output(
            ["/opt/homebrew/opt/mysql@8.0/bin/mysql", "-h", "127.0.0.1", "-u", "root", "-N", "-e", sql],
            env=env, text=True, timeout=10)
        present.update(result.splitlines())
    return present


def summarize_ms(nanoseconds):
    xs = sorted(value / 1e6 for value in nanoseconds)
    if not xs:
        return None

    def percentile(q):
        index = (len(xs)-1) * q
        low, high = math.floor(index), math.ceil(index)
        return xs[low] + (index-low) * (xs[high]-xs[low])

    return {"n": len(xs), "avg": statistics.fmean(xs), "p50": percentile(.5),
            "p95": percentile(.95), "p99": percentile(.99), "max": xs[-1]}


def event_outcome(stages, landed):
    names = {stage["stage"] for stage in stages}
    caller, = [stage for stage in stages if stage["stage"] in {"CALLER_FINAL_SUCCESS", "CALLER_FINAL_FAILURE"}]
    timeout = next((stage for stage in stages if stage["stage"] == "CALLER_TIMEOUT"), None)
    worker = next((stage for stage in stages if stage["stage"] in {"TASK_FINAL_SUCCESS", "TASK_FINAL_FAILURE"}), None)
    sends = sum(stage["stage"] == "SEND_STARTED" for stage in stages)
    if "TASK_REJECTED" in names:
        phase = "TASK_REJECTED"
    elif "TASK_STARTED" not in names:
        phase = "TASK_NOT_STARTED"
    elif worker and worker["stage"] == "TASK_FINAL_SUCCESS":
        phase = "TASK_FINAL_SUCCESS"
    else:
        decisive = {"TASK_STOPPED_BEFORE_ATTEMPT", "MESSAGE_RETURNED", "SEND_FAILED",
                    "CONFIRM_TIMEOUT", "CONFIRM_NACK", "CONFIRM_ERROR", "CONFIRM_INTERRUPTED"}
        last = next((stage for stage in reversed(stages) if stage["stage"] in decisive), None)
        phase = f"{last['stage']}:{last.get('detail') or ''}".rstrip(":") if last else "NO_RECORDED_FAILURE_STAGE"
    attempts = defaultdict(list)
    for stage in stages:
        if stage["attemptNo"]:
            attempts[stage["attemptNo"]].append(stage["stage"])
    return {
        "event_id": caller["eventId"], "landed": landed, "send_attempts": sends, "terminal_phase": phase,
        "submitted": "TASK_SUBMITTED" in names, "worker_started": "TASK_STARTED" in names,
        "caller_result": caller["stage"], "caller_timeout": timeout is not None,
        "worker_result": worker["stage"] if worker else None,
        "worker_success_after_timeout": bool(timeout and worker and worker["stage"] == "TASK_FINAL_SUCCESS"
                                             and worker["nanoTime"] > timeout["nanoTime"]),
        "attempts": dict(attempts),
    }


def analyze(root, row):
    prefix = root / row["slug"]
    start = timestamp(row["baseline"]["k6_started_at"])
    stages_by_event = list(trace_events(prefix.with_name(prefix.name+"-trace.jsonl"), start))
    event_ids = {stages[0]["eventId"] for stages in stages_by_event}
    if len(event_ids) != len(stages_by_event) or len(event_ids) != row["baseline"]["requests"]:
        raise ValueError(f"Mismatch between unique original events, publish calls and k6 requests: {prefix}")
    present = query_ids(event_ids)
    consumers = json.loads(prefix.with_name(prefix.name+"-mysql-event-ids.json").read_text())
    if (present != set(consumers["present_in_mysql"]) or len(present) != row["landed"]
            or not row["mysql_delta_explained_by_test"]):
        raise ValueError(f"MySQL exact IDs, consumer acknowledgements and isolated count differ: {prefix}")

    outcomes = [event_outcome(stages, stages[0]["eventId"] in present) for stages in stages_by_event]
    counts = Counter(stage["stage"] for stages in stages_by_event for stage in stages)
    metrics = row["publisher"][MAIN_ROUTE]
    expected = {"TASK_SUBMITTED": "submitted", "TASK_REJECTED": "rejected", "ATTEMPT_STARTED": "attempts",
                "SEND_STARTED": "send", "CONFIRM_ACK": "confirm.ack", "CONFIRM_NACK": "confirm.nack",
                "CONFIRM_TIMEOUT": "confirm.timeout", "CALLER_TIMEOUT": "caller.timeout",
                "CALLER_FINAL_SUCCESS": "success", "CALLER_FINAL_FAILURE": "failure"}
    for label, metric in expected.items():
        if counts[label] != metrics[metric]["COUNT"]:
            raise ValueError(f"{prefix}: trace vs Prometheus mismatch for {label}")
    failures = [event for event in outcomes if event["caller_result"] == "CALLER_FINAL_FAILURE"]
    missing = [event for event in outcomes if not event["landed"]]
    no_send = [event for event in outcomes if event["submitted"] and event["send_attempts"] == 0]
    timed_confirms = [{"event_id": stages[0]["eventId"], "attempt": stage["attemptNo"],
                       "landed": stages[0]["eventId"] in present,
                       "send_returned": any(candidate["attemptNo"] == stage["attemptNo"]
                                            and candidate["stage"] == "SEND_COMPLETED" for candidate in stages),
                       "at": stage["at"]}
                      for stages in stages_by_event for stage in stages if stage["stage"] == "CONFIRM_TIMEOUT"]
    stage_times = {name: summarize_ms(stage["elapsedNs"] for stages in stages_by_event
                                      for stage in stages if stage["stage"] in labels)
                   for name, labels in MEASUREMENTS.items()}
    with prefix.with_name(prefix.name+"-event-outcomes.jsonl").open("w") as output:
        for event in outcomes:
            output.write(json.dumps(event, separators=(",", ":")) + "\n")
    result = {
        "slug": row["slug"], "budget_ms": row["budget_ms"], "generated": len(outcomes), "landed": len(present),
        "missing": len(missing), "duplicate_deliveries": consumers["summary"]["duplicate_deliveries"],
        "counts": dict(counts), "stage_ms": stage_times,
        "failed_but_landed": sum(event["landed"] for event in failures),
        "successful_but_missing": sum(event["caller_result"] == "CALLER_FINAL_SUCCESS" for event in missing),
        "worker_success_after_caller_timeout": sum(event["worker_success_after_timeout"] for event in outcomes),
        "cancel_accepted": sum(stage.get("detail") == "true" for stages in stages_by_event
                               for stage in stages if stage["stage"] == "CANCEL_REQUESTED"),
        "failure_phases": dict(Counter(event["terminal_phase"] for event in failures)),
        "failures": failures, "missing_events": missing, "submitted_without_send": no_send,
        "confirm_timeout_attempts": timed_confirms,
    }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result_dir", type=Path)
    args = parser.parse_args()
    raw = json.loads((args.result_dir/"summary.json").read_text())
    if not raw:
        parser.error("No completed rounds")
    analysis = [analyze(args.result_dir, row) for row in raw]
    (args.result_dir/"event-analysis.json").write_text(json.dumps(analysis, indent=2) + "\n")
    for row in analysis:
        print(f"{row['slug']}: {row['landed']}/{row['generated']} saved, {row['missing']} missing, "
              f"{len(row['submitted_without_send'])} submitted without send, "
              f"{len(row['confirm_timeout_attempts'])} attempt confirm timeouts")


if __name__ == "__main__":
    main()
