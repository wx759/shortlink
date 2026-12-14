"""Run cache protection experiments against a dedicated local ShortLink instance."""

import argparse
from datetime import datetime
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import subprocess
from threading import Event, Thread
import time
from urllib.parse import urlencode, urlsplit
import uuid

# Reuse read-only RabbitMQ and MySQL sampling. The baseline's pass/fail rules
# are intentionally independent from these cache experiments.
import importlib.util

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "docs/performance-results/cache-protection"
SCRIPTS = {
    "cold-warm": "cache-cold-warm",
    "bloom": "cache-bloom-penetration",
    "null-value": "cache-null-value",
    "stampede": "cache-stampede",
}


def local_url(url):
    parts = urlsplit(url)
    if (parts.scheme != "http" or parts.hostname not in {"127.0.0.1", "localhost"}
            or parts.username or parts.password):
        raise ValueError("Only plain HTTP loopback origins are supported")
    return parts


def cache_keys(url):
    parts = local_url(url)
    if not re.fullmatch(r"/[A-Za-z0-9]+", parts.path) or parts.query or parts.fragment:
        raise ValueError("Unexpected short link fixture")
    full_url = parts.netloc + parts.path
    return f"short-link:goto:{full_url}", f"short-link:is-null:goto_{full_url}"


def redis(*args):
    env = {**os.environ, "REDISCLI_AUTH": os.getenv("PERF_REDIS_PASSWORD", "123456")}
    return subprocess.check_output(
        ["redis-cli", "-h", "127.0.0.1", "--raw", "-e", *args], env=env, text=True, timeout=5
    ).strip()


def reset(links):
    keys = [key for link in links for key in cache_keys(link["shortUrl"])]
    redis("DEL", *keys)
    if int(redis("EXISTS", *keys)):
        raise RuntimeError("Fixture cache changed during reset")
    time.sleep(5.5)  # Local profile uses the 5 s maximum TTL.
    if int(redis("EXISTS", *keys)):
        raise RuntimeError("Fixture received unexpected traffic before k6 started")


def request(base, path, *, host=None, body=None):
    parts = local_url(base)
    conn = HTTPConnection(parts.hostname, parts.port or 80, timeout=5)
    headers = {"User-Agent": "ShortLink cache test preflight"}
    if host:
        headers["Host"] = host
    if body is not None:
        headers["Content-Type"] = "application/json"
    try:
        conn.request("POST" if body is not None else "GET", path,
                     None if body is None else json.dumps(body), headers)
        response = conn.getresponse()
        return response.status, response.getheader("Location"), response.read()
    finally:
        conn.close()


def api(base, action, body):
    status, _, data = request(base, "/api/short-link/v1/" + action, body=body)
    response = json.loads(data)
    if status != 200 or response.get("code") != "0":
        raise RuntimeError(f"Test link {action} failed: {response.get('message') or status}")
    return response.get("data")


def check_valid(base, link):
    parts = local_url(link["shortUrl"])
    status, location, _ = request(base, parts.path, host=parts.netloc)
    if status != 302 or location != link["expectedLocation"]:
        raise RuntimeError("Saved test short link failed the 302/Location preflight: " + parts.path)


class FixtureOrigin(BaseHTTPRequestHandler):
    def do_GET(self):
        content = b"<!doctype html><title>ShortLink cache test fixture</title>"
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def log_message(self, *_):
        pass


def prepare(base, gid, target, disabled=False):
    result = api(base, "create", dict(originUrl=target, gid=gid, createdType=1,
                                      validDateType=0, describe="cache-protection test fixture"))
    url = result["fullShortUrl"]
    cache_keys(url)
    if local_url(url).netloc != local_url(base).netloc:
        # The default domain must match so the same key is used at creation and lookup.
        retire(base, gid, url)
        raise RuntimeError("Start the backend with --short-link.domain.default matching --base-url")
    link = {"shortUrl": url, "expectedLocation": target}
    try:
        if redis("GET", cache_keys(url)[0]) != target:
            raise RuntimeError("New fixture was not registered in Redis")
        if disabled:
            api(base, "recycle-bin/save", dict(fullShortUrl=local_url(url).netloc + local_url(url).path, gid=gid))
    except BaseException:
        retire(base, gid, url)
        raise
    return link


def retire(base, gid, url):
    parts = local_url(url)
    payload = dict(fullShortUrl=parts.netloc + parts.path, gid=gid)
    api(base, "recycle-bin/save", payload)
    api(base, "recycle-bin/remove", payload)


def read_meter(base, name, tags=None, lazy=False):
    path = "/actuator/metrics/" + name
    if tags:
        path += "?" + urlencode([("tag", tag) for tag in tags])
    status, _, body = request(base, path)
    if status == 404 and lazy:
        return 0
    if status != 200:
        raise RuntimeError(f"Actuator meter {name} returned HTTP {status}")
    return next(m["value"] for m in json.loads(body)["measurements"] if m["statistic"] == "COUNT")


def lock_buckets(base):
    status, _, body = request(base, "/actuator/prometheus")
    if status != 200:
        raise RuntimeError("Prometheus endpoint is required for lock wait P95/P99")
    result = {}
    for line in body.decode().splitlines():
        if not line.startswith("shortlink_redirect_lock_seconds_bucket{"):
            continue
        if 'operation="refill"' not in line or 'phase="wait"' not in line:
            continue
        boundary = re.search(r'\ble="([^"]+)"', line)
        if boundary:
            result[float(boundary.group(1))] = float(line.split("}", 1)[1].split()[0])
    return result


def snapshot(base, with_histogram):
    prefix = "shortlink.redirect."
    publisher = "shortlink.stats.publish."
    counters = {
        "bloom_rejected": read_meter(base, prefix + "bloom.rejected"),
        "null_hits": read_meter(base, prefix + "null-cache.hits"),
        "l1_hits": read_meter(base, "cache.gets", ["cache:shortlink.redirect.local", "result:hit"]),
        "mysql_lookups": read_meter(base, prefix + "mysql.lookups", lazy=True),
        "redis_hits": read_meter(base, prefix + "redis.lookups", ["result:hit"], lazy=True),
        "redis_misses": read_meter(base, prefix + "redis.lookups", ["result:miss"], lazy=True),
        "refill_lock_count": read_meter(base, prefix + "lock", ["operation:refill", "phase:wait"], lazy=True),
    }
    for name in ("success", "failure", "rejected", "caller.timeout", "confirm.ack"):
        counters["publish_" + name] = read_meter(base, publisher + name, ["routingKey:shortlink.stats"])
    return counters, lock_buckets(base) if with_histogram else {}


def percentile_bounds(before, after):
    buckets = [(edge, count - before.get(edge, 0)) for edge, count in sorted(after.items())]
    if not buckets or not buckets[-1][1]:
        return None
    result = {}
    for p in (95, 99):
        rank = p * buckets[-1][1] / 100
        edge = next(edge for edge, count in buckets if count >= rank)
        result[f"p{p}"] = edge * 1000 if edge != float("inf") else None
    return result


def drained(snapshot):
    return all(not snapshot[q]["ready"] and not snapshot[q]["unacked"] for q in ("main", "retry"))


def settle(baseline, samples):
    start = time.monotonic()
    quiet = 0
    while time.monotonic() - start < 45:
        sample = baseline.queue_snapshot()
        samples.append(sample)
        quiet = quiet + 1 if drained(sample) else 0
        if quiet == 5:
            return sample, round(time.monotonic() - start, 2), True
        time.sleep(1)
    return sample, round(time.monotonic() - start, 2), False


def summarize(metrics, name="http_req_duration"):
    row = metrics.get(name, {})
    return {key: row.get(key) for key in ("med", "p(95)", "p(99)")}


def assertions(scene, count, m, positive, negative, ttl_ms, histogram):
    if scene == "cold-warm":
        return {"one_refill_per_link": m["mysql_lookups"] == 20,
                "both_caches_filled": positive == 20 and m["l1_hits"] == 20,
                "no_second_visit_redis": m["redis_hits"] == 0 and m["redis_misses"] == 40}
    if scene == "bloom":
        return {"most_blocked_by_bloom": m["bloom_rejected"] >= count * .99,
                "mysql_protected": m["mysql_lookups"] <= count * .01,
                "no_stats_published": m["publish_success"] == m["publish_failure"] == 0}
    if scene == "null-value":
        return {"first_request_refilled": m["mysql_lookups"] == 1 and m["bloom_rejected"] == 0,
                "subsequent_requests_hit_null": m["null_hits"] == 99 and negative == 1 and 0 < ttl_ms <= 1800000,
                "no_stats_published": m["publish_success"] == m["publish_failure"] == 0}
    return {"one_mysql_refill": m["mysql_lookups"] == 1, "positive_refill": positive == 1,
            "lock_percentiles_available": histogram is not None and all(v is not None for v in histogram.values())}


def run_stage(args, baseline, scene, repeat, size, links, run_id):
    valid = scene in {"cold-warm", "stampede"}
    if links:
        reset(links)
    before_queue, _, is_quiet = settle(baseline, [])
    if not is_quiet or before_queue["dead"]["ready"] or before_queue["dead"]["unacked"]:
        raise RuntimeError("Start with empty dedicated RabbitMQ queues")
    db_before = baseline.saved_events() if valid else None
    before, before_buckets = snapshot(args.base_url, scene == "stampede")
    stamp = datetime.now().astimezone().strftime("%Y%m%d-%H%M%S")
    base = RESULTS / f"{run_id}-{stamp}-{scene}-{size}-r{repeat}"
    summary_file = base.with_name(base.name + "-k6.json")
    env = {**os.environ, "BASE_URL": args.base_url, "RUN_ID": uuid.uuid4().hex[:16], "VUS": str(size)}
    if len(links) == 1:
        env.update(SHORT_URL=links[0]["shortUrl"], EXPECTED_LOCATION=links[0]["expectedLocation"])
    command = ["k6", "run", "--quiet", "--summary-export", str(summary_file)]
    if scene == "cold-warm":
        host_file = base.with_name(base.name + "-hosts.json")
        host_file.write_text(json.dumps({"hosts": {local_url(x["shortUrl"]).netloc: local_url(args.base_url).netloc
                                                   for x in links}}))
        command += ["--config", str(host_file)]
    command += [str(ROOT / "performance" / (SCRIPTS[scene] + ".js"))]

    stop = Event()
    samples = []
    def sample_queues():
        while not stop.is_set():
            try:
                samples.append(baseline.queue_snapshot())
            except Exception as exc:
                samples.append({"error": str(exc)})
            stop.wait(1)
    monitor = Thread(target=sample_queues, daemon=True)
    if valid:
        monitor.start()
    try:
        run = subprocess.run(command, env=env, cwd=ROOT, capture_output=True, text=True, timeout=75)
        base.with_name(base.name + "-k6.log").write_text(run.stdout + run.stderr)
    finally:
        stop.set()
        if valid:
            monitor.join()
    # Count formal requests only. Validate Redis refill before any further HTTP probe.
    after, after_buckets = snapshot(args.base_url, scene == "stampede")
    delta = {key: after[key] - before[key] for key in before}
    positives = [cache_keys(x["shortUrl"])[0] for x in links]
    negatives = [cache_keys(x["shortUrl"])[1] for x in links]
    positive_count = int(redis("EXISTS", *positives)) if positives else 0
    negative_count = int(redis("EXISTS", *negatives)) if negatives else 0
    ttl_ms = int(redis("PTTL", negatives[0])) if scene == "null-value" else None
    histogram = percentile_bounds(before_buckets, after_buckets) if scene == "stampede" else None
    data = json.loads(summary_file.read_text())["metrics"] if summary_file.exists() else {}
    count = data.get("http_reqs", {}).get("count", 0)
    correct = data.get("checks", {}).get("passes", 0)
    if "passes" not in data.get("checks", {}):
        correct = round(count * data.get("checks", {}).get("value", 0))
    expected = {"cold-warm": 40, "bloom": 1000, "null-value": 100}.get(scene, size)
    checks = assertions(scene, count, delta, positive_count, negative_count, ttl_ms, histogram)
    checks["correct_redirects"] = correct == count == expected and run.returncode == 0
    db_delta = queue_info = None
    if valid:
        after_queue, settle_seconds, settled = settle(baseline, samples)
        db_delta = baseline.saved_events() - db_before
        queue_info = dict(
            drain_verified=settled, settle_seconds=settle_seconds,
            main_ready_peak=max((s.get("main", {}).get("ready", 0) for s in samples), default=0),
            main_unacked_peak=max((s.get("main", {}).get("unacked", 0) for s in samples), default=0),
            dead_ready_peak=max((s.get("dead", {}).get("ready", 0) for s in samples), default=0),
            main_publish=after_queue["main"]["publish"]-before_queue["main"]["publish"],
            main_ack=after_queue["main"]["ack"]-before_queue["main"]["ack"],
            sample_errors=sum("error" in s for s in samples),
        )
        base.with_name(base.name + "-rabbit.json").write_text(json.dumps(samples, indent=2) + "\n")
    if scene == "stampede":
        check_valid(args.base_url, links[0])
        after_probe, _ = snapshot(args.base_url, False)
        check_valid(args.base_url, links[0])
        post, _ = snapshot(args.base_url, False)
        checks["followup_does_not_refill"] = post["mysql_lookups"] == after["mysql_lookups"]
        checks["followup_hits_local_cache"] = post["l1_hits"] - after_probe["l1_hits"] == 1
        _, _, post_settled = settle(baseline, [])
        if not post_settled:
            raise RuntimeError("Post-check statistics did not drain")
    report = dict(
        version=args.version, experiment=scene, repeat=repeat, load=size,
        requests=count, correct=correct, metrics=delta, metrics_before=before, metrics_after=after,
        http_ms=summarize(data),
        phases_ms={p: summarize(data, f"cache_{p}_ms") for p in ("cold", "warm")} if scene == "cold-warm" else None,
        lock_wait_ms_bucket_upper_bound=histogram, positive_refills=positive_count,
        lock_wait_buckets_before={str(edge): count for edge, count in before_buckets.items()},
        lock_wait_buckets_after={str(edge): count for edge, count in after_buckets.items()},
        null_entries=negative_count, null_ttl_ms=ttl_ms, landed=db_delta,
        rabbitmq=queue_info, checks=checks, passed=all(checks.values()), exit_code=run.returncode,
        run_id=env["RUN_ID"], raw=summary_file.name,
    )
    base.with_name(base.name + "-report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(f"{scene} {size} r{repeat}: {correct}/{count}, DB lookup={delta['mysql_lookups']:.0f}, "
          f"bloom={delta['bloom_rejected']:.0f}, null={delta['null_hits']:.0f}, "
          f"publish failure={delta['publish_failure']:.0f}, landed={db_delta}, passed={report['passed']}", flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=("all", *SCRIPTS))
    parser.add_argument("--base-url", required=True, help="Dedicated backend on HTTP loopback")
    parser.add_argument("--rabbit-vhost", required=True, help="Dedicated local RabbitMQ vhost beginning shortlink-cache-")
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--version", default=subprocess.check_output(["git","rev-parse","--short","HEAD"],cwd=ROOT,text=True).strip())
    args = parser.parse_args()
    origin_parts = local_url(args.base_url)
    if (origin_parts.path or origin_parts.query or origin_parts.fragment
            or not re.fullmatch(r"shortlink-cache-[A-Za-z0-9-]+",args.rabbit_vhost) or args.repeat < 1):
        parser.error("Provide a loopback origin, a dedicated shortlink-cache-* vhost and a positive repeat count")
    os.environ["PERF_RABBIT_VHOST"] = args.rabbit_vhost
    spec = importlib.util.spec_from_file_location("redirect_baseline", ROOT / "docs/run-redirect-baseline.py")
    baseline = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(baseline)

    status, _, body = request(args.base_url, "/actuator/health")
    if status != 200 or json.loads(body).get("status") != "UP":
        raise RuntimeError("Dedicated backend health check failed")
    redis("PING")
    baseline.saved_events()
    snapshot(args.base_url, with_histogram=False)
    fixture = json.loads((ROOT / "docs/performance-shortlinks.json").read_text())
    links = fixture["links"][:20]
    if len(links) != 20 or len({cache_keys(x["shortUrl"])[0] for x in links}) != 20:
        raise RuntimeError("Expected 20 distinct read/write cache fixtures")
    scenes = tuple(SCRIPTS) if args.scenario == "all" else (args.scenario,)
    if "cold-warm" in scenes:
        for link in links:
            check_valid(args.base_url, link)
            time.sleep(.1)
        _, _, quiet = settle(baseline, [])
        if not quiet:
            raise RuntimeError("Fixture preflight statistics did not drain")
    run_id = uuid.uuid4().hex[:10]
    RESULTS.mkdir(parents=True, exist_ok=True)
    site = ThreadingHTTPServer(("127.0.0.1", 0), FixtureOrigin)
    Thread(target=site.serve_forever, daemon=True).start()
    reports = []
    try:
        for scene in scenes:
            sizes = (20, 50, 100) if scene == "stampede" else (1,) if scene == "null-value" else (20,)
            for size in sizes:
                for repeat in range(1, args.repeat + 1):
                    active = links if scene == "cold-warm" else []
                    dedicated = None
                    try:
                        if scene in {"null-value", "stampede"}:
                            target = f"http://127.0.0.1:{site.server_port}/?cache_test={uuid.uuid4().hex}"
                            dedicated = prepare(args.base_url, fixture["gid"], target, scene == "null-value")
                            active = [dedicated]
                        reports.append(run_stage(args, baseline, scene, repeat, size, active, run_id))
                    finally:
                        if dedicated:
                            retire(args.base_url, fixture["gid"], dedicated["shortUrl"])
    finally:
        site.shutdown()
        site.server_close()
        (RESULTS / f"{run_id}-summary.json").write_text(json.dumps(reports, ensure_ascii=False, indent=2) + "\n")
    print(f"Reports: {RESULTS}/{run_id}-summary.json")
    return 0 if reports and all(r["passed"] for r in reports) else 1


if __name__ == "__main__":
    raise SystemExit(main())
