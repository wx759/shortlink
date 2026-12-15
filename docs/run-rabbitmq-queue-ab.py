"""Run local RabbitMQ publish-queue, stability, or budget comparison tests."""
import argparse
import atexit
import base64
import concurrent.futures
from datetime import datetime
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
from threading import Event, Thread
import time
from urllib.parse import urlencode
import uuid

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "docs/performance-results"
PREFIX = "shortlink.stats.publish."
TIMERS = ("total", "submit", "executor.wait", "send", "confirm.wait")
COUNTERS = ("submitted", "rejected", "attempts", "confirm.ack", "confirm.nack", "confirm.error",
            "confirm.timeout", "caller.timeout", "success", "failure")
ROUTES = ("shortlink.stats", "shortlink.stats.retry", "shortlink.stats.dead")
POOL = ("executor.active", "executor.pool.size", "executor.completed", "executor.queued", "executor.queue.remaining")
CAPACITY = {"A": 0, "B": 64}
BUDGET_MS = {"A": 250, "B": 500}


class PreflightBusy(RuntimeError):
    """The baseline aborted before starting k6."""


class Origin(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(b"<!doctype html><title>Dedicated warmup fixture</title>")

    def log_message(self, *_):
        pass


def request(port, path, data=None, headers=None):
    conn = HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        headers = {"User-Agent": "ShortLink A/B warmup", **(headers or {})}
        if data is not None:
            headers["Content-Type"] = "application/json"
        conn.request("GET" if data is None else "POST", path,
                     None if data is None else json.dumps(data), headers)
        response = conn.getresponse()
        return response.status, response.getheader("Location"), response.read()
    finally:
        conn.close()


def rabbit_admin(verb, path, data=None):
    user = os.getenv("PERF_RABBIT_USER", "guest")
    password = os.getenv("PERF_RABBIT_PASSWORD", "guest")
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    conn = HTTPConnection("127.0.0.1", 15672, timeout=6)
    try:
        conn.request(verb, "/api/" + path, None if data is None else json.dumps(data),
                     {"Authorization": f"Basic {token}", "Content-Type": "application/json"})
        status = conn.getresponse().status
        if verb == "GET":
            return status
        if status not in (201, 204):
            raise RuntimeError(f"RabbitMQ admin {verb} {path}: HTTP {status}")
    finally:
        conn.close()


class Trial:
    def __init__(self, args, out, baseline, origin, fixture):
        self.args, self.out, self.baseline = args, out, baseline
        self.port = args.port
        self.long_run = args.stability or args.budget_pairs > 0
        self.duration = 600 if self.long_run else 120
        self.address = f"127.0.0.1:{self.port}"
        self.target = f"http://127.0.0.1:{origin.server_port}/?perf_warmup={out.name}"
        self.gid = fixture["gid"]
        self.short_paths = [re.fullmatch(r"http://127\.0\.0\.1:8003(/[A-Za-z0-9]+)", row["shortUrl"])[1]
                            for row in fixture["links"]]
        if len(set(self.short_paths)) != 100:
            raise RuntimeError("Expected 100 distinct loopback fixtures")
        self.short_path = None
        self.config = out / "hosts.json"
        self.config.write_text(json.dumps(dict(hosts={"127.0.0.1:8003": self.address})))
        self.jvm_id = 0

    def capacity(self, group):
        return 64 if self.args.budget_pairs else CAPACITY[group]

    def start(self, group, log):
        self.jvm_id += 1
        env = {**os.environ, "SHORT_LINK_STATS_LOCALE_MODE": "fixed",
               "SHORT_LINK_STATS_TRANSPORT": "rabbitmq",
               "RABBITMQ_USER": os.getenv("PERF_RABBIT_USER", "guest"),
               "RABBITMQ_PASSWORD": os.getenv("PERF_RABBIT_PASSWORD", "guest")}
        with log.open("w") as output:
            p = subprocess.Popen([
                "java", "-jar", str(self.out / "app.jar"), "--spring.profiles.active=local",
                f"--server.port={self.port}", "--server.address=127.0.0.1", f"--short-link.domain.default={self.address}",
                f"--spring.rabbitmq.virtual-host={self.args.vhost}",
                "--short-link.flow-limit.enable=false",
                "--short-link.goto-domain.white-list.enable=false",
                "--short-link.redirect-cache.local.enabled=true",
                "--short-link.redirect-cache.local.ttl-seconds=5",
                f"--short-link.stats.rabbitmq.publish-queue-capacity={self.capacity(group)}",
                "--mybatis-plus.configuration.log-impl=org.apache.ibatis.logging.nologging.NoLoggingImpl",
                "--logging.level.ShardingSphere-SQL=OFF",
                *(["--logging.level.com.nageoffer.shortlink.project.mq.consumer.RabbitShortLinkStatsConsumer=DEBUG"]
                  if self.long_run else []),
                *([f"--short-link.stats.rabbitmq.publish-budget-ms={BUDGET_MS[group]}",
                   f"--short-link.stats.rabbitmq.publish-trace-file={log.with_name(log.name.removesuffix('-backend.log') + '-trace.jsonl')}"]
                  if self.args.budget_pairs else []),
            ], stdout=output, stderr=subprocess.STDOUT, env=env)
        try:
            for _ in range(120):
                if p.poll() is not None:
                    raise RuntimeError(f"Backend exited early. See {log}")
                try:
                    if request(self.port, "/actuator/health")[0] == 200:
                        return p
                except OSError:
                    pass
                time.sleep(.25)
            raise RuntimeError(f"Backend health timeout. See {log}")
        except BaseException:
            self.stop(p)
            raise

    @staticmethod
    def stop(p):
        p.terminate()
        try:
            p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()

    def api(self, action, data):
        status, _, body = request(self.port, "/api/short-link/v1/" + action, data)
        result = json.loads(body)
        if status != 200 or result.get("code") != "0":
            raise RuntimeError(f"Warmup fixture {action} failed: {result.get('message')}")
        return result.get("data")

    def ensure_warmup_fixture(self):
        if self.short_path is None:
            fixture = self.api("create", {"originUrl": self.target, "gid": self.gid, "createdType": 1,
                                          "validDateType": 0, "describe": "publish queue A/B warmup fixture"})
            self.short_path = "/" + fixture["fullShortUrl"].rsplit("/", 1)[-1]

    def retire(self):
        if self.short_path:
            body = {"fullShortUrl": self.address + self.short_path, "gid": self.gid}
            self.api("recycle-bin/save", body)
            self.api("recycle-bin/remove", body)

    def warmup_hit(self):
        status, location, _ = request(self.port, self.short_path)
        if status != 302 or location != self.target:
            raise RuntimeError("Warmup fixture redirect does not match")

    def meter(self, name, tag):
        status, _, body = request(self.port, "/actuator/metrics/" + name + "?" + urlencode({"tag": tag}))
        if status != 200:
            raise RuntimeError(f"Missing meter {name}: HTTP {status}")
        return {m["statistic"]: m["value"] for m in json.loads(body)["measurements"]}

    def pool(self, name):
        return next(iter(self.meter(name, "name:stats-publisher").values()))

    def prometheus(self):
        status, _, body = request(self.port, "/actuator/prometheus")
        if status != 200:
            raise RuntimeError(f"Prometheus scrape: HTTP {status}")
        return body.decode()

    @staticmethod
    def pool_from_prometheus(raw):
        candidates = {
            "executor_active_threads": "active",
            "executor_queued_tasks": "queued",
            "executor_queue_remaining_tasks": "remaining",
            "executor_pool_size_threads": "pool_size",
            "executor_completed_tasks_total": "completed",
        }
        sample = {}
        for line in raw.splitlines():
            if '{' not in line or 'name="stats-publisher"' not in line:
                continue
            metric = line.split("{", 1)[0]
            if metric in candidates:
                sample[candidates[metric]] = float(line.rsplit("}", 1)[1].split()[0])
        if set(sample) != set(candidates.values()):
            raise RuntimeError("Missing Prometheus pool gauges: " + str(sorted(set(candidates.values()) - sample.keys())))
        return sample

    @staticmethod
    def publish_from_prometheus(raw):
        metrics = ("submitted_total", "rejected_total", "executor_wait_seconds_count",
                   "executor_wait_seconds_sum")
        samples = {}
        for line in raw.splitlines():
            metric = line.split("{", 1)[0].removeprefix("shortlink_stats_publish_")
            if metric in metrics and 'routingKey="shortlink.stats"' in line:
                samples[metric] = float(line.rsplit("}", 1)[1].split()[0])
        if set(samples) != set(metrics):
            raise RuntimeError("Missing publish counter or executor wait timer in Prometheus")
        return samples

    def snapshot(self, path):
        raw = self.prometheus()
        path.write_text(raw)
        return {"pool": self.pool_from_prometheus(raw),
                "routes": {route: {name: self.meter(PREFIX+name, "routingKey:"+route) for name in TIMERS+COUNTERS}
                           for route in ROUTES}}

    @staticmethod
    def empty(queue):
        return all(queue[name][field] == 0 for name in ("main", "retry", "dead") for field in ("ready", "unacked"))

    def await_idle(self):
        stable = 0
        deadline = time.monotonic() + 65
        while time.monotonic() < deadline:
            queue = self.baseline.queue_snapshot()
            pool = self.pool_from_prometheus(self.prometheus())
            if queue["dead"]["ready"] or queue["dead"]["unacked"]:
                raise RuntimeError("Dedicated dead queue contains messages. Save and investigate before next round.")
            stable = stable + 1 if self.empty(queue) and pool["active"] == pool["queued"] == 0 else 0
            if stable >= 3:
                return {"queue": queue, "pool": pool}
            time.sleep(1)
        raise RuntimeError("Dedicated publish pool and RabbitMQ did not drain")

    def prepare(self, group):
        self.ensure_warmup_fixture()
        # Use the same warmup quantity and pacing on both executors.
        for _ in range(5):
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                for f in [pool.submit(self.warmup_hit) for _ in range(8)]:
                    f.result()
            time.sleep(.1)
        self.await_idle()
        if self.pool("executor.pool.size") != 4:
            raise RuntimeError("Warmup did not create all four worker threads")
        if self.pool("executor.queue.remaining") != self.capacity(group):
            raise RuntimeError("Observed idle queue capacity does not match group")
        time.sleep(5.5)
        keys = ["short-link:goto:127.0.0.1:8003" + path for path in self.short_paths]
        env = {**os.environ, "REDISCLI_AUTH": os.getenv("PERF_REDIS_PASSWORD", "123456")}
        got = subprocess.check_output(["redis-cli", "-h", "127.0.0.1", "--raw", "-e", "EXISTS", *keys],
                                      env=env, text=True, timeout=5)
        if int(got) != 100:
            raise RuntimeError("All 100 saved jump addresses must be in Redis before the comparison")
        return int(got)

    def event_id_check(self, log, offset):
        reasons = {"统计发布线程已满": [], "统计发布超时，发布结果未知": [], "未能确认统计消息已入队": []}
        with log.open() as f:
            f.seek(offset)
            lines = f.read().splitlines()
        for line in lines:
            match = re.search(r"eventId=([0-9a-f-]{36}), reason=(.*)$", line)
            if match and match[2] in reasons:
                reasons[match[2]].append(match[1])
        results = {}
        for reason, ids in reasons.items():
            present = 0
            if ids:
                env = {**os.environ, "MYSQL_PWD": os.getenv("PERF_MYSQL_PASSWORD", "root")}
                sql = "SELECT COUNT(*) FROM link.t_link_stats_event_dedup WHERE event_id IN (" + ",".join(
                    f"'{event}'" for event in sorted(set(ids))) + ")"
                present = int(subprocess.check_output(
                    ["/opt/homebrew/opt/mysql@8.0/bin/mysql", "-h", "127.0.0.1", "-u", "root", "-N", "-e", sql],
                    env=env, text=True, timeout=10))
            results[reason] = {"warnings": len(ids), "unique_events": len(set(ids)), "landed": present}
        return results

    def reconcile_consumer_events(self, log, offset, path):
        applied, duplicates = set(), []
        applied_count = 0
        with log.open() as f:
            f.seek(offset)
            for line in f:
                match = re.search(r"统计消息已确认，eventId=([0-9a-f-]{36}), applied=(true|false),", line)
                if not match:
                    continue
                event, written = match.groups()
                if written == "true":
                    applied.add(event)
                    applied_count += 1
                else:
                    duplicates.append(event)
        seen = sorted(applied.union(duplicates))
        present = set()
        env = {**os.environ, "MYSQL_PWD": os.getenv("PERF_MYSQL_PASSWORD", "root")}
        for start in range(0, len(seen), 500):
            batch = ",".join(f"'{event}'" for event in seen[start:start+500])
            sql = "SELECT event_id FROM link.t_link_stats_event_dedup WHERE event_id IN (" + batch + ")"
            found = subprocess.check_output(
                ["/opt/homebrew/opt/mysql@8.0/bin/mysql", "-h", "127.0.0.1", "-u", "root", "-N", "-e", sql],
                env=env, text=True, timeout=10)
            present.update(found.splitlines())
        counts = dict(applied_unique=len(applied), applied_logs=applied_count, duplicate_deliveries=len(duplicates),
                      duplicate_event_ids=len(set(duplicates)), checked_unique=len(seen), found_in_mysql=len(present),
                      missing_from_mysql=len(set(seen) - present))
        path.write_text(json.dumps(dict(summary=counts, applied=sorted(applied), duplicates=duplicates,
                                        present_in_mysql=sorted(present), absent_from_mysql=sorted(set(seen)-present)),
                                   indent=2) + "\n")
        return counts

    def run(self, group, rate, rep, slug, log):
        redis_fixture_keys = self.prepare(group)
        base = self.out / slug
        for _ in range(3):
            self.await_idle()
            db_before = self.baseline.saved_events()
            before = self.snapshot(base.with_name(slug + "-before.prom"))
            if (before["pool"]["active"] == before["pool"]["queued"] == 0
                    and self.empty(self.baseline.queue_snapshot())
                    and db_before == self.baseline.saved_events()):
                break
            print("Preflight changed while taking snapshots; waiting for a clean snapshot", flush=True)
        else:
            raise RuntimeError("Could not establish idle publish pool, empty queues and stable MySQL count")
        with log.open() as f:
            f.seek(0, os.SEEK_END)
            log_offset = f.tell()
        stage_out = self.out if self.long_run else RESULTS
        existing = set(stage_out.glob("*-mixed-*rps-report.json"))
        samples = []
        done = Event()

        def sample_pool():
            while not done.is_set():
                start = time.monotonic()
                try:
                    raw = self.prometheus()
                    sample = self.pool_from_prometheus(raw)
                    if self.long_run:
                        sample.update(self.publish_from_prometheus(raw))
                    samples.append({"at": datetime.now().astimezone().isoformat(), **sample})
                except (OSError, RuntimeError) as exc:
                    samples.append({"at": datetime.now().astimezone().isoformat(), "error": str(exc)})
                done.wait(max(0, .25 - (time.monotonic() - start)) if self.long_run else .25)

        sampler = Thread(target=sample_pool, daemon=True)
        sampler.start()
        print(f"Start {rate} RPS pair {rep} group {group} ({self.duration}s)", flush=True)
        command = [self.args.python, str(ROOT / "docs/run-redirect-baseline.py"), "mixed", str(rate),
                   "--duration", f"{self.duration}s", "--k6-config", str(self.config)]
        if self.long_run:
            command += ["--output-dir", str(stage_out), "--k6-points", str(base.with_name(slug + "-k6-points.json.gz")),
                        "--expected-events-before", str(db_before)]
        try:
            run = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=self.duration+80)
        finally:
            done.set()
            sampler.join()
            base.with_name(slug + "-pool.json").write_text(json.dumps(samples, indent=2) + "\n")
        base.with_name(slug + "-runner.log").write_text(run.stdout + run.stderr)
        if not run.stdout.strip():
            if "RabbitMQ queues are not empty before this stage" in run.stderr:
                raise PreflightBusy("Queue sample changed before k6 launch")
            raise RuntimeError("Existing baseline runner produced no JSON. See " + slug + "-runner.log")
        stage = json.loads(run.stdout)
        new = sorted(set(stage_out.glob("*-mixed-*rps-report.json")) - existing)
        if len(new) != 1:
            raise RuntimeError("Expected exactly one new baseline result")
        prefix = new[0].name.removesuffix("-report.json")
        for suffix in ("-report.json", "-k6.json", "-k6.log", "-rabbit.json"):
            source = stage_out / (prefix + suffix)
            if source.exists():
                source.replace(base.with_name(slug + suffix))
        idle = True
        idle_snapshot = None
        try:
            idle_snapshot = self.await_idle()
        except RuntimeError as exc:
            idle = False
            print("Drain warning: " + str(exc), flush=True)
        after = self.snapshot(base.with_name(slug + "-after.prom"))
        db_after = self.baseline.saved_events()
        db_delta = db_after - db_before
        deltas = {route: {name: {k: val - before["routes"][route][name].get(k, 0)
                                for k,val in after["routes"][route][name].items() if k != "MAX"}
                          for name in TIMERS+COUNTERS} for route in ROUTES}
        m = deltas[ROUTES[0]]
        sampled = [s for s in samples if "queued" in s]
        row = dict(rate=rate, repeat=rep, group=group, capacity=self.capacity(group), slug=slug, baseline=stage,
                   actual_rps=stage["requests"]/self.duration if stage["requests"] is not None else None,
                   correct=round(stage["requests"]*stage["checks_rate"]) if stage["checks_rate"] is not None else None,
                   publisher=deltas, peak_active=max((s["active"] for s in sampled), default=None),
                   peak_queued=max((s["queued"] for s in sampled), default=None),
                   pool_completed=after["pool"]["completed"]-before["pool"]["completed"],
                   lowest_queue_remaining=min((s["remaining"] for s in sampled), default=None),
                   probe_errors=sum("error" in s for s in samples),
                   submitted_without_worker_start=m["submitted"]["COUNT"]-m["executor.wait"]["COUNT"],
                   rabbit_idle=idle, db_before=db_before, db_after=db_after, landed=db_delta,
                   missing=stage["requests"]-db_delta if stage["requests"] is not None else None,
                   event_id_check=self.event_id_check(log, log_offset) if m["failure"]["COUNT"] else {})
        if self.long_run:
            events = self.reconcile_consumer_events(log, log_offset, base.with_name(slug + "-mysql-event-ids.json"))
            row.update(consumer_events=events, final_idle_snapshot=idle_snapshot,
                       redis_fixture_keys_before=redis_fixture_keys,
                       mysql_delta_explained_by_test=db_delta == events["applied_unique"]
                       == events["applied_logs"] == events["found_in_mysql"],
                       missing=stage["requests"] - events["found_in_mysql"] if stage["requests"] is not None else None,
                       observed_landed_after_first_drain_check=db_after - stage["db_events_after"])
        if self.args.budget_pairs:
            row.update(budget_ms=BUDGET_MS[group], vhost=self.args.vhost)
        base.with_name(slug + "-publisher.json").write_text(
            json.dumps(dict(result=row, before=before, after=after), indent=2, ensure_ascii=False)+"\n")
        print(f"{group} {rate} r{rep}: n={stage['requests']} landed={db_delta} "
              f"rejected={int(m['rejected']['COUNT'])} timeout={int(m['caller.timeout']['COUNT'])} "
              f"queue_peak={row['peak_queued']} p99={stage['latency_ms']['p99']}", flush=True)
        return row


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18088)
    parser.add_argument("--jar", type=Path, default=ROOT/"aggregation/target/shortlink-aggregation.jar")
    parser.add_argument("--vhost", default="shortlink-publish-ab-"+uuid.uuid4().hex[:10])
    parser.add_argument("--rates", nargs="+", type=int, choices=(10,20,30), default=[10,20,30])
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--python", default=os.sys.executable)
    parser.add_argument("--resume", type=Path, help="Resume unfinished pairs from an existing result directory")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--stability", action="store_true", help="Run only group B at 30 RPS for 10 minutes")
    mode.add_argument("--budget-pairs", type=int, choices=(1, 2, 3), default=0,
                      help="Compare 250 ms and 500 ms in A/B order at 30 RPS for 10 minutes per round")
    args=parser.parse_args()
    if args.stability and args.resume:
        parser.error("Start the stability test in a new result directory")
    if not (1024 <= args.port <= 65535 and args.repeat >= 1 and re.fullmatch(r"shortlink-publish-ab-[a-z0-9]+",args.vhost)):
        parser.error("Use a dedicated local port and a shortlink-publish-ab-<unique-id> virtual host")
    try:
        request(args.port, "/actuator/health")
    except ConnectionRefusedError:
        pass
    else:
        raise RuntimeError("Dedicated backend port is already in use")
    # Refuse to take ownership of a pre-existing vhost.
    with socket.create_connection(("127.0.0.1", 5672), timeout=3):
        pass
    if rabbit_admin("GET", "vhosts/"+args.vhost) != 404:
        raise RuntimeError("The RabbitMQ vhost must be new. Existing vhosts are preserved.")
    result_name = "rabbitmq-publish-stability" if args.stability else "rabbitmq-queue-ab"
    if args.budget_pairs:
        result_name = "rabbitmq-publish-timeout-ab"
    result_root = RESULTS / result_name
    out = args.resume.resolve() if args.resume else result_root / datetime.now().astimezone().strftime("%Y%m%d-%H%M%S")
    index = out / "summary.json"
    sequence = [(rate, rep, group) for rate in args.rates for rep in range(1, args.repeat+1)
                for group in ("AB" if (rep+args.rates.index(rate))%2 else "BA")]
    if args.stability:
        sequence = [(30, 1, "B")]
    if args.budget_pairs:
        sequence = [(30, rep, group) for rep in range(1, args.budget_pairs + 1) for group in "AB"]
    if args.resume:
        if out.parent != result_root:
            parser.error(f"Resume only from a result directory under {result_root}")
        rows = json.loads(index.read_text())
        recorded = [(row["rate"], row["repeat"], row["group"]) for row in rows]
        if not rows or len(rows) >= len(sequence) or recorded != sequence[:len(rows)]:
            parser.error("Resume only when the saved rounds match the start of the requested sequence")
    else:
        out.mkdir(parents=True)
        rows = []
        index.write_text("[]\n")
    shutil.copyfile(args.jar, out/"app.jar")
    if args.stability or args.budget_pairs:
        digest = hashlib.sha256()
        with (out/"app.jar").open("rb") as jar:
            for chunk in iter(lambda: jar.read(1024*1024), b""):
                digest.update(chunk)
        environment = out/"environment.json"
        if args.resume and json.loads(environment.read_text())["jar_sha256"] != digest.hexdigest():
            (out/"app.jar").unlink()
            raise RuntimeError("Resumed budget rounds must use the same JAR")
        if args.resume:
            environment = out / f"environment-resume-{len(rows)}.json"
        environment.write_text(json.dumps(dict(
            jar_sha256=digest.hexdigest(), jar=str(args.jar), port=args.port, vhost=args.vhost,
            target_rps=30, duration_seconds=600, preallocated_vus=int(os.environ.get("VUS", "50")),
            java=subprocess.check_output(["java", "-version"], stderr=subprocess.STDOUT, text=True).strip(),
            k6=subprocess.check_output(["k6", "version"], text=True).strip()), indent=2) + "\n")
    user=os.getenv("PERF_RABBIT_USER","guest")
    if not re.fullmatch(r"[A-Za-z0-9_-]+",user):
        raise RuntimeError("Use a simple local RabbitMQ test username")
    # Create a unique management path so the experiment never shares the default vhost.
    rabbit_admin("PUT", "vhosts/"+args.vhost, {})
    atexit.register(rabbit_admin,"DELETE","vhosts/"+args.vhost)
    rabbit_admin("PUT",f"permissions/{args.vhost}/{user}",dict(configure=".*",write=".*",read=".*"))
    os.environ["PERF_RABBIT_VHOST"]=args.vhost
    spec=importlib.util.spec_from_file_location("baseline",ROOT/"docs/run-redirect-baseline.py")
    baseline=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(baseline)
    fixture=json.loads((ROOT/"docs/performance-shortlinks.json").read_text())
    origin=ThreadingHTTPServer(("127.0.0.1",0),Origin)
    Thread(target=origin.serve_forever,daemon=True).start()
    trial=Trial(args,out,baseline,origin,fixture)
    baseline.saved_events()
    print(f"Output {out}; {len(sequence)} rounds, {len(rows)} already complete", flush=True)
    try:
        for i,(rate,rep,group) in enumerate(sequence[len(rows):],len(rows)+1):
            slug=f"{i:02d}-{rate}rps-r{rep}-{group}"
            log=out/(slug+"-backend.log")
            p=trial.start(group,log)
            ok=False
            try:
                for attempt in range(3):
                    try:
                        row = trial.run(group,rate,rep,slug,log)
                        break
                    except PreflightBusy:
                        if attempt == 2:
                            raise
                        print("Retrying preflight; k6 did not start", flush=True)
                rows.append(row)
                index.write_text(json.dumps(rows,indent=2,ensure_ascii=False)+"\n")
                if not row["rabbit_idle"]:
                    raise RuntimeError("Unsafe to proceed with leftover queue messages")
                if args.stability and (
                    row["baseline"]["k6_exit_code"] != 0
                    or row["baseline"]["dropped_iterations"] != 0
                    or row["baseline"]["rabbit_sample_errors"]
                    or row["baseline"]["rabbit_dead_peak"]
                    or row["probe_errors"]
                    or not row["mysql_delta_explained_by_test"]
                    or row["missing"] != 0
                    or row["publisher"][ROUTES[0]]["rejected"]["COUNT"]
                    or row["publisher"][ROUTES[0]]["caller.timeout"]["COUNT"]
                ):
                    raise RuntimeError(f"Stability acceptance failed. Results saved to {index}")
                ok=True
            finally:
                try:
                    if not ok or i==len(sequence):
                        trial.retire()
                finally:
                    trial.stop(p)
    finally:
        origin.shutdown()
        origin.server_close()
        (out/"app.jar").unlink(missing_ok=True)
    return 0


if __name__=="__main__":
    raise SystemExit(main())
