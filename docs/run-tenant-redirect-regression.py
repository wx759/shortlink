"""Compare public redirects in pre-tenant and migrated aggregation JARs on local isolated services."""
import argparse
import concurrent.futures
from contextlib import contextmanager
from datetime import datetime
import hashlib
from http.server import ThreadingHTTPServer
import importlib.util
import json
import os
import re
from pathlib import Path
import socket
import tempfile
import shutil
import subprocess
from threading import Event, Thread
import time
from urllib.parse import urlsplit
from uuid import uuid4

root = Path(__file__).resolve().parent.parent
parser = argparse.ArgumentParser(description=__doc__)
mode = parser.add_mutually_exclusive_group(required=True)
mode.add_argument("--baseline-jar", type=Path)
mode.add_argument("--final-plan", action="store_true", help="Run the cache and queue pairs in performance-test-plan.md")
parser.add_argument("--vus", type=int, default=50)
parser.add_argument("--candidate-jar", type=Path, default=root/"aggregation/target/shortlink-aggregation.jar")
parser.add_argument("--port", type=int, default=18095)
parser.add_argument("--redis-port", type=int, default=16385)
options = parser.parse_args()
candidate = options.candidate_jar.resolve()
jars = {"a": candidate if options.final_plan else options.baseline_jar.resolve(), "b": candidate}
if options.vus < 1:
    parser.error("VU count must be positive")
for jar in jars.values():
    if not jar.is_file():
        parser.error(f"JAR not found: {jar}")
port, redis_port = options.port, options.redis_port
if min(port, redis_port) < 1024 or max(port, redis_port) > 65535 or port == redis_port:
    parser.error("Choose distinct unprivileged ports")
for local_port in (port, redis_port):
    with socket.socket() as probe:
        try:
            probe.bind(("127.0.0.1", local_port))
        except OSError as exc:
            parser.error(f"Dedicated port {local_port} is unavailable: {exc}")
stamp = datetime.now().astimezone().strftime("%Y%m%d-%H%M%S")
suite = "final-performance-comparison" if options.final_plan else "tenant-redirect-regression"
out = root/"docs/performance-results"/suite/stamp
out.mkdir(parents=True)
work = Path(tempfile.mkdtemp(prefix="shortlink-tenant-regression-"))
token = uuid4().hex[:10]
dbs = {key:f"shortlink_tenant_it_{token}_{key}" for key in ("a","b")}
dbcli = os.getenv("PERF_MYSQL_BIN_DIR", "/opt/homebrew/opt/mysql@8.0/bin")
my_env = {**os.environ, "MYSQL_PWD": os.getenv("PERF_MYSQL_PASSWORD", "root")}
seed = work/"seed.rdb"
config = (root/"aggregation/src/main/resources/shardingsphere-config-dev.yaml").read_text()
redis_pwd = "local-tenant-bench"
redis_env = {**os.environ,"REDISCLI_AUTH":redis_pwd}

def module(name, prefix):
    spec = importlib.util.spec_from_file_location(name, root/"docs"/prefix)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value
helper = module("trial_helper","run-rabbitmq-queue-ab.py")
sampler = module("baseline_helper","run-redirect-baseline.py")
analysis = module("publish_trace_analysis","analyze-rabbitmq-publish-timeout.py")

def sql(args, **kwargs):
    return subprocess.run([f"{dbcli}/mysql","-h","127.0.0.1","-uroot",*args],env=my_env,check=True,**kwargs)

def count(which):
    return int(sql([dbs[which],"-NB","-e","SELECT COUNT(*) FROM t_link_stats_event_dedup"],
                   capture_output=True,text=True).stdout)

def start(command, log, env=None):
    with log.open("w") as f:
        return subprocess.Popen(command,stdout=f,stderr=subprocess.STDOUT,env=env)

def stop(proc):
    if proc and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

def redis(*cmd):
    return subprocess.check_output(["redis-cli","-p",str(redis_port),"-e","--raw",*cmd],env=redis_env,text=True).strip()

@contextmanager
def app(which, tag, restore, local_cache=True, capacity=64, trace=False):
    vhost = f"shortlink-tenant-it-{token}-{tag}"
    assert helper.rabbit_admin("GET","vhosts/"+vhost)==404
    helper.rabbit_admin("PUT","vhosts/"+vhost,{})
    redis_server = java = None
    try:
        user = os.getenv("PERF_RABBIT_USER","guest")
        helper.rabbit_admin("PUT",f"permissions/{vhost}/{user}",dict(configure=".*",write=".*",read=".*"))
        sampler.RABBIT_API = "http://127.0.0.1:15672/api/queues/"+vhost
        round_path = work/tag
        round_path.mkdir()
        if restore:
            shutil.copyfile(seed,round_path/"dump.rdb")
        redis_server=start(["redis-server","--bind","127.0.0.1","--port",str(redis_port),"--requirepass",redis_pwd,
                            "--dir",str(round_path),"--save","","--appendonly","no"],out/(tag+"-redis.log"))
        deadline=time.monotonic()+5
        while time.monotonic()<deadline and redis_server.poll() is None:
            try:
                if redis("PING")=="PONG":
                    break
            except subprocess.CalledProcessError:
                time.sleep(.1)
        else:
            raise RuntimeError("Isolated Redis failed to start")
        conf=round_path/"sharding.yaml"
        conf.write_text(config.replace("3306/link?",f"3306/{dbs[which]}?"))
        env={**os.environ,"SHORT_LINK_STATS_TRANSPORT":"rabbitmq",
             "RABBITMQ_USER":user,"RABBITMQ_PASSWORD":os.getenv("PERF_RABBIT_PASSWORD","guest")}
        java=start(["java","-jar",str(jars[which]),"--spring.profiles.active=local",
                    f"--server.port={port}","--server.address=127.0.0.1",
                    f"--spring.datasource.url=jdbc:shardingsphere:absolutepath:{conf}",
                    f"--spring.data.redis.port={redis_port}",f"--spring.data.redis.password={redis_pwd}",
                    f"--spring.rabbitmq.virtual-host={vhost}",f"--short-link.domain.default=127.0.0.1:{port}",
                    "--short-link.flow-limit.enable=false","--short-link.stats.locale.mode=fixed",
                    f"--short-link.redirect-cache.local.enabled={str(local_cache).lower()}","--short-link.redirect-cache.local.ttl-seconds=5",
                    "--short-link.stats.rabbitmq.publish-workers=4",f"--short-link.stats.rabbitmq.publish-queue-capacity={capacity}",
                    "--short-link.stats.rabbitmq.publish-budget-ms=250",
                    "--short-link.goto-domain.white-list.enable=false",
                    "--mybatis-plus.configuration.log-impl=org.apache.ibatis.logging.nologging.NoLoggingImpl",
                    "--logging.level.ShardingSphere-SQL=OFF",
                    *([f"--short-link.stats.rabbitmq.publish-trace-file={out/(tag+'-trace.jsonl')}",
                       "--logging.level.com.nageoffer.shortlink.project.mq.consumer.RabbitShortLinkStatsConsumer=DEBUG"]
                      if trace else [])],out/(tag+"-backend.log"),env)
        deadline=time.monotonic()+30
        while time.monotonic()<deadline and java.poll() is None:
            try:
                if request("/actuator/health")[0]==200:
                    break
            except OSError:
                pass
            time.sleep(.25)
        else:
            raise RuntimeError(f"Aggregation failed to start: {tag}")
        yield round_path
    finally:
        stop(java)
        stop(redis_server)
        helper.rabbit_admin("DELETE","vhosts/"+vhost)

def request(path, data=None, headers=None):
    return helper.request(port,path,data,headers)

def setup():
    for db in dbs.values():
        sql(["-e",f"CREATE DATABASE {db} CHARACTER SET utf8mb4"])
    for source in ("link.sql","link-data.sql"):
        with (root/"resources/database"/source).open() as f:
            sql([dbs["a"]],stdin=f)
    sql([dbs["a"],"-e","INSERT IGNORE INTO t_group_unique (gid) SELECT gid FROM t_group_15"])
    gid=sql([dbs["a"],"-NB","-e","SELECT gid FROM t_group_15 WHERE username='admin' LIMIT 1"],capture_output=True,text=True).stdout.strip()
    if options.final_plan:
        subprocess.run(["python3",str(root/"resources/database/migrations/migrate-tenants.py"),"--database",dbs["a"],
                        "--mysql",f"{dbcli}/mysql"],env=my_env,check=True)
    with app("a","seed",False) as seed_dir:
        origins=[f"http://127.0.0.1:{origin.server_port}/?item={i}" for i in range(101)]
        headers = None
        if options.final_plan:
            username = "admin"
            login = json.loads(request("/api/short-link/admin/v1/user/login",
                                       {"username": username, "password": "admin123456"})[2])
            headers = {"username": username, "token": login["data"]["token"]}
            tenants = json.loads(request("/api/short-link/admin/v1/tenant/mine", headers=headers)[2])
            tenant, = tenants["data"]
            headers["X-Tenant-Id"] = tenant["tenantId"]
        status, _, raw=request("/api/short-link/v1/create/batch",dict(gid=gid, originUrls=origins,
                describes=["tenant regression"]*101,createdType=1,validDateType=0), headers=headers)
        result=json.loads(raw)
        assert status==200 and result["code"]=="0" and result["data"]["total"]==101,(status,result.get("message"),(result.get("data") or {}).get("total"))
        data=result["data"]["baseLinkInfos"]
        links=[dict(shortUrl=row["fullShortUrl"],expectedLocation=row["originUrl"],
                    trafficClass="hot" if i<20 else "other") for i,row in enumerate(data)]
        assert [row["expectedLocation"] for row in links]==origins
        (out/"performance-shortlinks.json").write_text(json.dumps({"links":links[:100]},indent=2)+"\n")
        assert redis("SAVE")=="OK"
        shutil.copyfile(seed_dir/"dump.rdb",seed)
    with (work/"seed.sql").open("w") as f:
        subprocess.run([f"{dbcli}/mysqldump","-h","127.0.0.1","-uroot","--no-tablespaces",dbs["a"]],
                       stdout=f,env=my_env,check=True)
    with (work/"seed.sql").open() as f:
        sql([dbs["b"]],stdin=f)
    if not options.final_plan:
        subprocess.run(["python3",str(root/"resources/database/migrations/migrate-tenants.py"),"--database",dbs["b"],
                        "--mysql",f"{dbcli}/mysql"],env=my_env,check=True)
    shutil.copyfile(root/"docs/redirect-mixed-baseline.js",out/"redirect-mixed-baseline.js")
    return links

def snapshot(tag, stage):
    status,_,raw=request("/actuator/prometheus")
    assert status==200
    (out/f"{tag}-{stage}.prom").write_bytes(raw)
    return raw.decode()

def wait_idle():
    last_at=time.monotonic()
    for _ in range(40):
        queue=sampler.queue_snapshot()
        raw=request("/actuator/prometheus")[2].decode()
        pool=helper.Trial.pool_from_prometheus(raw)
        if helper.Trial.empty(queue) and pool["active"]==pool["queued"]==0:
            return queue,pool,round(time.monotonic()-last_at,3)
        time.sleep(.5)
    raise RuntimeError("Queue/pool did not drain")

def hit(link):
    status,location,_=request(urlsplit(link["shortUrl"]).path)
    assert status==302 and location==link["expectedLocation"]

def get_counts(raw):
    match=("cache_gets_total","shortlink_redirect_redis_lookups_total","shortlink_redirect_mysql_lookups_total",
           "shortlink_stats_publish_success_total","shortlink_stats_publish_failure_total",
           "shortlink_stats_publish_rejected_total","shortlink_stats_publish_caller_timeout_total",
           "shortlink_stats_publish_confirm_timeout_total","shortlink_stats_publish_submitted_total")
    return {line.rsplit(" ",1)[0]:float(line.rsplit(" ",1)[1]) for line in raw.splitlines() if line.startswith(match)}

def sample_round(samples, stopped):
    while not stopped.is_set():
        start = time.monotonic()
        try:
            queue = sampler.queue_snapshot()
            pool = helper.Trial.pool_from_prometheus(request("/actuator/prometheus")[2].decode())
            samples.append({"queue": queue, "pool": pool})
        except (RuntimeError, OSError) as error:
            samples.append({"error": str(error)})
        stopped.wait(max(0, 1 - (time.monotonic() - start)))

def reconcile(trace, started, db, log, log_offset, row):
    events = list(analysis.trace_events(trace, started))
    event_ids = {event[0]["eventId"] for event in events}
    if len(event_ids) != len(events) or any(not re.fullmatch(r"[0-9a-f-]{36}", event) for event in event_ids):
        raise RuntimeError("Unexpected publish event IDs")
    ids = sorted(event_ids)
    present = set()
    for index in range(0, len(ids), 500):
        batch = ",".join("'" + event + "'" for event in ids[index:index+500])
        response = sql([db,"-NB","-e",f"SELECT event_id FROM t_link_stats_event_dedup WHERE event_id IN ({batch})"],
                       capture_output=True,text=True).stdout
        present.update(response.splitlines())
    duplicates, consumer_ids = [], set()
    with log.open() as stream:
        stream.seek(log_offset)
        for line in stream:
            match = re.search(r"统计消息已确认，eventId=([0-9a-f-]{36}), applied=(true|false),", line)
            if match:
                event, applied = match.groups()
                consumer_ids.add(event)
                if applied == "false":
                    duplicates.append(event)
    outcomes = [analysis.event_outcome(event, event[0]["eventId"] in present) for event in events]
    missing = [event for event in outcomes if not event["landed"]]
    failure = [event for event in outcomes if event["caller_result"] == "CALLER_FINAL_FAILURE"]
    if present != consumer_ids or len(present) != row["landed"]:
        raise RuntimeError("MySQL count, traced IDs and consumer confirmations did not reconcile")
    trace.with_name(trace.name.replace("-trace.jsonl","-event-audit.json")).write_text(json.dumps(
        dict(expected_ids=ids,present_ids=sorted(present),missing=missing,duplicates=duplicates,failures=failure),
        indent=2,ensure_ascii=False)+"\n")
    return dict(generated=len(ids),landed=len(present),missing=row["request"]-len(present),
                duplicate_deliveries=len(duplicates),failed_but_landed=sum(e["landed"] for e in failure))

def run_round(which, scenario, repeat, links, attempt=1):
    tag=f"{which}-{scenario}-{repeat}" + (f"-retry{attempt}" if attempt > 1 else "")
    trace = scenario == "queue"
    capacity = (0 if which == "a" else 64) if trace else (0 if scenario == "cache" else 64)
    local_cache = scenario != "cache" or which == "b"
    rate = 30 if trace else 20
    duration = {"queue":600, "cache":120}.get(scenario, 30)
    with app(which,tag,True,local_cache,capacity,trace):
        if options.final_plan:
            hit(links[100])
            wait_idle()
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as workers:
            for _ in range(5):
                list(workers.map(hit,[links[100]]*8))
                time.sleep(.1)
        _,pool,_=wait_idle()
        assert pool["pool_size"]==4 and pool["remaining"]==capacity
        assert redis("EXISTS",*["short-link:goto:"+x["shortUrl"].removeprefix("http://") for x in links[:100]])=="100"
        time.sleep(5.5)
        before_db=count(which)
        before=snapshot(tag,"before")
        baseline_queue=sampler.queue_snapshot()
        assert helper.Trial.empty(baseline_queue)
        backend_log=out/(tag+"-backend.log")
        with backend_log.open() as stream:
            stream.seek(0, os.SEEK_END)
            log_offset=stream.tell()
        raw_summary=out/(tag+"-k6.json")
        command=["k6","run","--quiet","--summary-export",str(raw_summary),
                 "-e",f"RATE={rate}","-e",f"DURATION={duration}s","-e",f"VUS={options.vus}"]
        if scenario=="hot":
            command += ["-e",f"SHORT_URL={links[0]['shortUrl']}","-e",f"EXPECTED_LOCATION={links[0]['expectedLocation']}"]
            script=root/"performance/redirect-baseline.js"
        else:
            script=out/"redirect-mixed-baseline.js"
        stopped,samples=Event(),[]
        thread=Thread(target=sample_round,args=(samples,stopped),daemon=True)
        if options.final_plan:
            thread.start()
        print(f"Start {tag}: {rate} RPS, {duration}s, L1 {local_cache}, capacity {capacity}",flush=True)
        started=datetime.now().astimezone()
        try:
            run=subprocess.run(command+[str(script)],capture_output=True,text=True)
            (out/(tag+"-k6.log")).write_text(run.stdout+run.stderr)
            queue,_,drain=wait_idle()
        finally:
            stopped.set()
            if options.final_plan:
                thread.join()
                (out/(tag+"-samples.json")).write_text(json.dumps(samples,indent=2)+"\n")
        time.sleep(1)
        after=snapshot(tag,"after")
        after_db=count(which)
        metrics=json.loads(raw_summary.read_text())["metrics"]
        old,new=get_counts(before),get_counts(after)
        row=dict(tag=tag,scenario=scenario,group=which,repeat=repeat,candidate_attempt=attempt,rate=rate,
                 duration=duration,local_cache=local_cache,capacity=capacity,code=run.returncode,
                 request=metrics["http_reqs"]["count"],checks=metrics["checks"]["value"],
                 dropped=metrics["dropped_iterations"]["count"],http_failed=metrics["http_req_failed"]["value"],
                 latency_ms={q:metrics["http_req_duration"][q] for q in ("med","p(95)","p(99)")},
                 landed=after_db-before_db,drain_candidate_seconds=drain,baseline_queue=baseline_queue,
                 final_queue=queue,metric_delta={k:v-old.get(k,0) for k,v in new.items()})
    if trace:
        row["event_audit"]=reconcile(out/(tag+"-trace.jsonl"),started,dbs[which],backend_log,log_offset,row)
    print(row["tag"],row["request"],row["latency_ms"],"landed",row["landed"],flush=True)
    return row

def sha(path):
    with path.open("rb") as f:
        digest=hashlib.sha256()
        for block in iter(lambda:f.read(1024**2),b""):
            digest.update(block)
        return digest.hexdigest()

origin=ThreadingHTTPServer(("127.0.0.1",0),helper.Origin)
Thread(target=origin.serve_forever,daemon=True).start()
print(out,flush=True)
(out/"environment.json").write_text(json.dumps(dict(date=stamp,jars={k:sha(v) for k,v in jars.items()},
    suite=suite, vus=options.vus, java=subprocess.check_output(["java","-version"],stderr=subprocess.STDOUT,text=True),
    k6=subprocess.check_output(["k6","version"],text=True),database_names=dbs),indent=2)+"\n")
try:
    links=setup()
    rows=[]
    comparisons = ([("cache",1,"ab"),("cache",2,"ba"),("cache",3,"ab"),("queue",1,"ab")]
                   if options.final_plan else [(scenario,repeat,pair)
                   for repeat,pair in ((1,"ab"),(2,"ba")) for scenario in ("hot","mixed")])
    for scenario, repeat, pair in comparisons:
        for attempt in (1,2):
            comparison = []
            for which in pair:
                result = run_round(which,scenario,repeat,links,attempt)
                rows.append(result)
                comparison.append(result)
                (out/"summary.json").write_text(json.dumps(rows,indent=2)+"\n")
            if all(row["code"] == 0 and row["checks"] == 1 and row["dropped"] == 0 for row in comparison):
                break
            if not options.final_plan or attempt == 2:
                raise SystemExit(f"k6 correctness or arrival threshold failed. Results saved to {out}")
            if any(row["dropped"] for row in comparison):
                options.vus *= 2
            print(f"Retrying entire {scenario} pair {repeat} with {options.vus} VUs",flush=True)
finally:
    origin.shutdown()
    origin.server_close()
    shutil.rmtree(work)
