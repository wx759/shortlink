"""Smoke test a migrated, isolated aggregation instance. Creates test accounts and resources."""
import argparse
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import subprocess
from threading import Thread
from time import sleep
from urllib.parse import urlencode, urlsplit
from uuid import uuid4


ADMIN = "/api/short-link/admin/v1"
PROJECT = "/api/short-link/v1"


class Origin(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(b"<html><head><title>ShortLink tenant smoke test</title></head></html>")

    def log_message(self, *_):
        pass


def smoke(port, database=None, mysql="mysql"):
    def sql(statement):
        return subprocess.run([mysql, "-h", "127.0.0.1", "-u", "root", "-NB", database],
                              input=statement, capture_output=True, text=True, check=True).stdout.strip()

    def request(method, path, credentials=None, tenant=None, data=None, extra=None):
        conn = HTTPConnection("127.0.0.1", port, timeout=25)
        headers = dict(extra or {})
        if credentials:
            headers.update(username=credentials[0], token=credentials[1])
        if tenant:
            headers["X-Tenant-Id"] = tenant
        if data is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, body=json.dumps(data) if data is not None else None, headers=headers)
            res = conn.getresponse()
            return res.status, res.getheader("Location"), res.read()
        finally:
            conn.close()

    def call(method, path, credentials=None, tenant=None, data=None, expected=None, extra=None):
        status, _, raw = request(method, path, credentials, tenant, data, extra)
        try:
            body = json.loads(raw)
        except ValueError as exc:
            raise AssertionError(f"{method} {path.split('?')[0]} returned HTTP {status} without JSON") from exc
        if expected is None:
            assert status == 200 and body["code"] == "0", (method, path.split("?")[0], status, body)
        elif expected == "failed-write":
            assert status == 200 and body.get("code") not in ("0", "B100000"), (method, path, status, body)
        elif expected == "rejected":
            assert status < 500 and body.get("code") not in ("0", "B000001", "B100000"), (method, path, status, body)
        else:
            assert status == expected, (method, path, status, body)
        return body.get("data")

    tag = uuid4().hex[:8]
    accounts = []
    for index in range(3):
        username = f"ten{tag}{index}"
        password = f"T{uuid4().hex[:12]}!"
        call("POST", ADMIN+"/user", data={"username": username, "password": password, "realName": username})
        session = call("POST", ADMIN+"/user/login", data={"username": username, "password": password})
        accounts.append((username, session["token"]))
        assert call("GET", ADMIN+"/tenant/mine", accounts[-1]) == []
    owner_a, owner_b, member = accounts
    tenant_a = call("POST", ADMIN+"/tenant", owner_a, data={"name": "Tenant A"})["tenantId"]
    tenant_b = call("POST", ADMIN+"/tenant", owner_b, data={"name": "Tenant B"})["tenantId"]
    call("GET", ADMIN+"/group", member, tenant_a, expected=403)
    for owner, tenant in ((owner_a, tenant_a), (owner_b, tenant_b)):
        call("POST", ADMIN+"/tenant/member", owner, tenant, {"username": member[0]})
        call("POST", ADMIN+"/tenant/member", owner, tenant, {"username": member[0]})
        assert len(call("GET", ADMIN+"/tenant/member", owner, tenant)) == 2
    membership = call("GET", ADMIN+"/tenant/mine", member)
    assert {t["tenantId"]: t["role"] for t in membership} == {tenant_a: "MEMBER", tenant_b: "MEMBER"}
    call("POST", ADMIN+"/tenant/member", member, tenant_a, {"username": owner_b[0]}, expected="rejected")
    call("GET", ADMIN+"/group", tenant=tenant_a, expected=401, extra={"username": owner_a[0], "userId": "1", "role": "ADMIN"})
    call("GET", PROJECT+"/page?gid=none", tenant=tenant_a, expected=401)
    # The existing Admin group list calls Project via Feign, including on the same port.
    gid_a, = [group["gid"] for group in call("GET", ADMIN+"/group", member, tenant_a)]
    gid_b, = [group["gid"] for group in call("GET", ADMIN+"/group", member, tenant_b)]
    call("GET", PROJECT+"/page?"+urlencode({"gid": gid_b}), member, tenant_a, expected="rejected")
    call("PUT", ADMIN+"/group", member, tenant_a, {"gid": gid_b, "name": "Rejected"}, expected="rejected")

    origin = ThreadingHTTPServer(("127.0.0.1", 0), Origin)
    Thread(target=origin.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{origin.server_port}/"
        payload = {"gid": gid_b, "originUrl": url, "createdType": 1, "validDateType": 0, "describe": "tenant smoke"}
        call("POST", PROJECT+"/create", member, tenant_a, payload, expected="rejected")
        # Create endpoints share the existing Sentinel per-second rule.
        sleep(1.1)
        link = call("POST", ADMIN+"/create", member, tenant_b, payload)["fullShortUrl"]
        full = link.removeprefix("http://")
        call("GET", ADMIN+"/page?"+urlencode({"gid": gid_b, "current": 1, "size": 10}), member, tenant_b)
        status, target, _ = request("GET", urlsplit(link).path)
        assert status == 302 and target == url, (status, target)
        mixed = urlencode({"gid": gid_a, "fullShortUrl": full, "enableStatus": 0, "current": 1, "size": 10,
                           "startDate": "2026-01-01 00:00:00", "endDate": "2027-01-01 00:00:00"})
        call("GET", PROJECT+"/stats/access-record?"+mixed, member, tenant_a, expected="rejected")
        valid = mixed.replace("gid="+gid_a, "gid="+gid_b)
        call("GET", PROJECT+"/stats/access-record?"+valid, member, tenant_b)
        call("GET", PROJECT+"/stats/group?"+valid, member, tenant_b)
        update = {**payload, "originGid": gid_b, "gid": gid_a, "fullShortUrl": full}
        call("POST", PROJECT+"/update", member, tenant_b, update, expected="rejected")
        recycle = {"gid": gid_b, "fullShortUrl": full}
        call("POST", PROJECT+"/recycle-bin/save", member, tenant_a, recycle, expected="rejected")
        call("POST", ADMIN+"/recycle-bin/save", member, tenant_b, recycle)
        call("GET", PROJECT+"/recycle-bin/page?"+urlencode({"gidList": gid_b, "current": 1, "size": 10}), member, tenant_b)
        call("POST", ADMIN+"/recycle-bin/recover", member, tenant_b, recycle)
        call("POST", ADMIN+"/group", owner_b, tenant_b, {"name": "Second group"})
        gid_second = next(group["gid"] for group in call("GET", ADMIN+"/group", member, tenant_b)
                          if group["gid"] != gid_b)
        call("POST", PROJECT+"/update", member, tenant_b, {**update, "gid": gid_second})
        status, target, _ = request("GET", urlsplit(link).path)
        assert status == 302 and target == url, (status, target)
        if database:
            marker = f"rollback {tag}"
            rejected_link = {**payload, "describe": marker}
            created_triggers = []
            try:
                for shard in range(16):
                    trigger = f"tenant_test_fail_route_{shard}"
                    sql(f"CREATE TRIGGER {trigger} BEFORE INSERT ON t_link_goto_{shard} FOR EACH ROW "
                        "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test route insert failure';")
                    created_triggers.append(trigger)
                sleep(1.1)
                call("POST", PROJECT+"/create", member, tenant_b, rejected_link, expected="failed-write")
                call("POST", PROJECT+"/create/by-lock", member, tenant_b, rejected_link, expected="failed-write")
                batch = call("POST", PROJECT+"/create/batch", member, tenant_b,
                             {**payload, "originUrls": [url], "describes": [marker]})
                assert batch["total"] == 0, batch
                query = " UNION ALL ".join(
                    f"SELECT 1 FROM t_link_{shard} WHERE `describe` = '{marker}'" for shard in range(16))
                assert sql(f"SELECT COUNT(*) FROM ({query}) residual;") == "0"
            finally:
                for trigger in created_triggers:
                    sql(f"DROP TRIGGER {trigger};")
            print("PASS: forced second INSERT failure rolls back ordinary, locked and batch link creation")
    finally:
        origin.shutdown()
        origin.server_close()

    entries = call("GET", ADMIN+"/tenant/member", owner_a, tenant_a)
    admin_id = next(row["userId"] for row in entries if row["username"] == owner_a[0])
    member_id = next(row["userId"] for row in entries if row["username"] == member[0])
    call("DELETE", ADMIN+f"/tenant/member/{admin_id}", owner_a, tenant_a, expected="rejected")
    call("PUT", ADMIN+f"/tenant/member/{member_id}/role", owner_a, tenant_a, {"role": "ADMIN"})
    assert {row["tenantId"]: row["role"] for row in call("GET", ADMIN+"/tenant/mine", member)} == {
        tenant_a: "ADMIN", tenant_b: "MEMBER"
    }
    call("DELETE", ADMIN+f"/tenant/member/{member_id}", owner_a, tenant_a)
    call("GET", ADMIN+"/group", member, tenant_a, expected=403)
    call("GET", ADMIN+"/group", member, tenant_b)
    print("PASS: registration, 0/1/multi-tenant login, roles, Feign, direct auth, "
          "tenant isolation, statistics, redirects, recycle bin, last admin and revocation")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", required=True, type=int)
    parser.add_argument("--database", help="disposable shortlink_tenant_it_* DB for fault injection")
    parser.add_argument("--mysql", default="mysql")
    args = parser.parse_args()
    if args.database and not re.fullmatch(r"shortlink_tenant_it_[a-zA-Z0-9_]+", args.database):
        parser.error("Fault injection requires a disposable shortlink_tenant_it_* database")
    smoke(args.port, args.database, args.mysql)
