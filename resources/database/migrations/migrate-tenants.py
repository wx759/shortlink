"""Upgrade the 16 existing group/link shards after stopping old management writes."""
import argparse
from pathlib import Path
import re
import subprocess


SHARDS = range(16)
DDL = Path(__file__).with_name("002-tenant-tables.sql")


def union(table, columns):
    return " UNION ALL ".join(f"SELECT {columns} FROM {table}_{i}" for i in SHARDS)


def migrate(mysql, database):
    def sql(statement):
        return subprocess.run(mysql + ["--database", database], input=statement,
                              capture_output=True, text=True, check=True).stdout.strip()

    def assert_empty(label, query):
        count = sql(f"SELECT COUNT(*) FROM ({query}) violations;")
        if int(count):
            raise SystemExit(f"{label}: {count}. Resolve before continuing.")

    users = union("t_user", "id, username, del_flag")
    groups = union("t_group", "gid, username")
    assert_empty("Missing usernames", f"SELECT id FROM ({users}) u WHERE username IS NULL OR username = ''")
    assert_empty("Duplicate global user IDs", f"SELECT id FROM ({users}) u GROUP BY id HAVING COUNT(*) > 1")
    assert_empty("Duplicate usernames", f"SELECT username FROM ({users}) u GROUP BY username HAVING COUNT(*) > 1")
    assert_empty("Invalid or duplicate gids",
                 f"SELECT gid FROM ({groups}) g GROUP BY gid HAVING COUNT(*) > 1 OR gid IS NULL OR gid = ''")
    assert_empty("Groups without a user", f"""
        SELECT g.gid FROM ({groups}) g LEFT JOIN ({users}) u ON u.username = g.username WHERE u.id IS NULL
    """)
    sql(DDL.read_text())
    for shard in SHARDS:
        for table in (f"t_group_{shard}", f"t_link_{shard}"):
            columns = sql(f"SHOW COLUMNS FROM {table};").splitlines()
            existing = {row.split("\t", 1)[0]: row.split("\t")[2] for row in columns}
            changes = []
            if "tenant_id" not in existing:
                changes.append("ADD COLUMN tenant_id BIGINT NULL, ADD KEY idx_tenant_gid (tenant_id, gid)")
            if "created_by_user_id" not in existing:
                changes.append("ADD COLUMN created_by_user_id BIGINT NULL")
            if changes:
                sql(f"ALTER TABLE {table} " + ", ".join(changes) + ";")

    links = union("t_link", "gid, full_short_url, del_flag, del_time")
    routes = union("t_link_goto", "gid, full_short_url")
    assert_empty("Short links without a group", f"""
        SELECT l.full_short_url FROM ({links}) l LEFT JOIN ({groups}) g ON l.gid = g.gid WHERE g.gid IS NULL
    """)
    assert_empty("Live or recoverable links with missing route", f"""
        SELECT l.full_short_url FROM ({links}) l
        LEFT JOIN ({routes}) r ON l.gid = r.gid AND l.full_short_url = r.full_short_url
        WHERE l.del_flag = 0 AND r.full_short_url IS NULL
    """)
    group_owners = union("t_group", "gid, tenant_id, username")
    assert_empty("Short URLs historically associated with multiple owners", f"""
        SELECT l.full_short_url FROM ({links}) l JOIN ({group_owners}) g ON l.gid = g.gid
        GROUP BY l.full_short_url
        HAVING COUNT(DISTINCT COALESCE(CONCAT('tenant:', g.tenant_id), CONCAT('user:', g.username))) > 1
    """)
    assert_empty("Historical short URLs with no permanent route", f"""
        SELECT l.full_short_url FROM ({links}) l LEFT JOIN ({routes}) r ON l.full_short_url = r.full_short_url
        WHERE r.full_short_url IS NULL
    """)
    assert_empty("Duplicate route registrations", f"""
        SELECT full_short_url FROM ({routes}) r GROUP BY full_short_url HAVING COUNT(*) > 1 OR full_short_url IS NULL
    """)

    # A stable code and the unique mapping prevent a second legacy tenant on reruns.
    # Only accounts that still need a mapping are processed, retaining roles changed after cutover.
    fill = ["START TRANSACTION;", f"""
        CREATE TEMPORARY TABLE tenant_pending_legacy AS
        SELECT u.id, u.username FROM ({users}) u
        LEFT JOIN t_tenant_legacy_user m ON m.user_id = u.id
        WHERE m.user_id IS NULL
          AND NOT EXISTS (SELECT 1 FROM t_tenant_migration_state WHERE phase = 'legacy_capture');
    """, """
        INSERT INTO t_tenant (id, tenant_code, name, created_by_user_id)
        SELECT UUID_SHORT(), CONCAT('legacy-', id), LEFT(username, 64), id
        FROM tenant_pending_legacy;
        INSERT INTO t_tenant_legacy_user (user_id, username, tenant_id)
        SELECT u.id, u.username, t.id FROM tenant_pending_legacy u
        JOIN t_tenant t ON t.tenant_code = CONCAT('legacy-', u.id);
        INSERT INTO t_tenant_member (tenant_id, user_id, role, created_by_user_id)
        SELECT m.tenant_id, u.id, 'ADMIN', u.id FROM tenant_pending_legacy u
        JOIN t_tenant_legacy_user m ON m.user_id = u.id;
    """]
    for i in SHARDS:
        fill.append(f"""
            UPDATE t_group_{i} g JOIN t_tenant_legacy_user m ON g.username = m.username
            SET g.tenant_id = m.tenant_id, g.created_by_user_id = m.user_id WHERE g.tenant_id IS NULL;
        """)
    fill.append(f"""
        INSERT IGNORE INTO t_group_unique (gid)
        SELECT g.gid FROM ({groups}) g;
    """)
    owners = union("t_group", "gid, tenant_id")
    for i in SHARDS:
        fill.append(f"""
            UPDATE t_link_{i} l JOIN ({owners}) g ON g.gid = l.gid
            SET l.tenant_id = g.tenant_id WHERE l.tenant_id IS NULL;
        """)
    fill.append("INSERT IGNORE INTO t_tenant_migration_state (phase) VALUES ('legacy_capture');")
    fill.append("COMMIT;")
    sql("\n".join(fill))

    groups_with_tenant = union("t_group", "gid, tenant_id, created_by_user_id")
    links_with_tenant = union("t_link", "gid, tenant_id")
    assert_empty("Groups without tenant or creator", f"""
        SELECT g.gid FROM ({groups_with_tenant}) g LEFT JOIN t_tenant t ON t.id = g.tenant_id
        WHERE t.id IS NULL OR g.created_by_user_id IS NULL
    """)
    assert_empty("Mismatched link owners", f"""
        SELECT l.gid FROM ({links_with_tenant}) l LEFT JOIN ({owners}) g ON l.gid = g.gid
        WHERE l.tenant_id IS NULL OR g.tenant_id IS NULL OR l.tenant_id <> g.tenant_id
    """)
    for i in SHARDS:
        for table in (f"t_group_{i}", f"t_link_{i}"):
            details = sql(f"SHOW COLUMNS FROM {table} LIKE 'tenant_id';").split("\t")
            if details[2] == "YES":
                sql(f"ALTER TABLE {table} MODIFY COLUMN tenant_id BIGINT NOT NULL;")
    print("Tenant migration and ownership checks completed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--mysql", default="mysql")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=3306, type=int)
    parser.add_argument("--user", default="root")
    options = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_]+", options.database):
        parser.error("Expected a database name without punctuation")
    try:
        migrate([options.mysql, "--host", options.host, "--port", str(options.port),
                 "--user", options.user, "--batch", "--raw", "--skip-column-names"], options.database)
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.stderr) from error


if __name__ == "__main__":
    main()
