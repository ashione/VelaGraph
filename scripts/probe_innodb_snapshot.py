"""Check a two-page InnoDB snapshot against one real, subsequent binlog transaction."""
import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import pwd
import re
import subprocess
import tempfile
import time

import pymysql


OLD = ((1, 110), (2, 90))
NEW = ((1, 85), (2, 115))


def require(condition, message):
    if not condition:
        raise ValueError(message)


class ContentMismatch(ValueError):
    pass


def check_contents(rows, expected):
    if rows != expected:
        raise ContentMismatch(f"expected {expected}, got {rows}")


def connect(socket, user):
    return pymysql.connect(unix_socket=str(socket), user=user, autocommit=True,
                           connect_timeout=3, read_timeout=10, write_timeout=10)


@contextmanager
def instance(root, prefix):
    require(os.geteuid() != 0, "run the disposable source as a non-root user")
    user = pwd.getpwuid(os.getuid()).pw_name
    data, socket = root / "data", root / "db.sock"
    subprocess.run([prefix / "bin/mariadb-install-db", "--no-defaults", "--force",
                    f"--basedir={prefix}", f"--datadir={data}", "--skip-test-db",
                    "--auth-root-authentication-method=socket", f"--auth-root-socket-user={user}"],
                   cwd=root, check=True, timeout=90, stdout=subprocess.DEVNULL)
    with (root / "server.log").open("w") as log:
        proc = subprocess.Popen([prefix / "sbin/mariadbd", "--no-defaults",
                                 f"--basedir={prefix}", f"--datadir={data}",
                                 f"--socket={socket}", f"--pid-file={root / 'db.pid'}",
                                 "--skip-networking", "--skip-name-resolve", "--server-id=17",
                                 f"--log-bin={data / 'probe-bin'}", "--binlog-format=ROW",
                                 "--binlog-row-image=FULL", f"--tmpdir={root}"],
                                cwd=root, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 30
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    with connect(socket, user):
                        break
                except pymysql.err.OperationalError:
                    time.sleep(0.05)
            else:
                raise RuntimeError((root / "server.log").read_text()[-3000:])
            yield socket, user, data
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def query(cursor, sql, args=None):
    cursor.execute(sql, args)
    return cursor.fetchall()


def snapshot_position(cursor):
    status = dict(query(cursor, "SHOW SESSION STATUS WHERE Variable_name IN "
                        "('Binlog_snapshot_file','Binlog_snapshot_position')"))
    return status["Binlog_snapshot_file"], int(status["Binlog_snapshot_position"])


def begin_snapshot(cursor):
    cursor.execute("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    cursor.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")
    return snapshot_position(cursor)


def master_position(cursor):
    name, offset, *_ = query(cursor, "SHOW MASTER STATUS")[0]
    return name, int(offset)


def page(cursor, after):
    return query(cursor, "SELECT id, amount FROM probe.balance WHERE id > %s ORDER BY id LIMIT 1",
                 (after,))


class UnsupportedBinlogGroup(ValueError):
    pass


def dump_log(prefix, path, start, stop=None):
    options = [f"--start-position={start}"]
    if stop is not None:
        options.append(f"--stop-position={stop}")
    return subprocess.run([prefix / "bin/mariadb-binlog", "--no-defaults",
                           "--verify-binlog-checksum", "--base64-output=DECODE-ROWS",
                           "--verbose", *options, path],
                          capture_output=True, text=True, check=True, timeout=30).stdout


def decode_binlog(prefix, data, cut, end):
    for name, offset in (cut, end):
        require(re.fullmatch(r"probe-bin\.[0-9]{6}", name) and offset >= 4,
                f"invalid fixture coordinate {(name, offset)}")
    start = cut[1]
    if cut[0] != end[0]:
        # Only cross when the very next event at the durable offset is a real
        # Rotate, ends at EOF, and names exactly the successor being opened.
        old = data / cut[0]
        tail = dump_log(prefix, old, start)
        rotate = rf"^# at {start}\n#[^\n]*?end_log_pos {old.stat().st_size}\b[^\n]*?Rotate to {re.escape(end[0])}\s+pos:\s*4\s*$"
        require(int(end[0][-6:]) == int(cut[0][-6:]) + 1 and re.search(rotate, tail, re.M),
                "missing rotation at the acknowledged transaction boundary")
        start = 4
    require(start < end[1], f"empty or reversed interval {cut} -> {end}")
    decoded = dump_log(prefix, data / end[0], start, end[1])
    # Parse only the complete ROW/FULL images supported by this fixture.
    image = re.compile(r"### UPDATE `probe`\.`balance`\n### WHERE\n###   @1=(\d+)\n"
                       r"###   @2=(-?\d+)\n### SET\n###   @1=(\d+)\n###   @2=(-?\d+)\n")
    groups = list(re.finditer(r"^#.*?\bGTID (\d+-\d+-\d+)\b(.*)$", decoded, re.M))
    if len(groups) != 1 or "trans" not in groups[0][2].split():
        raise UnsupportedBinlogGroup("interval must contain exactly one transactional GTID")
    commits = list(re.finditer(r"^#.*?end_log_pos (\d+).*?\bXid = (\d+).*$", decoded, re.M))
    require(len(commits) == 1 and int(commits[0][1]) == end[1],
            f"expected one transaction ending at {end}, decoded XIDs: {[(m[1], m[2]) for m in commits]}; "
            f"event headers: {[line for line in decoded.splitlines() if 'end_log_pos' in line]}")
    body = decoded[groups[0].end():commits[0].start()]
    row_lines = [line for line in decoded.splitlines() if line.startswith("###")]
    body_lines = [line for line in body.splitlines() if line.startswith("###")]
    require(row_lines == body_lines, "row images outside the transaction")
    payload = "\n".join(body_lines) + "\n"
    changes = []
    for key in [1, 2]:
        match = image.match(payload)
        require(match is not None, "incomplete or unsupported source row")
        before_id, before, after_id, after = map(int, match.groups())
        require(key == before_id == after_id, "unexpected row identity")
        changes.append([key, before, after])
        payload = payload[match.end():]
    require(not payload, "extra source rows")
    return dict(cut=list(cut), end=list(end), gtid=groups[0][1], xid=commits[0][2], rows=changes)


def probe(prefix, socket, user, data):
    with ExitStack() as stack:
        def client():
            return stack.enter_context(stack.enter_context(connect(socket, user)).cursor())
        writer, pinned, restarted = client(), client(), client()
        server = query(writer, "SELECT VERSION()")[0][0]
        writer.execute("CREATE DATABASE probe")
        writer.execute("CREATE TABLE probe.balance (id INT PRIMARY KEY, amount INT NOT NULL) ENGINE=InnoDB")
        engine = query(writer, "SELECT ENGINE FROM information_schema.tables "
                               "WHERE table_schema='probe' AND table_name='balance'")
        require(engine == (("InnoDB",),), f"unexpected engine {engine}")
        writer.execute("INSERT INTO probe.balance VALUES (1,110),(2,90)")
        cut = master_position(writer)
        opening = begin_snapshot(pinned)
        require(opening == cut and begin_snapshot(restarted) == cut,
                "reader snapshots do not match seed commit")
        first, bad_first = page(pinned, 0), page(restarted, 0)
        check_contents(first, OLD[:1])
        check_contents(bad_first, OLD[:1])

        writer.execute("START TRANSACTION")
        writer.execute("UPDATE probe.balance SET amount=85 WHERE id=1")
        writer.execute("UPDATE probe.balance SET amount=115 WHERE id=2")
        writer.execute("COMMIT")
        end = master_position(writer)
        pinned_cut = snapshot_position(pinned)
        require(pinned_cut == cut and pinned_cut != end, "pinned binlog cut followed the writer")
        frozen = first + page(pinned, first[-1][0])
        check_contents(frozen, OLD)
        require(not page(pinned, 2), "unexpected third row")
        seal_count = query(pinned, "SELECT COUNT(*) FROM probe.balance")[0][0]
        closing = snapshot_position(pinned)
        require(closing == opening, "scan ended on a different source cut")
        restarted.execute("COMMIT")
        require(begin_snapshot(restarted) == end, "fresh reader did not see the writer commit")
        mixed = bad_first + page(restarted, bad_first[-1][0])
        check_contents(mixed, (OLD[0], NEW[1]))
        try:
            check_contents(mixed, OLD)
        except ContentMismatch:
            pass
        else:
            raise ValueError("the independent content check accepted a split snapshot")
        fresh = query(restarted, "SELECT id, amount FROM probe.balance ORDER BY id")
        check_contents(fresh, NEW)
        delivery = decode_binlog(prefix, data, cut, end)
        check_contents(delivery['rows'], [[1, 110, 85], [2, 90, 115]])
        return dict(server=server, engine="InnoDB", frozen=frozen, rejected_mixed=mixed,
                    fresh=fresh, snapshot_cut=opening, pinned_cut_after_write=pinned_cut,
                    closing_cut=closing, snapshot_count=seal_count,
                    writer_commit=end, gtid=delivery["gtid"], xid=delivery["xid"])


def rotate_and_commit(socket, user, cut):
    with connect(socket, user) as conn, conn.cursor() as writer:
        require(master_position(writer) == cut, "source moved before rotation")
        writer.execute("FLUSH BINARY LOGS")
        writer.execute("START TRANSACTION")
        writer.execute("UPDATE probe.balance SET amount=70 WHERE id=1")
        writer.execute("UPDATE probe.balance SET amount=130 WHERE id=2")
        writer.execute("COMMIT")
        watermark = master_position(writer)
        require(watermark[0] != cut[0], "source did not rotate")
        # SHOW MASTER STATUS can include a post-rotation Binlog_checkpoint
        # after the XID. Take the actual commit end from server event metadata
        # and independently require the offline row decoder to agree with it.
        events = query(writer, "SHOW BINLOG EVENTS IN %s LIMIT 32", (watermark[0],))
        xids = [row[4] for row in events if row[2] == "Xid"]
        require(len(events) < 32 and len(xids) == 1 and xids[0] <= watermark[1],
                f"ambiguous rotated commit: {[(row[2], row[4]) for row in events]}")
        end = (watermark[0], xids[0])
        rows = query(writer, "SELECT id, amount FROM probe.balance ORDER BY id")
        check_contents(rows, ((1, 70), (2, 130)))
        return end, watermark, rows


def reject_ddl_span(prefix, socket, user, data, cut):
    # A DDL GTID has no row images or XID. It must not be swallowed by the next transaction.
    with connect(socket, user) as conn, conn.cursor() as writer:
        writer.execute("CREATE TABLE probe.marker (id INT PRIMARY KEY) ENGINE=InnoDB")
        after_ddl = master_position(writer)
        writer.execute("START TRANSACTION")
        writer.execute("UPDATE probe.balance SET amount=110 WHERE id=1")
        writer.execute("UPDATE probe.balance SET amount=90 WHERE id=2")
        writer.execute("COMMIT")
        end = master_position(writer)
    tail = decode_binlog(prefix, data, after_ddl, end)
    check_contents(tail["rows"], [[1, 70, 110], [2, 130, 90]])
    try:
        decode_binlog(prefix, data, cut, end)
    except UnsupportedBinlogGroup:
        return
    raise ValueError("accepted DDL and a successor as a single transaction")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--basedir", type=Path, default=Path("/usr"),
                        help="MariaDB installation prefix containing bin/ and sbin/")
    parser.add_argument("--graph-probe", type=Path, help="also verify graph commit and crash replay")
    parser.add_argument("--managed-archive", type=Path,
                        help="retain this disposable run's sealed checkpoint, SQL evidence and binlogs")
    args = parser.parse_args()
    if args.managed_archive and not args.graph_probe:
        parser.error("--managed-archive requires --graph-probe")
    prefix = args.basedir.resolve()
    with tempfile.TemporaryDirectory(prefix="vela-innodb-") as directory:
        with instance(Path(directory), prefix) as (socket, user, data):
            evidence = probe(prefix, socket, user, data)
            if args.graph_probe:
                from probe_innodb_replay import replay
                end, watermark, rows = rotate_and_commit(socket, user, evidence["writer_commit"])
                evidence.update(rotated_commit=end, rotated_watermark=watermark, rotated_rows=rows)
                evidence["graph"] = replay(args.graph_probe.resolve(), Path(directory), prefix, data,
                                           evidence, decode_binlog)
                reject_ddl_span(prefix, socket, user, data, evidence["rotated_commit"])
                evidence["rejected_ddl_span"] = True
        # The fixture server has stopped. Both complete files are now immutable.
        if args.managed_archive:
            from probe_innodb_managed import capture
            capture(args.managed_archive, data, evidence,
                    Path(directory) / "consumer" / "projection-checkpoint")
        print(json.dumps(evidence, sort_keys=True))


if __name__ == "__main__":
    main()
