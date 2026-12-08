"""Disposable, two-account source for the managed rollback regression. No external DB options."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import time

from probe_rollback_writer import queued_transfer


def serve(engine):
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        if engine == "mariadb":
            import pymysql
            from probe_innodb_snapshot import connect, decode_binlog, instance, master_position
            prefix = Path("/usr")
            socket, user, data = stack.enter_context(instance(root, prefix))
            writer, guard = [stack.enter_context(connect(socket, user)) for _ in range(2)]
            writer.cursor().execute("CREATE DATABASE probe")
            for conn in (writer, guard):
                conn.select_db("probe")
            begin = "START TRANSACTION"
            locking = " LOCK IN SHARE MODE"
        elif engine == "sqlite":
            writer, guard = [stack.enter_context(closing(sqlite3.connect(
                root / "source.db", isolation_level=None, timeout=0))) for _ in range(2)]
            begin, locking = "BEGIN IMMEDIATE", ""
        else:
            raise ValueError("unknown disposable engine")
        w, g = writer.cursor(), guard.cursor()
        w.execute("CREATE TABLE balance (id INT PRIMARY KEY, amount INT NOT NULL)" +
                  (" ENGINE=InnoDB" if locking else ""))
        w.execute("INSERT INTO balance VALUES (1,110),(2,90)")
        if locking:
            cut = master_position(w)
        else:
            w.execute("PRAGMA user_version=1")
        def open_writer():
            if locking:
                conn = connect(socket, user)
                conn.select_db("probe")
                return conn
            return sqlite3.connect(root / "source.db", isolation_level=None, timeout=0)

        def decode(cur, previous, balances):
            end = master_position(cur)
            assert end[0] == file
            receipt = decode_binlog(prefix, data, (file, previous), end)
            assert receipt["rows"] == [[1, balances[0] + 1, balances[0]],
                                       [2, balances[1] - 1, balances[1]]]
            return end[1], receipt

        pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        pending = None
        held = False
        for line in sys.stdin:
            command = line.strip()
            if command == "guard" and not held:
                g.execute(begin)
                g.execute("SELECT id, amount FROM balance WHERE id IN (1,2) ORDER BY id" + locking)
                rows = list(g.fetchall())
                assert [r[0] for r in rows] == [1, 2]
                if locking:
                    file, byte = master_position(g)
                    assert file == cut[0]  # this fixture uses one binlog file
                    pos = byte
                else:
                    pos = g.execute("PRAGMA user_version").fetchone()[0]
                result = [pos, [r[1] for r in rows]]
                held = True
            elif command == "unlock" and held:
                release_started = time.monotonic_ns()
                guard.rollback()
                held = False
                result = True
            elif command == "queue" and held and pending is None:
                pending = queued_transfer(engine, open_writer, g, pool, pos, decode)
                result = True
            elif command == "collect" and not held and pending is not None:
                result = pending.result(timeout=4)
                for record in result:
                    elapsed = record.pop("committed_ns") - release_started
                    assert 0 <= elapsed < 4_000_000_000
                    record["release_to_commit_us"] = elapsed // 1000
                pending = None
            elif command == "commit" and not held:
                w.execute(begin)
                w.execute("UPDATE balance SET amount=85 WHERE id=1 AND amount=110")
                assert w.rowcount == 1
                w.execute("UPDATE balance SET amount=115 WHERE id=2 AND amount=90")
                assert w.rowcount == 1
                if not locking:
                    w.execute("PRAGMA user_version=2")
                writer.commit()
                if locking:
                    receipt = decode_binlog(prefix, data, cut, master_position(w))
                    assert receipt["rows"] == [[1, 110, 85], [2, 90, 115]]
                    print(json.dumps(receipt), file=sys.stderr, flush=True)
                result = True
            elif command == "challenge" and held:
                # An independent writer must be excluded throughout the guarded graph decision.
                if locking:
                    for key in (1, 2):
                        w.execute(begin)
                        try:
                            w.execute("SELECT id FROM balance WHERE id=%s FOR UPDATE NOWAIT", (key,))
                        except pymysql.err.OperationalError as error:
                            if error.args[0] != 1205:
                                raise
                        else:
                            raise AssertionError(f"fixture writer acquired guarded row {key}")
                        finally:
                            writer.rollback()
                else:
                    try:
                        w.execute(begin)
                    except sqlite3.OperationalError as error:
                        if error.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                            raise
                    else:
                        raise AssertionError("fixture writer acquired the guard")
                result = True
            elif command == "done" and not held:
                return
            else:
                raise ValueError(f"unexpected fixture command {command}, held={held}")
            print(json.dumps(result), flush=True)


if __name__ == "__main__":
    serve(sys.argv[1])
