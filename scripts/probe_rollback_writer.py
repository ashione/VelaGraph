"""One bounded independent writer for the disposable two-account rollback test."""
from concurrent.futures import Future
from contextlib import closing
import sqlite3
import time


def queued_transfer(engine, open_writer, guard, pool, source_cut, decode):
    """Return only after the new connection demonstrably contends with this guard."""
    started = Future()

    def transfer():
        with closing(open_writer()) as conn, closing(conn.cursor()) as cur:
            if engine == "mariadb":
                cur.execute("SET SESSION innodb_lock_wait_timeout=8")
                cur.execute("START TRANSACTION")
                started.set_result(conn.thread_id())
            else:
                # Prove contention on this same connection before its blocking retry.
                try:
                    cur.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as error:
                    if error.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                        raise
                else:
                    raise AssertionError("missing SQLite writer conflict")
                cur.execute("PRAGMA busy_timeout=8000")
                started.set_result(None)
            records = []
            previous = source_cut
            for index in range(2):
                start = time.monotonic_ns()
                if engine == "sqlite":
                    cur.execute("BEGIN IMMEDIATE")
                elif index:
                    cur.execute("START TRANSACTION")
                cur.execute("UPDATE balance SET amount=amount-1 WHERE id=1")
                assert cur.rowcount == 1
                acquired = time.monotonic_ns()
                cur.execute("UPDATE balance SET amount=amount+1 WHERE id=2")
                assert cur.rowcount == 1
                if engine == "sqlite":
                    cur.execute(f"PRAGMA user_version={previous+1}")
                conn.commit()
                committed = time.monotonic_ns()
                cur.execute("SELECT amount FROM balance ORDER BY id")
                rows = [r[0] for r in cur.fetchall()]
                end, receipt = decode(cur, previous, rows) if engine == "mariadb" else (previous+1, None)
                records.append({"cut": end, "rows": rows, "wait_us": (acquired-start)//1000,
                                "committed_ns": committed, "receipt": receipt})
                previous = end
            return records

    pending = pool.submit(transfer)
    thread = started.result(timeout=4)
    if engine == "mariadb":
        # Read from InnoDB itself; a signalled thread alone might not have entered UPDATE.
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            guard.execute("""SELECT COUNT(*) FROM information_schema.INNODB_LOCK_WAITS w
                JOIN information_schema.INNODB_TRX r ON r.trx_id=w.requesting_trx_id
                JOIN information_schema.INNODB_TRX b ON b.trx_id=w.blocking_trx_id
                WHERE r.trx_mysql_thread_id=%s AND b.trx_mysql_thread_id=CONNECTION_ID()""", (thread,))
            if guard.fetchone()[0]:
                break
            if pending.done():
                raise AssertionError(f"writer terminated without observable wait: {pending.result()}")
            time.sleep(.02)
        else:
            raise AssertionError("no matching InnoDB waiter and blocker")
    assert not pending.done()
    return pending
