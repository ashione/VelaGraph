"""Bounded multi-hop HTTP readers for the owned fixed-version failover drill."""
from concurrent.futures import ThreadPoolExecutor
import json
from threading import Condition
import time
from urllib.error import HTTPError

import fixed_read as f


QUERY_ERRORS = {(503, "outcome_unknown"), (503, "query_unavailable"), (504, "query_deadline")}
# The minimum inter-attempt pause keeps this above the whole 30-second
# recovery contract even when an unavailable endpoint rejects instantly.
ATTEMPT_LIMIT = 1024
STAGE_TIMEOUT = 12


def check_page(reply, query, expected, version):
    session = reply["session"]
    if (session["version"] != str(version) or reply["query"] != query
            or reply["page"] != dict(rows=expected, total=len(expected), offset=0,
                                     next=None, completeness="unverified")):
        raise RuntimeError(f"wrong fixed {version} loaded read: {reply}")
    return session


def query_page(address, query, expected, version):
    open_start = time.monotonic_ns()
    try:
        reply = f.open_query(address, version, query)
    except HTTPError as error:
        with error:
            body = json.load(error)
        open_finish = time.monotonic_ns()
        code = body.get("error", {}).get("code")
        if ((error.code, code) not in QUERY_ERRORS
                or body != {"api": "velagraph.http.preview1", "error": {"code": code}}):
            raise RuntimeError(f"unexpected loaded query response: HTTP {error.code} {body}") from error
        return dict(http=error.code, error=body, open_start_ns=open_start, open_finish_ns=open_finish)
    # Record the decoded response boundary. Validation and close are outside the open interval.
    open_finish = time.monotonic_ns()
    session = check_page(reply, query, expected, version)
    # A close failure is not an open failure. Propagate it instead of counting it
    # as evidence that the query was correctly rejected.
    close_start = time.monotonic_ns()
    f.post(address, "queries:close", dict(session=session))
    close_finish = time.monotonic_ns()
    return dict(http=200, incarnation=session["incarnation"], page=reply["page"],
                open_start_ns=open_start, open_finish_ns=open_finish,
                close_start_ns=close_start, close_finish_ns=close_finish)


class ReadTraffic:
    """A fixed worker per direction, with explicit client rebinding and no retry hiding."""
    def __init__(self, cases, evidence):
        self.cases, self.evidence = cases, evidence
        self.condition = Condition()
        self.target = None
        self.stopping = False
        self.failure = None
        self.pool = ThreadPoolExecutor(max_workers=len(cases))
        self.futures = [self.pool.submit(self.worker, direction, case) for direction, case in cases.items()]

    def route(self, stage, address):
        with self.condition:
            self.target = (stage, address)
            self.condition.notify_all()

    def worker(self, direction, case):
        try:
            for _ in range(ATTEMPT_LIMIT):
                with self.condition:
                    self.condition.wait_for(lambda: self.target is not None or self.stopping)
                    if self.stopping:
                        return
                    stage, address = self.target
                    started = time.monotonic_ns()
                outcome = query_page(address, case["query"], case["expected"], 8)
                finished = time.monotonic_ns()
                with self.condition:
                    self.evidence.append(dict(stage=stage, address=address, direction=direction,
                                              start_ns=started, finish_ns=finished, **outcome))
                    self.condition.notify_all()
                    if stage in ("old_exited", "minority") and outcome["http"] == 200:
                        raise RuntimeError(f"fresh {stage} {direction} query served unexpectedly")
                    self.condition.wait_for(lambda: self.stopping or self.target != (stage, address), timeout=0.05)
                    if self.stopping:
                        return
            raise RuntimeError(f"{direction} loaded read attempt limit exhausted")
        except Exception as error:
            with self.condition:
                if self.failure is None:
                    self.failure = error
                self.condition.notify_all()
            raise

    def wait(self, stage, status, timeout=STAGE_TIMEOUT):
        with self.condition:
            def matched():
                return {row["direction"] for row in self.evidence
                        if row["stage"] == stage and row["http"] in status} == set(self.cases)
            self.condition.wait_for(lambda: self.failure is not None or matched(), timeout=timeout)
            if self.failure:
                raise RuntimeError(f"{stage} concurrent read failed") from self.failure
            if not matched():
                raise RuntimeError(f"no {sorted(status)} response in both directions at {stage}")
            return [row for row in self.evidence if row["stage"] == stage and row["http"] in status]

    def stop(self):
        with self.condition:
            if self.stopping:
                return
            self.stopping = True
            self.condition.notify_all()
        self.pool.shutdown(wait=True)
        for future in self.futures:
            future.result()
