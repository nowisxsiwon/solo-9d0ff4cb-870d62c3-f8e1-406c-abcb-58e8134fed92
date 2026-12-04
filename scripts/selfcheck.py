#!/usr/bin/env python3
"""Deterministic end-to-end self-check for the gateway metrics service.

Runs the *real* FastAPI app (routing, Pydantic validation, response models,
error mapping) through Starlette's TestClient, with a injected fake clock so
that minute expiry can be exercised instantly instead of waiting five wall
clock minutes.

Coverage:
  1. health / clock / docs / openapi
  2. window acceptance: current + previous 4 accepted (late records too),
     older / future rejected with OUT_OF_WINDOW; payload validation
  3. the core scenario from the task: K + priority list, regular top-ups,
     the sum invariant (items + other == totals, per minute too)
  4. simultaneous K + list change: a promoted customer keeps their original
     minute buckets; a squeezed-out customer's counts merge into ``other``
     with original minutes intact
  5. invalid configs are rejected atomically (old policy stays in force)
  6. old buckets expire by their original minute (advance fake clock)
  7. randomized repartition churn keeps the reconciliation invariant
  8. thread concurrency against the store while ingesting / reconfiguring /
     querying
  9. demo seed + admin reset

Exit code 0 iff every check passes.
"""

from __future__ import annotations

import os
import random
import sys
import threading
import traceback

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from fastapi.testclient import TestClient  # noqa: E402

from app.main import create_app  # noqa: E402
from app.store import MinuteStore  # noqa: E402

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(name: str, fn) -> None:
    global PASS, FAIL
    try:
        fn()
    except Exception as exc:  # noqa: BLE001
        FAIL += 1
        FAILURES.append(name)
        print(f"  [FAIL] {name}: {exc!r}")
        traceback.print_exc(limit=2)
    else:
        PASS += 1
        print(f"  [PASS] {name}")


def assert_eq(actual, expected, label: str = "") -> None:
    if actual != expected:
        raise AssertionError(f"{label}: expected {expected!r}, got {actual!r}")


def assert_true(value, label: str = "") -> None:
    if not value:
        raise AssertionError(f"expected truthy: {label}")


class FakeClock:
    def __init__(self, t: int):
        self.t = t

    def __call__(self) -> int:
        return self.t

    def advance(self, delta: int) -> None:
        self.t += delta


def main() -> int:
    clock = FakeClock(10_000_000)
    app = create_app(clock_minute=clock, default_k=5)
    client = TestClient(app)

    def post_record(route, customer, code, minute, expected_status=202):
        resp = client.post(
            "/v1/records",
            json={"route": route, "customer": customer, "status_code": code, "minute": minute},
        )
        assert_eq(resp.status_code, expected_status, f"POST record {route}/{customer} m={minute}")
        return resp.json() if resp.content else {}

    def put_config(route, k, priority, expected_status=200, path=True):
        url = f"/v1/routes/{route}/config" if path else "/v1/config"
        body = {"k": k, "priority_customers": priority}
        if not path:
            body = {"route": route, **body}
        resp = client.put(url, json=body)
        assert_eq(resp.status_code, expected_status, f"PUT config {route} k={k} p={priority}")
        return resp.json() if resp.content else {}

    def stats(route, as_of=None):
        url = f"/v1/routes/{route}/stats"
        if as_of is not None:
            url += f"?at_minute={as_of}"
        resp = client.get(url)
        assert_eq(resp.status_code, 200, f"GET stats {route}")
        return resp.json()

    def assert_reconciled(s, label):
        rec = s["reconciliation"]
        assert_true(rec["match"], f"{label}: reconciliation not matched: {rec}")
        assert_eq(rec["listed_requests"] + rec["other_requests"], rec["total_requests"],
                  f"{label}: request partition sum")
        assert_eq(rec["listed_errors_5xx"] + rec["other_errors_5xx"], rec["total_errors_5xx"],
                  f"{label}: 5xx partition sum")
        # Per-minute partition must equal the route minute series.
        by_minute = {p["minute"]: p for p in s["minute_series"]}
        other_by = {p["minute"]: p for p in s["other"]["minute_series"]}
        for m, route_point in by_minute.items():
            listed_r = sum(
                next(p["requests"] for p in c["minute_series"] if p["minute"] == m)
                for c in s["customers"]
            )
            listed_e = sum(
                next(p["errors_5xx"] for p in c["minute_series"] if p["minute"] == m)
                for c in s["customers"]
            )
            assert_eq(listed_r + other_by[m]["requests"], route_point["requests"],
                      f"{label}: minute {m} requests partition")
            assert_eq(listed_e + other_by[m]["errors_5xx"], route_point["errors_5xx"],
                      f"{label}: minute {m} 5xx partition")
        assert_eq(s["totals"]["requests"], s["total_requests"], f"{label}: totals alias")
        assert_eq(s["totals"]["errors_5xx"], s["total_errors_5xx"], f"{label}: totals alias5")

    print("== 1. meta / docs / openapi ==")

    def t_health():
        r = client.get("/healthz")
        assert_eq(r.status_code, 200)
        assert_eq(r.json()["now_minute"], 10_000_000)

    def t_docs():
        r = client.get("/docs")
        assert_eq(r.status_code, 200)
        assert_true("swagger" in r.text.lower(), "/docs should be Swagger UI")
        r2 = client.get("/openapi.json")
        assert_eq(r2.status_code, 200)
        paths = set(r2.json()["paths"])
        for expected in ["/v1/records", "/v1/routes/{route}/stats",
                        "/v1/routes/{route}/config", "/v1/stats", "/v1/config"]:
            assert_true(expected in paths, f"openapi missing {expected}")
        root = client.get("/", follow_redirects=False)
        assert_eq(root.status_code, 307)
        assert_eq(root.headers["location"], "/docs")

    check("healthz reports injected clock", t_health)
    check("/docs, /openapi.json and / redirect", t_docs)

    print("== 2. window admission / rejection ==")

    def t_window():
        cur = 10_000_000
        post_record("win", "c1", 200, cur)                 # current bucket
        post_record("win", "c1", 500, cur - 4)             # oldest included bucket
        # late record inside the window
        post_record("win", "c1", 503, cur - 3)
        r_old = client.post("/v1/records", json={
            "route": "win", "customer": "c1", "status_code": 200, "minute": cur - 5})
        assert_eq(r_old.status_code, 422)
        assert_eq(r_old.json()["detail"]["code"], "OUT_OF_WINDOW")
        r_future = client.post("/v1/records", json={
            "route": "win", "customer": "c1", "status_code": 200, "minute": cur + 1})
        assert_eq(r_future.status_code, 422)
        assert_eq(r_future.json()["detail"]["code"], "OUT_OF_WINDOW")
        # ISO-8601 minute accepted and normalized
        iso = "2026-12-04T06:05:00Z"
        from app.timeutil import parse_minute
        m_iso = parse_minute(iso)
        # m_iso is far from fake clock -> would be rejected by window; use as_of style:
        # instead verify parser directly and post with the fake-clock-relative ISO.
        import datetime as dt
        iso_rel = dt.datetime.fromtimestamp(clock.t * 60, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        ack = post_record("win-iso", "c2", 200, iso_rel)
        assert_eq(ack["minute"], clock.t)
        # payload validation
        bad = client.post("/v1/records", json={"route": "x", "customer": "y",
                                                "status_code": 700, "minute": cur})
        assert_eq(bad.status_code, 422)
        missing = client.post("/v1/records", json={"route": "x", "customer": "y", "status_code": 200})
        assert_eq(missing.status_code, 422)
        empty_name = client.post("/v1/records", json={"route": " x ", "customer": "  ",
                                                       "status_code": 200, "minute": cur})
        assert_eq(empty_name.status_code, 422)
        # clock endpoint describes the window
        c = client.get("/v1/clock").json()
        assert_eq((c["window_from_minute"], c["window_to_minute"]), (cur - 4, cur))

    check("window boundaries, late records, validation", t_window)

    print("== 3. core partition scenario ==")
    CUR = 10_000_000
    ROUTE = "switch-demo"

    # customer -> {offset: (requests, errors_5xx)}
    SCENARIO = {
        "vip-a": {4: (2, 0), 3: (3, 1), 2: (4, 0), 1: (5, 2), 0: (6, 1)},   # 20 / 4
        "reg-top": {0: (10, 1)},                                              # 10 / 1
        "reg-mid": {1: (8, 0)},                                                # 8 / 0
        "reg-low": {2: (3, 3)},                                                # 3 / 3
        "other-x": {3: (5, 2)},                                                # 5 / 2
        "other-y": {0: (2, 0)},                                                # 2 / 0
    }

    def seed_scenario():
        for customer, offsets in SCENARIO.items():
            for offset, (req_n, err_n) in offsets.items():
                m = CUR - offset
                for _ in range(req_n - err_n):
                    post_record(ROUTE, customer, 200, m)
                for _ in range(err_n):
                    post_record(ROUTE, customer, 503, m)

    def t_initial_config():
        seed_scenario()
        put_config(ROUTE, 2, ["vip-a"])  # 1 priority -> 1 regular slot

    def t_initial_query():
        s = stats(ROUTE)
        assert_reconciled(s, "initial")
        assert_eq(s["totals"], {"requests": 48, "errors_5xx": 10}, "route totals")
        names = [(c["customer"], c["tier"]) for c in s["customers"]]
        assert_eq(names, [("vip-a", "priority"), ("reg-top", "regular")], "listed order")
        vip = s["customers"][0]
        assert_eq((vip["requests"], vip["errors_5xx"]), (20, 4), "vip totals")
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in vip["minute_series"]],
                  [(CUR - 4, 2, 0), (CUR - 3, 3, 1), (CUR - 2, 4, 0),
                   (CUR - 1, 5, 2), (CUR, 6, 1)], "vip minute series")
        o = s["other"]
        assert_eq((o["requests"], o["errors_5xx"]), (18, 5), "other totals")
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in o["minute_series"]],
                  [(CUR - 4, 0, 0), (CUR - 3, 5, 2), (CUR - 2, 3, 3),
                   (CUR - 1, 8, 0), (CUR, 2, 0)], "other minute series")
        # route-level per-minute series answers the headline query
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in s["minute_series"]],
                  [(CUR - 4, 2, 0), (CUR - 3, 8, 3), (CUR - 2, 7, 3),
                   (CUR - 1, 13, 2), (CUR, 18, 2)], "route minute series")
        # config view
        assert_eq(s["config"]["k"], 2)
        assert_eq(s["config"]["priority_customers"], ["vip-a"])
        assert_eq(s["config"]["regular_slots"], 1)

    check("seed scenario with K=2, 1 priority leaves 1 regular slot", t_initial_config)
    check("initial partition, per-minute series and sums", t_initial_query)

    print("== 4. simultaneous K + list change ==")

    def t_promote():
        put_config(ROUTE, 3, ["vip-a", "reg-mid"])  # 2 priority -> 1 slot -> reg-top
        s = stats(ROUTE)
        assert_reconciled(s, "promote")
        names = [(c["customer"], c["tier"]) for c in s["customers"]]
        assert_eq(names, [("vip-a", "priority"), ("reg-mid", "priority"), ("reg-top", "regular")],
                  "new listing")
        mid = next(c for c in s["customers"] if c["customer"] == "reg-mid")
        assert_eq((mid["requests"], mid["errors_5xx"]), (8, 0), "promoted keeps totals")
        assert_eq([p for p in mid["minute_series"] if p["requests"]],
                  [{"minute": CUR - 1, "requests": 8, "errors_5xx": 0}],
                  "promoted keeps original minute")
        o = s["other"]
        assert_eq((o["requests"], o["errors_5xx"]), (10, 5), "other after promote")
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in o["minute_series"]],
                  [(CUR - 4, 0, 0), (CUR - 3, 5, 2), (CUR - 2, 3, 3),
                   (CUR - 1, 0, 0), (CUR, 2, 0)], "other after promote minutes")

    def t_squeeze():
        # K shrinks to 1 and the priority list is replaced entirely:
        # every previously-listed customer except reg-low is squeezed into other.
        put_config(ROUTE, 1, ["reg-low"])
        s = stats(ROUTE)
        assert_reconciled(s, "squeeze")
        assert_eq([c["customer"] for c in s["customers"]], ["reg-low"], "only new priority listed")
        low = s["customers"][0]
        assert_eq((low["requests"], low["errors_5xx"]), (3, 3))
        o = s["other"]
        assert_eq((o["requests"], o["errors_5xx"]), (45, 7), "squeezed other totals")
        # Exact original-minute merge: vip-a (2/0,3/1,4/0,5/2,6/1) + reg-top (10/1@cur)
        # + reg-mid (8/0@cur-1) + other-x (5/2@cur-3) + other-y (2/0@cur)
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in o["minute_series"]],
                  [(CUR - 4, 2, 0),
                   (CUR - 3, 8, 3),   # vip 3/1 + other-x 5/2
                   (CUR - 2, 4, 0),   # vip 4/0 (reg-low's 3/3 is listed)
                   (CUR - 1, 13, 2),  # vip 5/2 + reg-mid 8/0
                   (CUR, 18, 2)],     # vip 6/1 + reg-top 10/1 + other-y 2/0
                  "merged other keeps original minutes")

    def t_bad_config_atomic():
        def assert_rejected(resp, needle=None):
            assert_eq(resp.status_code, 422, f"expected 422, got {resp.status_code} {resp.text}")
            body = resp.json()
            detail = body.get("detail")
            if isinstance(detail, dict):
                assert_eq(detail.get("code"), "BAD_CONFIG")
                text = detail.get("message", "")
            else:
                # FastAPI/Pydantic standard validation-error list.
                assert_true(isinstance(detail, list) and detail, "422 detail should be errors")
                text = " ".join(str(e.get("msg", "")) for e in detail)
            if needle:
                assert_true(needle in text, f"error text {text!r} missing {needle!r}")

        r = client.put(f"/v1/routes/{ROUTE}/config", json={"k": 1, "priority_customers": ["a", "b"]})
        assert_rejected(r, "but k=1")
        r2 = client.put(f"/v1/routes/{ROUTE}/config",
                        json={"k": 3, "priority_customers": ["dup", "dup"]})
        assert_rejected(r2)
        r3 = client.put(f"/v1/routes/{ROUTE}/config", json={"k": -1, "priority_customers": []})
        assert_rejected(r3)
        # Store-level validation is the authoritative guard as well.
        store = app.state.store
        try:
            store.update_config("store-only", 1, ["x", "y"])
            raise AssertionError("store must reject priority longer than K")
        except Exception as exc:  # noqa: BLE001
            assert_true("at most K" in str(exc) or "K=" in str(exc), str(exc))
        # Body-keyed endpoint with a slash in the route name
        r4 = client.put("/v1/config", json={"route": "api/orders", "k": 0,
                                            "priority_customers": []})
        assert_eq(r4.status_code, 200)
        assert_eq(r4.json()["config"]["k"], 0)
        # Old policy for ROUTE untouched by failed writes
        cfg = client.get(f"/v1/routes/{ROUTE}/config").json()["config"]
        assert_eq((cfg["k"], cfg["priority_customers"]), (1, ["reg-low"]), "atomic old config")
        # Query alias endpoint with encoded slash route
        post_record("api/orders", "z", 200, CUR)
        q = client.get("/v1/stats", params={"route": "api/orders"})
        assert_eq(q.status_code, 200)
        assert_eq(q.json()["totals"]["requests"], 1)

    check("promote list+K: promoted rows retain minute buckets", t_promote)
    check("shrink/replace list: squeezed counts merge into other by original minute", t_squeeze)
    check("invalid config rejected atomically; body/query route aliases", t_bad_config_atomic)

    print("== 5. expiry by original minute ==")

    def t_expiry_boundary():
        # Advance 4 minutes: window [CUR, CUR+4]; the CUR bucket is still in.
        clock.advance(4)  # now = CUR + 4
        s = stats(ROUTE)
        assert_reconciled(s, "expiry-boundary")
        assert_eq(s["window"]["from_minute"], CUR)
        assert_eq(s["window"]["to_minute"], CUR + 4)
        # Only the CUR bucket survives for this route's data.
        assert_eq([(p["minute"], p["requests"], p["errors_5xx"]) for p in s["minute_series"]
                   if p["requests"] or p["errors_5xx"]],
                  [(CUR, 18, 2)], "only CUR bucket remains at +4")
        assert_eq(s["totals"], {"requests": 18, "errors_5xx": 2}, "surviving totals")
        # reg-low's only bucket (CUR-2) expired -> its row is zero but still listed.
        low = next(c for c in s["customers"] if c["customer"] == "reg-low")
        assert_eq((low["requests"], low["errors_5xx"]), (0, 0), "expired priority row zeroed")

    def t_expiry_gone():
        clock.advance(1)  # now = CUR + 5 -> window [CUR+1, CUR+5]; CUR bucket drops
        s = stats(ROUTE)
        assert_reconciled(s, "expiry-gone")
        assert_eq(s["totals"], {"requests": 0, "errors_5xx": 0}, "all old counts expired")
        assert_true(all(p["requests"] == 0 and p["errors_5xx"] == 0 for p in s["minute_series"]))
        assert_eq(s["other"]["requests"], 0)
        # A late record for the new window is accepted; one too old is rejected.
        ack = post_record(ROUTE, "late-new", 500, CUR + 2)  # now-3
        assert_eq(ack["minute"], CUR + 2)
        r = client.post("/v1/records", json={"route": ROUTE, "customer": "late-old",
                                             "status_code": 200, "minute": CUR})
        assert_eq(r.status_code, 422, "CUR bucket is outside [CUR+1,CUR+5]")
        s2 = stats(ROUTE)
        assert_eq(s2["totals"], {"requests": 1, "errors_5xx": 1}, "late within window counted")
        assert_reconciled(s2, "after-late")

    check("at +4 the oldest bucket CUR is still visible", t_expiry_boundary)
    check("at +5 original-minute buckets expire; late-in-window accepted", t_expiry_gone)

    print("== 6. randomized repartition invariant ==")

    def t_random():
        rnd = random.Random(20261204)
        rclock = FakeClock(5_000_000)
        rapp = create_app(clock_minute=rclock, default_k=3)
        rc = TestClient(rapp)
        route = "random-route"
        customers = [f"cust-{i}" for i in range(12)]
        for step in range(40):
            now = rclock.t
            for _ in range(rnd.randint(1, 25)):
                cust = rnd.choice(customers)
                m = now - rnd.randint(0, 4)
                code = rnd.choice([200, 200, 200, 201, 404, 500, 502, 503])
                rr = rc.post("/v1/records", json={"route": route, "customer": cust,
                                                  "status_code": code, "minute": m})
                assert_eq(rr.status_code, 202)
            if step % 3 == 0:
                k = rnd.randint(0, 5)
                prio = rnd.sample(customers, rnd.randint(0, min(k, 4)))
                rr = rc.put(f"/v1/routes/{route}/config", json={"k": k, "priority_customers": prio})
                assert_eq(rr.status_code, 200)
            if step % 2 == 0:
                s = rc.get(f"/v1/routes/{route}/stats").json()
                assert_reconciled(s, f"random step {step}")
            if step == 20:
                rclock.advance(3)
            if step == 30:
                rclock.advance(3)
        # Final exhaustive check across explicit as_of horizons.
        for delta in range(0, 8):
            s = rc.get(f"/v1/routes/{route}/stats?at_minute={rclock.t - delta}").json()
            assert_reconciled(s, f"random as_of -{delta}")

    check("300+ random records and config churn always reconcile", t_random)

    print("== 7. store-level thread concurrency ==")

    def t_threads():
        store = MinuteStore(clock_minute=lambda: 7_000_000, default_k=4)
        errors: list[BaseException] = []

        def ingest_worker(wid):
            try:
                for i in range(300):
                    store.ingest(f"r{wid % 3}", f"c{wid}-{i % 20}",
                                500 if i % 7 == 0 else 200, 7_000_000 - (i % 5))
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        def config_worker():
            try:
                for i in range(100):
                    store.update_config("r0", 1 + i % 4, [f"p{i % 3}"] if i % 2 else [])
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        def query_worker():
            try:
                for _ in range(200):
                    for r in ["r0", "r1", "r2"]:
                        q = store.query(r)
                        rec = q["reconciliation"]
                        if not rec["match"]:
                            raise AssertionError(f"concurrency mismatch {r}: {rec}")
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=ingest_worker, args=(w,)) for w in range(8)]
        threads += [threading.Thread(target=config_worker), threading.Thread(target=query_worker)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
            assert_true(not t.is_alive(), "worker thread hung")
        assert_eq(errors, [], f"thread errors: {errors[:3]}")
        for r in ["r0", "r1", "r2"]:
            assert_true(store.query(r)["reconciliation"]["match"], f"final reconcile {r}")

    check("8 ingest threads + config + query threads stay consistent", t_threads)

    print("== 8. demo seed and reset ==")

    def t_demo():
        r = client.post("/v1/demo/seed")
        assert_eq(r.status_code, 200, r.text)
        body = r.json()
        assert_eq(body["ok"], True)
        assert_true(body["seeded_records"] > 0)
        for route_summary in body["routes"]:
            assert_true(route_summary["reconciliation_match"], route_summary)
        s = stats("order-api")
        assert_reconciled(s, "demo order-api")
        assert_eq(s["config"]["k"], 3)
        assert_eq(s["config"]["priority_customers"], ["vip-troubleshoot"])
        assert_eq([c["customer"] for c in s["customers"]],
                  ["vip-troubleshoot", "regular-alpha", "regular-beta"])
        # K=3 with 1 priority -> 2 regular slots: alpha(10), beta(8) listed;
        # gamma(3) + bulk-other-1(5) + bulk-other-2(2) share "other" = 10.
        assert_eq(s["other"]["requests"], 10)
        rl = client.get("/v1/routes")
        assert_eq(rl.status_code, 200)
        assert_true(rl.json()["count"] >= 2)
        rr = client.post("/v1/admin/reset")
        assert_eq(rr.status_code, 200)
        assert_eq(client.get("/v1/routes").json()["count"], 0)

    check("demo seed produces a reconciled scenario; reset clears", t_demo)

    print(f"\nSELFCHECK RESULT: {PASS} passed, {FAIL} failed")
    if FAIL:
        print("Failed checks:", ", ".join(FAILURES))
        print("SELFCHECK_FAIL")
        return 1
    print("SELFCHECK_PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
