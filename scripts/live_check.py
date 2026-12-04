#!/usr/bin/env python3
"""Live HTTP verification against a running gateway-metrics server.

Usage:
    python scripts/live_check.py                 # fast phases (switch + concurrency)
    python scripts/live_check.py --expiry       # also wait ~5 min for real expiry

BASE_URL env var overrides the default http://127.0.0.1:8000.

The fast scenario anchors itself to the server's current minute and reads with
``?at_minute=<anchor>`` so assertions are deterministic even across a minute
boundary.  It also exercises the collector-isolation flow end to end: mixed
collector sources, the withdrawal snapshot with idempotent retry, rejection of
an isolated id while other collectors keep reporting, and recomputed stats.
The ``--expiry`` phase deliberately uses the *natural* server clock and waits
for a seeded current-minute bucket to age out of the 5-bucket window.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
RUN_EXPIRY = "--expiry" in sys.argv

PASS = 0
FAIL = 0


def ok(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def wait_health(client: httpx.Client, attempts: int = 30) -> dict:
    last = None
    for _ in range(attempts):
        try:
            r = client.get("/healthz", timeout=3)
            if r.status_code == 200:
                return r.json()
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(1)
    raise RuntimeError(f"server not healthy at {BASE_URL}: {last}")


def anchor_minute() -> int:
    """Return the current epoch minute, waiting until the start of a fresh
    minute if we are too close to its end (so a multi-second seed cannot cross
    the boundary and make m0-4 look like m_now-5 to the server)."""
    now = time.time()
    second_in_minute = now % 60
    if second_in_minute > 45:
        time.sleep(60 - second_in_minute + 1)
    return int(time.time() // 60)


def reconcile(s: dict) -> bool:
    rec = s["reconciliation"]
    return rec["match"]


def main() -> int:
    with httpx.Client(base_url=BASE_URL, timeout=10) as client:
        print(f"== live check against {BASE_URL} (expiry={RUN_EXPIRY}) ==")
        health = wait_health(client)
        print(f"  health: {health}")
        ok("healthz ok", health.get("status") == "ok")

        client.post("/v1/admin/reset")
        m0 = anchor_minute()
        clock = client.get("/v1/clock").json()
        print(f"  server now_minute={clock['now_minute']} anchor m0={m0} "
              f"window={clock['window_from_minute']}..{clock['window_to_minute']}")
        assert clock["now_minute"] in (m0, m0 + 1)  # clock fetched right after anchor

        # ------------------------------------------------------- switch scenario
        route = "live-switch"
        # Same structure as the offline self-check, smaller.
        scenario = {
            "vip-a": {4: (2, 0), 3: (3, 1), 2: (4, 0), 1: (5, 2), 0: (6, 1)},
            "reg-top": {0: (10, 1)},
            "reg-mid": {1: (8, 0)},
            "reg-low": {2: (3, 3)},
            "other-x": {3: (5, 2)},
        }
        for customer, offsets in scenario.items():
            for off, (rn, en) in offsets.items():
                m = m0 - off
                for _ in range(rn - en):
                    r = client.post("/v1/records", json={"route": route, "customer": customer,
                                                         "status_code": 200, "minute": m})
                    assert r.status_code == 202, r.text
                for _ in range(en):
                    r = client.post("/v1/records", json={"route": route, "customer": customer,
                                                         "status_code": 503, "minute": m})
                    assert r.status_code == 202, r.text

        r = client.put(f"/v1/routes/{route}/config",
                       json={"k": 2, "priority_customers": ["vip-a"]})
        ok("put config K=2 priority=[vip-a]", r.status_code == 200, r.text)

        s = client.get(f"/v1/routes/{route}/stats", params={"at_minute": m0}).json()
        ok("initial totals 46/10", (s["totals"]["requests"], s["totals"]["errors_5xx"]) == (46, 10),
           str(s["totals"]))
        ok("initial listing", [c["customer"] for c in s["customers"]] == ["vip-a", "reg-top"],
           str([c["customer"] for c in s["customers"]]))
        ok("initial reconciliation", reconcile(s), json.dumps(s["reconciliation"]))
        ok("initial other 16/5", (s["other"]["requests"], s["other"]["errors_5xx"]) == (16, 5),
           str(s["other"]["totals"] if "totals" in s["other"] else s["other"]))

        # Simultaneous change: K=3 + list [vip-a, reg-mid]
        r = client.put(f"/v1/routes/{route}/config",
                       json={"k": 3, "priority_customers": ["vip-a", "reg-mid"]})
        ok("switch config K=3 + list", r.status_code == 200, r.text)
        s = client.get(f"/v1/routes/{route}/stats", params={"at_minute": m0}).json()
        ok("new listing order",
           [c["customer"] for c in s["customers"]] == ["vip-a", "reg-mid", "reg-top"],
           str([c["customer"] for c in s["customers"]]))
        mid = next(c for c in s["customers"] if c["customer"] == "reg-mid")
        ok("promoted reg-mid keeps 8 requests at original minute",
           mid["requests"] == 8 and
           any(p["minute"] == m0 - 1 and p["requests"] == 8 for p in mid["minute_series"]),
           str(mid))
        ok("reconciliation after switch", reconcile(s), json.dumps(s["reconciliation"]))
        ok("totals unchanged by reclassification",
           (s["total_requests"], s["total_errors_5xx"]) == (46, 10), str(s["totals"]))

        # Out-of-window record over real server clock must be rejected.
        r = client.post("/v1/records", json={"route": route, "customer": "old",
                                             "status_code": 200, "minute": m0 - 5})
        ok("record at m0-5 rejected (real clock)", r.status_code == 422
           and r.json()["detail"]["code"] == "OUT_OF_WINDOW", r.text)

        # ------------------------------------------------------- HTTP concurrency
        conc_route = "live-concurrency"
        c_m0 = int(time.time() // 60)  # same host clock as the uvicorn process
        stop = threading.Event()
        errors: list[str] = []
        query_mismatches: list[dict] = []

        def ingest_worker(wid: int) -> None:
            try:
                for i in range(120):
                    cust = f"cc-{wid % 4}-{i % 12}"
                    m = c_m0 - (i % 5)
                    code = 500 if i % 9 == 0 else 200
                    r = client.post("/v1/records", json={"route": conc_route, "customer": cust,
                                                         "status_code": code, "minute": m})
                    if r.status_code != 202:
                        errors.append(f"ingest {r.status_code}: {r.text[:200]}")
                        return
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

        def config_worker() -> None:
            try:
                for i in range(40):
                    if i % 2 == 0:
                        # Valid policy: K>=1 with exactly one priority customer.
                        k = 1 + i % 5  # 1..5
                        prio = [f"cc-0-{i % 12}"]
                    else:
                        # Valid policy: any K with an empty priority list.
                        k = i % 6  # 0..5
                        prio = []
                    r = client.put(f"/v1/routes/{conc_route}/config",
                                    json={"k": k, "priority_customers": prio})
                    if r.status_code != 200:
                        errors.append(f"config {r.status_code}: {r.text[:200]}")
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

        def query_worker() -> None:
            try:
                while not stop.is_set():
                    r = client.get(f"/v1/routes/{conc_route}/stats")
                    if r.status_code != 200:
                        errors.append(f"query {r.status_code}")
                        continue
                    body = r.json()
                    if not body["reconciliation"]["match"]:
                        query_mismatches.append(body["reconciliation"])
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

        qthreads = [threading.Thread(target=query_worker) for _ in range(3)]
        for t in qthreads:
            t.start()
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(ingest_worker, range(6)))
            cf = pool.submit(config_worker)
            cf.result(timeout=60)
        time.sleep(2)
        stop.set()
        for t in qthreads:
            t.join(timeout=10)
        ok("concurrent ingest/config produced no HTTP errors", not errors, "; ".join(errors[:3]))
        ok("every concurrent query reconciled", not query_mismatches,
           json.dumps(query_mismatches[:2]))
        final = client.get(f"/v1/routes/{conc_route}/stats").json()
        ok("final concurrency route reconciles", reconcile(final),
           json.dumps(final["reconciliation"]))

        # ------------------------------------------------------- collector isolation
        iso_route = "live-isolation"
        client.post("/v1/admin/reset")
        i0 = anchor_minute()
        dup_id = "gw-dup-live"
        good_id = "gw-good-live"
        # Mixed sources on shared route/customer/minutes, plus one legacy record.
        for cid in (dup_id, good_id):
            for _ in range(4):
                r = client.post("/v1/records", json={"route": iso_route, "customer": "shared",
                                                     "status_code": 200, "minute": i0,
                                                     "collector_id": cid})
                assert r.status_code == 202, r.text
        r = client.post("/v1/records", json={"route": iso_route, "customer": "shared",
                                             "status_code": 503, "minute": i0 - 1,
                                             "collector_id": dup_id})
        assert r.status_code == 202, r.text
        r = client.post("/v1/records", json={"route": iso_route, "customer": "shared",
                                             "status_code": 200, "minute": i0 - 1,
                                             "collector_id": good_id})
        assert r.status_code == 202, r.text
        # Legacy payload without collector id still accepted.
        r = client.post("/v1/records", json={"route": iso_route, "customer": "legacy-c",
                                             "status_code": 200, "minute": i0})
        ok("legacy payload without collector id accepted", r.status_code == 202, r.text)
        # Duplicator-only customer, plus a second route touched by the same id.
        for _ in range(3):
            r = client.post("/v1/records", json={"route": iso_route, "customer": "dup-only",
                                                 "status_code": 200, "minute": i0,
                                                 "collector_id": dup_id})
            assert r.status_code == 202, r.text
        r = client.post("/v1/records", json={"route": "live-isolation-2", "customer": "x",
                                             "status_code": 502, "minute": i0,
                                             "collector_id": dup_id})
        assert r.status_code == 202, r.text

        before = client.get(f"/v1/routes/{iso_route}/stats", params={"at_minute": i0}).json()
        # 4+4 + 1+1 + 1 legacy + 3 = 14 requests; one 503 from the duplicator.
        ok("mixed-source totals before isolation 14/1",
           (before["totals"]["requests"], before["totals"]["errors_5xx"]) == (14, 1),
           str(before["totals"]))
        ok("no excluded collectors before isolation", before["excluded_collectors"] == [])

        r = client.post(f"/v1/collectors/{dup_id}/isolation")
        ok("isolate call 200", r.status_code == 200, r.text)
        iso = r.json()
        # In-window duplicator cells: 4 (shared@i0) + 1 (shared 503@i0-1)
        # + 3 (dup-only@i0) + 1 (route2 502@i0) = 9 requests, 2 5xx.
        ok("withdrawal snapshot 9/2 with five-minute window",
           (iso["withdrawn_requests"], iso["withdrawn_errors_5xx"]) == (9, 2)
           and iso["window"]["bucket_count"] == 5
           and iso["window"]["from_minute"] == i0 - 4,
           json.dumps(iso))
        ok("affected routes include both routes",
           iso["affected_routes"] == ["live-isolation", "live-isolation-2"],
           str(iso["affected_routes"]))

        # Retry must return the identical first snapshot.
        r2 = client.post(f"/v1/collectors/{dup_id}/isolation")
        iso2 = r2.json()
        ok("retry idempotent (already_isolated, same counters)",
           iso2["already_isolated"] is True and iso["already_isolated"] is False
           and iso2["withdrawn_requests"] == iso["withdrawn_requests"]
           and iso2["withdrawn_errors_5xx"] == iso["withdrawn_errors_5xx"]
           and iso2["isolated_at_minute"] == iso["isolated_at_minute"],
           json.dumps(iso2))
        g = client.get(f"/v1/collectors/{dup_id}/isolation")
        ok("GET isolation status matches snapshot",
           g.status_code == 200 and g.json()["withdrawn_requests"] == 9, g.text)
        ok("unknown collector 404 NOT_ISOLATED",
           client.get("/v1/collectors/gw-unknown/isolation").status_code == 404)
        listed = client.get("/v1/collectors").json()
        ok("isolation list contains duplicator",
           [x["collector_id"] for x in listed["isolated"]] == [dup_id], json.dumps(listed))

        after = client.get(f"/v1/routes/{iso_route}/stats", params={"at_minute": i0}).json()
        # 14 - 8 duplicator cells on this route = 6 requests; the only 5xx on it
        # was the duplicator's 503, so errors drop to 0.
        ok("totals recomputed after withdrawal 6/0",
           (after["totals"]["requests"], after["totals"]["errors_5xx"]) == (6, 0),
           str(after["totals"]))
        ok("excluded collector reported on stats", after["excluded_collectors"] == [dup_id])
        ok("post-isolation query reconciles", reconcile(after), json.dumps(after["reconciliation"]))
        ok("dup-only customer removed with its sole source",
           all(c["customer"] != "dup-only" for c in after["customers"]))
        # Replay at an earlier reference minute uses the same isolation state.
        replay = client.get(f"/v1/routes/{iso_route}/stats", params={"at_minute": i0 - 2}).json()
        ok("at_minute replay keeps same isolation state",
           replay["excluded_collectors"] == [dup_id] and reconcile(replay),
           json.dumps(replay["excluded_collectors"]))
        # Second route's duplicator 502 was withdrawn too.
        r2stats = client.get("/v1/routes/live-isolation-2/stats", params={"at_minute": i0}).json()
        ok("second route fully withdrawn to 0/0",
           r2stats["totals"] == {"requests": 0, "errors_5xx": 0}, str(r2stats["totals"]))
        # Overview reflects the exclusion.
        overview = client.get("/v1/routes").json()["routes"]
        entry = next(e for e in overview if e["route"] == iso_route)
        ok("overview excludes collector and shows recomputed totals",
           entry["excluded_collectors"] == [dup_id]
           and entry["totals"] == {"requests": 6, "errors_5xx": 0}, json.dumps(entry))

        # Interleaved admission: duplicator refused, good collector + legacy land.
        rej = client.post("/v1/records", json={"route": iso_route, "customer": "shared",
                                               "status_code": 200, "minute": i0,
                                               "collector_id": dup_id})
        ok("isolated collector rejected COLLECTOR_ISOLATED",
           rej.status_code == 422 and rej.json()["detail"]["code"] == "COLLECTOR_ISOLATED",
           rej.text)
        ok_post = client.post("/v1/records", json={"route": iso_route, "customer": "shared",
                                                   "status_code": 200, "minute": i0,
                                                   "collector_id": good_id})
        ok("other collector still accepted during withdrawal", ok_post.status_code == 202, ok_post.text)
        legacy_post = client.post("/v1/records", json={"route": iso_route, "customer": "legacy-c",
                                                       "status_code": 500, "minute": i0})
        ok("legacy reports still accepted during withdrawal",
           legacy_post.status_code == 202, legacy_post.text)
        final_iso = client.get(f"/v1/routes/{iso_route}/stats", params={"at_minute": i0}).json()
        # 6 after withdrawal + 1 good-collector request + 1 legacy 500 request.
        ok("interleaved totals 8/1 and reconciled",
           (final_iso["totals"]["requests"], final_iso["totals"]["errors_5xx"]) == (8, 1)
           and reconcile(final_iso), json.dumps(final_iso["totals"]))
        # Body-form endpoint works with a slash-bearing id.
        rb = client.post("/v1/collectors/isolation", json={"collector_id": "dc/rack-9/2"})
        ok("body-form isolation for slash id",
           rb.status_code == 200 and rb.json()["collector_id"] == "dc/rack-9/2", rb.text)
        client.post("/v1/admin/reset")
        ok("reset clears isolations", client.get("/v1/collectors").json()["count"] == 0)

        # ------------------------------------------------------- real expiry wait
        if RUN_EXPIRY:
            exp_route = "live-expiry"
            client.post("/v1/admin/reset")
            m0 = anchor_minute()
            clock = client.get("/v1/clock").json()
            print(f"  expiry anchor m0={m0} (server clock {clock['now_minute']})")
            client.put(f"/v1/routes/{exp_route}/config",
                       json={"k": 1, "priority_customers": ["expiry-vip"]})
            # Main bucket at m0: 6 requests (4x200 + 2x500) for old-timer.
            for code, n in [(200, 4), (500, 2)]:
                for _ in range(n):
                    r = client.post("/v1/records", json={"route": exp_route, "customer": "old-timer",
                                                       "status_code": code, "minute": m0})
                    assert r.status_code == 202, r.text
            # Boundary bucket m0-4: one request, expires at server minute m0+1.
            r = client.post("/v1/records", json={"route": exp_route, "customer": "boundary-cust",
                                                 "status_code": 200, "minute": m0 - 4})
            ok("expiry seed accepted", r.status_code == 202, r.text)
            print(f"  expiry seeded at m0={m0}; waiting for natural expiry "
                  f"(main bucket drops at server minute {m0 + 5})...")

            deadline_epoch = (m0 + 5) * 60 + 90  # small margin after bucket roll
            observed = []
            while time.time() < deadline_epoch:
                try:
                    c = client.get("/v1/clock", timeout=5).json()
                    s = client.get(f"/v1/routes/{exp_route}/stats", timeout=5).json()
                except httpx.TransportError as exc:
                    print(f"  [poll] transient transport error {exc!r}; retry in 10s", flush=True)
                    time.sleep(10)
                    continue
                tot = s["totals"]
                observed.append((c["now_minute"], tot["requests"], tot["errors_5xx"]))
                print(f"  [poll] now={c['now_minute']} totals={tot}", flush=True)
                if c["now_minute"] >= m0 + 5 and tot["requests"] == 0:
                    break
                time.sleep(10)

            final_clock = client.get("/v1/clock").json()
            s = client.get(f"/v1/routes/{exp_route}/stats").json()
            print("  expiry observation tail:", observed[-6:])
            print(f"  final now_minute={final_clock['now_minute']} totals={s['totals']}")
            ok("old current-minute bucket expired naturally after ~5 min",
               final_clock["now_minute"] >= m0 + 5 and s["totals"] == {"requests": 0, "errors_5xx": 0},
               f"clock={final_clock['now_minute']} totals={s['totals']}")
            ok("expiry query still reconciles", reconcile(s), json.dumps(s["reconciliation"]))
            # The priority row is still present (zeroed) after its traffic expired.
            ok("priority customer row retained with zeroed series",
               any(c["customer"] == "expiry-vip" and c["requests"] == 0 for c in s["customers"]),
               str([(c["customer"], c["requests"]) for c in s["customers"]]))

    print(f"\nLIVE CHECK RESULT: {PASS} passed, {FAIL} failed")
    print("LIVE_CHECK_PASS" if FAIL == 0 else "LIVE_CHECK_FAIL")
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
