"""Exercise the report service against the seeded demo metrics."""

import argparse
import json
import os
import time
from urllib.request import Request, urlopen


def request(url, key, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(url, data, {"Content-Type": "application/json", "X-API-Key": key})
    with urlopen(req, timeout=5) as response:
        return response.status, json.load(response)


def wait_ready(urls):
    deadline = time.monotonic() + 240
    for url in urls:
        while True:
            try:
                with urlopen(url, timeout=3):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"service not ready: {url}")
                time.sleep(0.5)


def check(url, key, mode, goal, memory):
    started = time.monotonic()
    code, created = request(url + "/reports", key, {
        "date": "2026-12-15", "mode": mode, "goal": goal,
    })
    assert code == 202
    report_id = created["reportId"]
    print(f"submitted {mode}/{goal} reportId={report_id}", flush=True)
    last = None
    while time.monotonic() - started < 150:
        _, result = request(url + "/reports/" + report_id, key)
        states = [(step["name"], step["status"]) for step in result["steps"]]
        if states != last:
            print(" ".join(f"{name}={status}" for name, status in states), flush=True)
            last = states
        if result["status"] in ("FAILED", "CANCELLED", "TIMED_OUT"):
            raise RuntimeError(result)
        if result["status"] == "SUCCEEDED":
            break
        time.sleep(0.3)
    else:
        raise TimeoutError(f"report {report_id} not completed: {last}")

    steps = {step["name"]: step for step in result["steps"]}
    if mode == "orchestrated":
        decision = steps["plan"]["result"]["route"]
        assert decision == ("baseline" if goal == "compare" else "analyze"), decision
        assert steps["baseline"]["status"] == ("SUCCEEDED" if decision == "baseline" else "SKIPPED")
    if goal == "compare":
        assert "Previous day:" in result["report"]
    for fact in ("Orders: 120", "HTTP requests: 200", "HTTP errors: 3", "HTTP error rate: 1.50%"):
        assert fact in result["report"], fact

    calls = []
    for step in steps.values():
        if step["status"] == "SKIPPED":
            continue
        stage = step["result"]
        assert stage["skillCalls"], stage
        if memory:
            assert stage["memory"]["sourceReportId"] == memory, stage
        if "toolSelectionCall" in stage:
            calls.append(stage["toolSelectionCall"])
        calls.append(stage["modelCall"])
    ids = {call["gatewayRequestId"] for call in calls}
    assert len(ids) == len(calls) and all(ids)
    assert all(not call["provider"].lower().startswith("mock") for call in calls)
    tokens = sum(call["totalTokens"] for call in calls) if all("totalTokens" in call for call in calls) else None
    print(json.dumps({
        "reportId": report_id, "elapsedSeconds": round(time.monotonic() - started, 2),
        "calls": len(calls), "tokens": tokens, "gatewayRequestIds": sorted(ids),
        "proof": result,
    }, ensure_ascii=False))
    return report_id


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8092")
    parser.add_argument("--mode", choices=("single", "orchestrated"), default="single")
    parser.add_argument("--goal", choices=("snapshot", "compare"), default="snapshot")
    parser.add_argument("--memory-source")
    parser.add_argument("--all", action="store_true", help="verify both modes, branches and persisted memory")
    parser.add_argument("--gateway-health")
    parser.add_argument("--model-health")
    args = parser.parse_args()
    url = args.url.rstrip("/")
    key = os.environ["REPORT_API_KEY"]
    wait_ready([u for u in (url + "/healthz", args.gateway_health, args.model_health) if u])
    if args.all:
        single = check(url, key, "single", "compare", None)
        check(url, key, "single", "compare", single)
        check(url, key, "orchestrated", "snapshot", None)
        multi = check(url, key, "orchestrated", "compare", None)
        check(url, key, "orchestrated", "compare", multi)
        print("PASS: Single-Agent, both Orchestrator branches, and cross-report memory")
    else:
        check(url, key, args.mode, args.goal, args.memory_source)
