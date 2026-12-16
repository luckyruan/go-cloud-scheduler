"""Paired, rule-scored evaluation of the report modes through the real HTTP API."""

import argparse
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_EVEN
import json
import os
from pathlib import Path
import re
from statistics import median
import sys
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen


CASES = Path(__file__).with_name("report_cases.json")
MODES = ("single", "orchestrated")
TERMINAL = {"SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED"}


def prior_day(value):
    return (date.fromisoformat(value) - timedelta(days=1)).isoformat()


def seed_sql(cases):
    rows = {}
    for case in cases:
        day = date.fromisoformat(case["date"]).isoformat()
        for key, when in (("today", day), ("prior", prior_day(day))):
            if key not in case:
                continue
            values = tuple(case[key])
            assert len(values) == 3 and all(type(n) is int and n >= 0 for n in values)
            assert values[2] <= values[1] and when not in rows
            rows[when] = values
    values = ",\n".join(f"('{day}',{orders},{requests},{errors})" for day, (orders, requests, errors) in sorted(rows.items()))
    return (
        "INSERT INTO report_daily_metrics(report_date,order_count,http_requests,http_errors) VALUES\n"
        + values + "\nON CONFLICT (report_date) DO NOTHING;"
    )


def get_json(base, key, path, body=None):
    request = Request(base + path, None if body is None else json.dumps(body).encode(),
                      {"X-API-Key": key, "Content-Type": "application/json"})
    with urlopen(request, timeout=8) as reply:
        return json.load(reply)


def metrics(base, mode):
    values = dict(calls=0, missing_split=0, prompt=0, completion=0, total=0)
    with urlopen(base + "/metrics", timeout=8) as reply:
        for line in reply.read().decode().splitlines():
            match = re.fullmatch(r"(report_model_calls_total|report_model_tokens_total)\{(.*)\} (\S+)", line)
            if not match:
                continue
            name, raw_labels, number = match.groups()
            labels = dict(re.findall(r'(\w+)="([^"]*)"', raw_labels))
            if labels.get("mode") != mode:
                continue
            count = int(float(number))
            if name == "report_model_calls_total":
                values["calls"] += count
                if labels["usage"] != "split":
                    values["missing_split"] += count
            else:
                values[labels["kind"]] += count
    return values


def workflow(base, key, mode, case, timeout):
    started = time.monotonic()
    try:
        report = get_json(base, key, "/reports", {
            "date": case["date"], "goal": case["goal"], "mode": mode,
            "memoryEnabled": False, "timeoutSeconds": timeout,
        })
    except HTTPError as exc:
        return {"status": f"HTTP_{exc.code}"}, time.monotonic() - started
    limit = started + timeout + 5
    path = "/reports/" + report["reportId"]
    while time.monotonic() < limit:
        state = get_json(base, key, path)
        if state["status"] in TERMINAL:
            return state, time.monotonic() - started
        time.sleep(0.15)
    return {"status": "POLL_TIMEOUT", "reportId": report["reportId"]}, time.monotonic() - started


def rate(values):
    return Decimal(100) * values[2] / values[1] if values[1] else None


def decimal_places(value):
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)


def fact_block(day, values):
    orders, requests, errors = values
    error_rate = rate(values)
    printed = f"{decimal_places(error_rate):.2f}%" if error_rate is not None else "unavailable (no requests)"
    return [f"Date: {day}", f"Orders: {orders}", f"HTTP requests: {requests}",
            f"HTTP errors: {errors}", f"HTTP error rate: {printed}"]


def expected_facts(case):
    today = case["today"]
    lines = fact_block(case["date"], today)
    if case["goal"] == "compare":
        prior = case["prior"]
        lines += fact_block(prior_day(case["date"]), prior)
        if rate(today) is not None and rate(prior) is not None:
            change = decimal_places(rate(today) - rate(prior))
            lines += [f"Changes vs previous day: orders {today[0]-prior[0]:+d}; HTTP error rate {change:+.2f} percentage points."]
    return lines


def score(case, mode, result):
    steps = {step["name"]: step for step in result.get("steps", [])}
    for step in steps.values():
        assert "memory" not in (step.get("result") or {}), "benchmark reports must not use previous runs as memory"
    if "expect" in case:
        return {"edgeCorrect": result["status"] == case["expect"] and not result.get("report"),
                "failedStep": next((step["name"] for step in steps.values() if step["status"] == "FAILED"), None)}
    if result["status"] != "SUCCEEDED":
        return {"factsCorrect": False, "followUpCorrect": False if "followUp" in case else None}
    observed = [line for line in result["report"].splitlines()
                if line.startswith(("Date:", "Orders:", "HTTP requests:", "HTTP errors:", "HTTP error rate:", "Changes vs previous day:"))]
    if mode == "single":
        single = steps["single"]["result"]
        action = "inspect_errors" if single["focus"] == "reliability_first" else "review_orders"
        chosen = single["tool"]
    else:
        action = steps["analyze"]["result"]["focus"]
        chosen = steps["plan"]["result"]["route"]
    return {"factsCorrect": observed == expected_facts(case),
            "decision": chosen, "followUp": action,
            "followUpCorrect": action == case["followUp"] if "followUp" in case else None}


def evaluate(base, key, case, mode, timeout, repeat):
    before = metrics(base, mode)
    result, elapsed = workflow(base, key, mode, case, timeout)
    after = metrics(base, mode)
    usage = {name: after[name] - before[name] for name in before}
    if min(usage.values()) < 0:
        raise RuntimeError("counter reset within a case; use an isolated, stable report service")
    if result["status"] == "SUCCEEDED":
        traces = [step["result"][name] for step in result["steps"] if "result" in step
                  for name in ("toolSelectionCall", "modelCall") if name in step["result"]]
        assert traces and all(t["gatewayRequestId"] and not t["provider"].lower().startswith("mock") for t in traces)
        assert usage["calls"] >= len(traces)
    return {"id": case["id"], "mode": mode, "repeat": repeat, "goal": case["goal"],
            "reportId": result.get("reportId"), "status": result["status"], "seconds": round(elapsed, 3),
            "usage": usage, **score(case, mode, result)}


def summarize(rows, prices):
    output = {}
    for mode in MODES:
        attempts = [row for row in rows if row["mode"] == mode]
        normal = [row for row in attempts if "factsCorrect" in row]
        good = [row for row in normal if row["status"] == "SUCCEEDED"]
        action = [row for row in normal if row.get("followUpCorrect") is not None]
        edges = [row for row in attempts if "edgeCorrect" in row]
        usage = {kind: sum(row["usage"][kind] for row in normal) for kind in normal[0]["usage"]}
        cost = None
        if prices and usage["missing_split"] == 0:
            cost = round((usage["prompt"] * prices[0] + usage["completion"] * prices[1]) / 1_000_000, 6)
        output[mode] = {
            "normalCases": len(normal), "completed": len(good), "factsCorrect": sum(row["factsCorrect"] for row in normal),
            "followUpCorrect": sum(row["followUpCorrect"] for row in action), "followUpCases": len(action),
            "edgeCorrect": sum(row["edgeCorrect"] for row in edges), "edgeCases": len(edges),
            "medianSuccessSeconds": round(median(row["seconds"] for row in good), 3) if good else None,
            "maxSuccessSeconds": max((row["seconds"] for row in good), default=None),
            "usageNormalCases": usage, "illustrativeCostNormalCases": cost,
        }
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8092")
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=90)
    parser.add_argument("--prompt-price", type=float)
    parser.add_argument("--completion-price", type=float)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--print-seed", action="store_true")
    args = parser.parse_args()
    cases = json.loads(CASES.read_text(encoding="utf-8"))
    if args.print_seed:
        print(seed_sql(cases))
        return
    if args.repeats < 1 or not 1 <= args.timeout <= 3600:
        parser.error("use at least one repeat and a timeout from 1 to 3600 seconds")
    prices = None
    if args.prompt_price is not None or args.completion_price is not None:
        if None in (args.prompt_price, args.completion_price) or min(args.prompt_price, args.completion_price) < 0:
            parser.error("specify both nonnegative illustrative prices per million Tokens")
        prices = (args.prompt_price, args.completion_price)
    base, key = args.url.rstrip("/"), os.environ["REPORT_API_KEY"]
    warmup = []
    for mode in MODES:
        print("warm-up", mode, flush=True, file=sys.stderr)
        row = evaluate(base, key, cases[0], mode, args.timeout, 0)
        if row["status"] != "SUCCEEDED":
            raise RuntimeError(f"warm-up failed for {mode}; verify seed data and model configuration")
        warmup.append(row)
    rows = []
    for repeat in range(1, args.repeats + 1):
        for index, case in enumerate(cases):
            for mode in (MODES if (index + repeat) % 2 else MODES[::-1]):
                row = evaluate(base, key, case, mode, args.timeout, repeat)
                rows.append(row)
                print(f"{repeat} {case['id']} {mode} {row['status']} {row['seconds']:.3f}s {row['usage']['total']} tokens",
                      flush=True, file=sys.stderr)
    report = {"repeats": args.repeats, "modelMemory": False, "pricingPerMillionTokens": prices,
              "summary": summarize(rows, prices), "warmup": warmup, "runs": rows}
    rendered = json.dumps(report, indent=2)
    if args.output:
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)


if __name__ == "__main__":
    main()
