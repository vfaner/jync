#!/usr/bin/env python3
"""Parse [BENCH ...] lines and compare/save performance baselines.

Usage:
  performance-baseline.py compare --log LOG --baseline BASELINE [--max-regression PCT]
  performance-baseline.py save --log LOG --baseline BASELINE
"""
import argparse
import datetime
import json
import re
import sys

LINE = re.compile(r"\[BENCH ([^\]]+)\]\s+(.*)$")


def parse_tokens(body):
    tokens = {}
    for part in body.split():
        if "=" in part:
            key, value = part.split("=", 1)
            tokens[key] = value
    return tokens


def as_int(value):
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def parse_log(path):
    metrics = {}
    with open(path, "r", encoding="utf-8", errors="replace") as handle:
        for raw in handle:
            match = LINE.search(raw)
            if not match:
                continue
            section = match.group(1).strip()
            tokens = parse_tokens(match.group(2).strip())
            if section == "incremental":
                mode = tokens.get("mode", "?")
                scenario = tokens.get("scenario", "?")
                ms = as_int(tokens.get("ms"))
                if ms is None:
                    continue
                entry = {"ms": ms, "rows": as_int(tokens.get("rows"))}
                if tokens.get("path"):
                    entry["path"] = tokens["path"]
                metrics[f"incremental.{mode}.{scenario}.ms"] = entry
            elif section == "etl":
                scenario = tokens.get("scenario", "?")
                ms = as_int(tokens.get("ms"))
                if ms is None:
                    continue
                entry = {
                    "ms": ms,
                    "rows": as_int(tokens.get("rowsPerTask")),
                    "tasks": as_int(tokens.get("tasks")),
                }
                metrics[f"etl.{scenario}.ms"] = entry
            elif section == "etl-retry":
                rows = as_int(tokens.get("rowsPerTask"))
                for field in ("initialMs", "retryMs"):
                    ms = as_int(tokens.get(field))
                    if ms is not None:
                        metrics[f"etl-retry.{field}.ms"] = {"ms": ms, "rows": rows}
            elif section == "product":
                product = tokens.get("type", "?")
                scenario = tokens.get("scenario", "?")
                ms = as_int(tokens.get("ms"))
                if ms is None:
                    continue
                entry = {"ms": ms, "rows": as_int(tokens.get("rows"))}
                if tokens.get("path"):
                    entry["path"] = tokens["path"]
                metrics[f"product.{product}.{scenario}.ms"] = entry
            elif section == "binary-copy":
                src = tokens.get("src", "?")
                dst = tokens.get("dst", "?")
                ms = as_int(tokens.get("ms"))
                if ms is None:
                    continue
                entry = {"ms": ms, "rows": as_int(tokens.get("rows"))}
                if tokens.get("path"):
                    entry["path"] = tokens["path"]
                metrics[f"binary-copy.{src}->{dst}.ms"] = entry
    return metrics


def load_baseline(path):
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def cmd_compare(args):
    current = parse_log(args.log)
    if not current:
        print(f"ERROR no [BENCH ...] lines found in {args.log}", file=sys.stderr)
        return 2
    baseline = load_baseline(args.baseline)
    base_metrics = baseline.get("metrics", {})
    threshold = args.max_regression
    if threshold is None:
        threshold = float(baseline.get("maxRegressionPercent", 30))
    print(f"Benchmark comparison against {args.baseline} "
          f"(regression threshold +{threshold:g}%, baseline updated "
          f"{baseline.get('updated', 'unknown')})")
    failures = []
    for key in sorted(base_metrics):
        expected = base_metrics[key]
        actual = current.get(key)
        if actual is None:
            print(f"SKIP  {key}: not present in this run")
            continue
        expected_rows = expected.get("rows")
        actual_rows = actual.get("rows")
        if expected_rows is not None and actual_rows is not None \
                and expected_rows != actual_rows:
            print(f"SKIP  {key}: row count changed "
                  f"({expected_rows} -> {actual_rows}); use a matching baseline")
            continue
        expected_path = expected.get("path")
        actual_path = actual.get("path")
        if expected_path and actual_path and expected_path != actual_path:
            failures.append(f"PATH  {key}: expected {expected_path}, got {actual_path}")
            print(f"FAIL  {key}: path {actual_path} != baseline {expected_path}")
        base_ms = expected.get("ms")
        cur_ms = actual.get("ms")
        if base_ms is None or cur_ms is None or base_ms <= 0:
            print(f"SKIP  {key}: baseline/current ms unavailable")
            continue
        percent = (cur_ms - base_ms) * 100.0 / base_ms
        metric_threshold = float(expected.get("maxRegressionPercent", threshold))
        arrow = "+" if percent >= 0 else ""
        if percent > metric_threshold:
            line = (f"REGRESS {key}: {cur_ms}ms vs baseline {base_ms}ms "
                    f"({arrow}{percent:.1f}% > +{metric_threshold:g}%)")
            failures.append(line)
            print(f"FAIL  {key}: {cur_ms}ms vs baseline {base_ms}ms "
                  f"({arrow}{percent:.1f}% > +{metric_threshold:g}%)")
        else:
            print(f"OK    {key}: {cur_ms}ms vs baseline {base_ms}ms "
                  f"({arrow}{percent:.1f}%)")
    new_keys = sorted(set(current) - set(base_metrics))
    for key in new_keys:
        print(f"NEW   {key}: {current[key].get('ms')}ms (not in baseline)")
    if failures:
        print(f"\n{len(failures)} benchmark regression(s) detected:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print("\nBenchmark comparison passed.")
    return 0


def cmd_save(args):
    current = parse_log(args.log)
    if not current:
        print(f"ERROR no [BENCH ...] lines found in {args.log}", file=sys.stderr)
        return 2
    try:
        baseline = load_baseline(args.baseline)
    except (OSError, ValueError):
        baseline = {
            "version": 1,
            "environment": "",
            "maxRegressionPercent": 30,
            "metrics": {},
        }
    metrics = baseline.setdefault("metrics", {})
    metrics.update(current)
    baseline["updated"] = datetime.date.today().isoformat()
    baseline["metrics"] = dict(sorted(metrics.items()))
    with open(args.baseline, "w", encoding="utf-8") as handle:
        json.dump(baseline, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    print(f"Saved {len(current)} benchmark metric(s) to {args.baseline}")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    compare = sub.add_parser("compare")
    compare.add_argument("--log", required=True)
    compare.add_argument("--baseline", required=True)
    compare.add_argument("--max-regression", type=float, default=None)
    save = sub.add_parser("save")
    save.add_argument("--log", required=True)
    save.add_argument("--baseline", required=True)
    args = parser.parse_args()
    if args.command == "compare":
        return cmd_compare(args)
    return cmd_save(args)


if __name__ == "__main__":
    sys.exit(main())
