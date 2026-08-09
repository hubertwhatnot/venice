#!/usr/bin/env python3
"""Audit data-prod Venice stores using store config + latest completed PushJobDetails."""

import argparse
import json
import shlex
import subprocess
import sys
import uuid
from pathlib import Path


PROD_CONTEXT = "use1-data-prod-eks-01-eng-user"
NAMESPACE = "venice"
CLIENT_POD = "venice-client-0"
CONTROLLER = "http://venice-controller:5555"
CLUSTER = "venice-cluster0"
SYSTEM_STORE_PREFIX = "venice_system_store_"
SLOW_PUSH_MS = 10 * 60 * 1000
MIN_PARTITIONS = 10
MIN_COMPRESSION_SAVINGS_PCT = 20.0
MAX_VALUE_BYTES = 400 * 1024
COMPRESSION_VALUES = {"NO_OP": 0, "GZIP": 1, "ZSTD": 2, "ZSTD_WITH_DICT": 3}


def analyze(stores):
    rows = []
    for store in stores:
        name = store["name"]
        if name.startswith(SYSTEM_STORE_PREFIX):
            continue
        details = store.get("pushDetails")
        completed = bool(details and details.get("overallStatus") and details["overallStatus"][-1].get("status") == 1)
        if not completed:
            details = None
        duration_ms = details.get("jobDurationInMs") if details else None
        raw = details.get("totalRawValueBytes") if details else None
        compressed = details.get("totalCompressedValueBytes") if details else None
        compression = store.get("compressionStrategy", "NO_OP")
        savings = None
        strategy_matches = (
            details is not None
            and compression in COMPRESSION_VALUES
            and details.get("valueCompressionStrategy") == COMPRESSION_VALUES[compression]
        )
        if strategy_matches and compression != "NO_OP" and raw is not None and compressed is not None and raw > 0 and compressed >= 0:
            savings = (1 - compressed / raw) * 100
        findings = []
        slow = duration_ms is not None and duration_ms > SLOW_PUSH_MS
        under_partitioned = store["partitionCount"] < MIN_PARTITIONS
        ineffective = (
            savings is not None
            and compressed * 100 > raw * (100 - MIN_COMPRESSION_SAVINGS_PCT)
        )
        largest_value = details.get("largestUncompressedValueSizeBytes") if details else None
        large_value = largest_value is not None and largest_value > MAX_VALUE_BYTES
        if slow:
            findings.append("slow push")
        if under_partitioned:
            findings.append("<10 partitions")
        if ineffective:
            findings.append("compression <20% savings")
        if large_value:
            findings.append("max value >400 KiB")
        rows.append(
            {
                "name": name,
                "version": store.get("currentVersion", 0),
                "partition_count": store["partitionCount"],
                "compression": compression,
                "duration_ms": duration_ms,
                "records": details.get("totalNumberOfRecords") if details else None,
                "raw_bytes": raw,
                "compressed_bytes": compressed,
                "compression_savings_pct": savings,
                "largest_value_bytes": largest_value,
                "slow": slow,
                "under_partitioned": under_partitioned,
                "ineffective_compression": ineffective,
                "large_value": large_value,
                "findings": findings,
                "push_details_missing": store.get("currentVersion", 0) > 0 and details is None,
                "overall_status": details.get("overallStatus") if details else None,
            }
        )
    return rows


def fmt_duration(ms):
    return "n/a" if ms is None or ms < 0 else f"{ms / 60000:.1f}m"


def fmt_int(value):
    return "n/a" if value is None or value < 0 else f"{value:,}"


def fmt_gib(value):
    return "n/a" if value is None or value < 0 else f"{value / 1024**3:.2f}"


def fmt_pct(value):
    return "n/a" if value is None else f"{value:.1f}%"


def fmt_kib(value):
    return "n/a" if value is None or value < 0 else f"{value / 1024:.2f}"


def table(rows, columns):
    print("| " + " | ".join(label for label, _ in columns) + " |")
    print("|" + "|".join("---" for _ in columns) + "|")
    for row in rows:
        print("| " + " | ".join(render(row) for _, render in columns) + " |")


def print_report(rows):
    findings = [row for row in rows if row["findings"]]
    slow = sorted((row for row in rows if row["slow"]), key=lambda row: row["duration_ms"], reverse=True)
    small = sorted((row for row in rows if row["under_partitioned"]), key=lambda row: (row["partition_count"], row["name"]))
    ineffective = sorted(
        (row for row in rows if row["ineffective_compression"]),
        key=lambda row: row["compression_savings_pct"],
    )
    large = sorted(
        (row for row in rows if row["large_value"]),
        key=lambda row: row["largest_value_bytes"],
        reverse=True,
    )
    missing = [row for row in rows if row["push_details_missing"]]

    print("# Venice data-prod entity audit")
    print(
        "\nThresholds: latest completed push >10 minutes; configured partitions <10; "
        "enabled compression savings <20%; maximum uncompressed value >400 KiB."
    )
    print("\n## Summary")
    table(
        [
            {"metric": "Audited user stores", "count": len(rows)},
            {"metric": "Stores with findings", "count": len(findings)},
            {"metric": "Slow latest completed pushes", "count": len(slow)},
            {"metric": "Stores below 10 partitions", "count": len(small)},
            {"metric": "Ineffective enabled compression", "count": len(ineffective)},
            {"metric": "Stores with maximum value >400 KiB", "count": len(large)},
            {"metric": "Missing latest push details", "count": len(missing)},
        ],
        [("Metric", lambda r: r["metric"]), ("Count", lambda r: str(r["count"]))],
    )

    print("\n## Slow latest completed pushes (>10 minutes)")
    if slow:
        table(
            slow,
            [
                ("Store", lambda r: f"`{r['name']}`"),
                ("Version", lambda r: str(r["version"])),
                ("Partitions", lambda r: str(r["partition_count"])),
                ("Duration", lambda r: fmt_duration(r["duration_ms"])),
                ("Records", lambda r: fmt_int(r["records"])),
                ("Raw GiB", lambda r: fmt_gib(r["raw_bytes"])),
            ],
        )
    else:
        print("No findings.")

    print("\n## Stores configured with fewer than 10 partitions")
    if small:
        table(
            small,
            [
                ("Store", lambda r: f"`{r['name']}`"),
                ("Version", lambda r: str(r["version"])),
                ("Partitions", lambda r: str(r["partition_count"])),
                ("Last push", lambda r: fmt_duration(r["duration_ms"])),
                ("Raw GiB", lambda r: fmt_gib(r["raw_bytes"])),
            ],
        )
    else:
        print("No findings.")

    print("\n## Enabled compression saving less than 20%")
    if ineffective:
        table(
            ineffective,
            [
                ("Store", lambda r: f"`{r['name']}`"),
                ("Compression", lambda r: r["compression"]),
                ("Raw GiB", lambda r: fmt_gib(r["raw_bytes"])),
                ("Compressed GiB", lambda r: fmt_gib(r["compressed_bytes"])),
                ("Savings", lambda r: fmt_pct(r["compression_savings_pct"])),
                ("Records", lambda r: fmt_int(r["records"])),
            ],
        )
    else:
        print("No findings.")

    print("\n## Stores with maximum value larger than 400 KiB")
    if large:
        table(
            large,
            [
                ("Store", lambda r: f"`{r['name']}`"),
                ("Version", lambda r: str(r["version"])),
                ("Partitions", lambda r: str(r["partition_count"])),
                ("Max value KiB", lambda r: fmt_kib(r["largest_value_bytes"])),
                ("Records", lambda r: fmt_int(r["records"])),
                ("Raw GiB", lambda r: fmt_gib(r["raw_bytes"])),
            ],
        )
    else:
        print("No findings.")

    print("\n## Suggestions")
    suggestions = []
    if small:
        suggestions.append(
            f"- Raise configured partition count to 10 for {len(small)} store(s); this applies to the next pushed version."
        )
    if ineffective:
        suggestions.append(
            f"- Test `NO_OP` compression for {len(ineffective)} store(s) on a subsequent version; prioritize negative savings."
        )
    if slow:
        suggestions.append(
            "- For slow pushes already at 10+ partitions, compare writer time with ingestion/status-polling time before changing partitions."
        )
        for row in slow:
            statuses = row.get("overall_status") or []
            if len(statuses) >= 4:
                write_ms = statuses[-2]["timestamp"] - statuses[1]["timestamp"]
                ingest_ms = statuses[-1]["timestamp"] - statuses[-2]["timestamp"]
                suggestions.append(
                    f"- `{row['name']}`: Kafka writer phase {fmt_duration(write_ms)}; ingestion/status-polling phase {fmt_duration(ingest_ms)}."
                )
    if missing:
        suggestions.append(
            f"- Investigate {len(missing)} store(s) without current-version push details before making compression recommendations."
        )
    print("\n".join(suggestions) if suggestions else "- No changes suggested.")

    print("\n### Proposed commands (not executed)")
    commands = []
    for row in small:
        commands.append(
            "- `kubectl --context use1-data-prod-eks-01-eng-user exec venice-client-0 -n venice -- "
            "java -jar /opt/venice/bin/venice-admin-tool-all.jar --update-store "
            "--url http://venice-controller:5555 --cluster venice-cluster0 "
            f"--store {row['name']} --partition-count 10`"
        )
    for row in ineffective:
        commands.append(
            "- `kubectl --context use1-data-prod-eks-01-eng-user exec venice-client-0 -n venice -- "
            "java -jar /opt/venice/bin/venice-admin-tool-all.jar --update-store "
            "--url http://venice-controller:5555 --cluster venice-cluster0 "
            f"--store {row['name']} --compression-strategy NO_OP`"
        )
    print("\n".join(commands) if commands else "- None.")

    print("\n## Approval gate")
    print("No changes were made. Select stores/settings explicitly and approve them before any data-prod mutation.")


def run(command, stdin=None):
    result = subprocess.run(command, input=stdin, text=True, capture_output=True, check=True)
    return result.stdout


def collect_live(script_dir):
    kubectl = ["kubectl", "--context", PROD_CONTEXT]
    pod = ["exec", CLIENT_POD, "-n", NAMESPACE, "--"]
    collector = (script_dir / "collect-stores.py").read_text()
    collect = lambda: json.loads(
        run(kubectl + ["exec", "-i", CLIENT_POD, "-n", NAMESPACE, "--", "python3", "-"], collector)
    )
    stores = collect()
    for _ in range(2):
        targets = [store for store in stores if store["currentVersion"] > 0 and not store["name"].startswith(SYSTEM_STORE_PREFIX)]
        if not targets:
            return stores

        java_source = script_dir / "FetchPushJobDetails.java"
        args = [item for store in targets for item in (store["name"], str(store["currentVersion"]))]
        remote_dir = f"/tmp/venice-audit-{uuid.uuid4().hex}"
        run(kubectl + pod + ["mkdir", remote_dir])
        try:
            run(kubectl + ["cp", str(java_source), f"{NAMESPACE}/{CLIENT_POD}:{remote_dir}/FetchPushJobDetails.java"])
            command = (
                f"javac -cp /opt/venice/bin/venice-client-all.jar {shlex.quote(remote_dir)}/FetchPushJobDetails.java >/dev/null 2>&1 && "
                f"java -cp {shlex.quote(remote_dir)}:/opt/venice/bin/venice-client-all.jar FetchPushJobDetails "
                + " ".join(shlex.quote(arg) for arg in args)
                + " 2>/dev/null"
            )
            output = run(kubectl + pod + ["sh", "-c", command])
        finally:
            run(kubectl + pod + ["rm", "-rf", remote_dir])
        details = {}
        for line in output.splitlines():
            if not line.startswith("PJD\t"):
                continue
            _, name, version, payload = line.split("\t", 3)
            details[(name, int(version))] = None if payload == "null" else json.loads(payload)
        current = collect()
        old_versions = {store["name"]: store["currentVersion"] for store in stores}
        if all(old_versions.get(store["name"]) == store["currentVersion"] for store in current):
            for store in current:
                store["pushDetails"] = details.get((store["name"], store["currentVersion"]))
            return current
        stores = current
    raise RuntimeError("Store versions changed during both audit collection attempts")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", type=Path, help="Analyze fixture JSON instead of querying data-prod")
    args = parser.parse_args()
    stores = json.loads(args.fixture.read_text()) if args.fixture else collect_live(Path(__file__).parent)
    print_report(analyze(stores))


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        print(error.stderr or error.stdout, file=sys.stderr)
        raise SystemExit(error.returncode)
