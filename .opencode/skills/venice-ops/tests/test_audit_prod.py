#!/usr/bin/env python3
import importlib.util
import io
import json
import subprocess
from contextlib import redirect_stdout
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("audit_prod", ROOT / "scripts" / "audit-prod.py")
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)
FIXTURE = json.loads((Path(__file__).with_name("audit_fixture.json")).read_text())


def main():
    rows = audit.analyze(FIXTURE)
    by_name = {row["name"]: row for row in rows}

    assert "venice_system_store_ignore_me" not in by_name
    assert by_name["slow-small-ineffective"]["slow"] is True
    assert by_name["slow-small-ineffective"]["under_partitioned"] is True
    assert by_name["slow-small-ineffective"]["ineffective_compression"] is True
    assert round(by_name["slow-small-ineffective"]["compression_savings_pct"], 1) == 15.0
    assert by_name["fast-enough-effective"]["findings"] == []
    assert round(by_name["compression-hurts"]["compression_savings_pct"], 1) == -10.0
    assert by_name["no-op-small"]["ineffective_compression"] is False
    assert by_name["missing-push-details"]["under_partitioned"] is True
    assert by_name["missing-push-details"]["compression_savings_pct"] is None
    assert by_name["strategy-mismatch"]["compression_savings_pct"] is None
    assert by_name["zstd-ineffective"]["ineffective_compression"] is True
    assert by_name["plain-zstd-ineffective"]["ineffective_compression"] is True
    assert by_name["exact-thresholds"]["findings"] == []
    assert by_name["exact-max-value-threshold"]["large_value"] is False
    assert by_name["exact-max-value-threshold"]["findings"] == []
    assert by_name["large-value"]["large_value"] is True
    assert by_name["negative-counters"]["compression_savings_pct"] is None
    assert by_name["negative-counters"]["large_value"] is False
    assert by_name["incomplete-push"]["push_details_missing"] is True
    assert by_name["missing-push-details"]["push_details_missing"] is False
    assert by_name["missing-current-push-details"]["push_details_missing"] is True
    unknown = audit.analyze(
        [{
            "name": "unknown-compression",
            "partitionCount": 10,
            "currentVersion": 1,
            "compressionStrategy": "FUTURE_CODEC",
            "pushDetails": {
                "totalRawValueBytes": 100,
                "totalCompressedValueBytes": 200,
                "valueCompressionStrategy": None,
                "overallStatus": [{"status": 1}],
            },
        }]
    )[0]
    assert unknown["compression_savings_pct"] is None

    out = io.StringIO()
    with redirect_stdout(out):
        audit.print_report(rows)
    report = out.getvalue()
    for heading in (
        "# Venice data-prod entity audit",
        "## Summary",
        "## Slow latest completed pushes (>10 minutes)",
        "## Stores configured with fewer than 10 partitions",
        "## Enabled compression saving less than 20%",
        "## Stores with maximum value larger than 400 KiB",
        "## Suggestions",
        "## Approval gate",
    ):
        assert heading in report, heading
    assert "slow-small-ineffective" in report
    assert "compression-hurts" in report
    assert "large-value" in report
    assert "`large-value` | 2 | 10 | 400.00 | 50 | 0.00" in report
    assert "No changes were made" in report
    assert "--store slow-small-ineffective --partition-count 10" in report
    assert "--store compression-hurts --compression-strategy NO_OP" in report
    assert "--store large-value" not in report

    calls = []
    collect_count = 0
    real_run = audit.run

    def fake_run(command, stdin=None):
        nonlocal collect_count
        calls.append(command)
        if command[-2:] == ["python3", "-"]:
            collect_count += 1
            version = 1 if collect_count == 1 else 2
            return json.dumps([{"name": "store", "partitionCount": 10, "currentVersion": version, "compressionStrategy": "GZIP"}])
        if command[-3:] == ["sh", "-c", command[-1]]:
            version = 1 if collect_count < 3 else 2
            return f'PJD\tstore\t{version}\t{{"overallStatus":[{{"status":1}}]}}\n'
        return ""

    audit.run = fake_run
    try:
        stores = audit.collect_live(ROOT / "scripts")
        assert stores[0]["currentVersion"] == 2
        assert collect_count == 3
        assert audit.PROD_CONTEXT in calls[0]
        assert any(command[-3:-1] == ["rm", "-rf"] for command in calls), calls
    finally:
        audit.run = real_run

    calls = []
    audit.run = lambda command, stdin=None: calls.append(command) or (
        (_ for _ in ()).throw(subprocess.CalledProcessError(1, command))
        if "cp" in command
        else json.dumps([{"name": "store", "partitionCount": 10, "currentVersion": 1, "compressionStrategy": "GZIP"}])
    )
    try:
        try:
            audit.collect_live(ROOT / "scripts")
        except subprocess.CalledProcessError:
            pass
        assert any(command[-3:-1] == ["rm", "-rf"] for command in calls), calls
    finally:
        audit.run = real_run
    print("OK")


if __name__ == "__main__":
    main()
