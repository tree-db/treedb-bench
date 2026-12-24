import copy
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

from qualify import (BENCH, CLUSTER, DRIVERS, ENGINE, KEYS, PHASES, READS, UPDATES,
                     check_binary, cluster_report, input_json, refs, test_events,
                     unified_reopen, unified_report, workflow_identity)

BENCH_SHA = "b" * 40
ENGINE_SHA = "e" * 40
CLUSTER_SHA = "c" * 40


def cluster_result():
    return {"passed": True, "scale": "smoke", "cells": ["B5"], "drivers": DRIVERS,
            "results": [{"driver": driver, "passed": True, "cell": "B5", "scale": "smoke",
                         "b5": {"burst_keys": KEYS, "verified_keys": KEYS,
                                "snapshot_bytes": 8192, "wire_bytes": 9500}}
                        for driver in DRIVERS]}


class QualificationTest(unittest.TestCase):
    def test_request_rejects_invalid_sha_and_duplicate_json(self):
        request = {"engine_sha": ENGINE_SHA, "cluster_sha": CLUSTER_SHA,
                   "consumer_shas": {"bench": BENCH_SHA, "cluster": CLUSTER_SHA}}
        self.assertEqual(refs(request)["engine"], ENGINE_SHA)
        request["cluster_sha"] = CLUSTER_SHA + "\npath=unreviewed"
        with self.assertRaisesRegex(ValueError, "invalid cluster SHA"):
            refs(request)
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "request.json"
            path.write_text('{"engine_sha":"a","engine_sha":"b"}')
            with self.assertRaisesRegex(ValueError, "duplicate request key"):
                input_json(path)

    def test_workflow_pin_must_equal_bench_commit(self):
        env = {"GITHUB_SHA": BENCH_SHA, "GITHUB_WORKFLOW_SHA": BENCH_SHA,
               "GITHUB_REPOSITORY": "tree-db/treedb-bench",
               "GITHUB_WORKFLOW_REF": "tree-db/treedb-bench/.github/workflows/qualify-engine.yml@refs/heads/main",
               "GITHUB_EVENT_NAME": "workflow_dispatch"}
        with patch.dict(os.environ, env):
            workflow_identity(BENCH_SHA)
            with self.assertRaisesRegex(ValueError, "workflow identity"):
                workflow_identity(ENGINE_SHA)

    def test_cluster_binary_requires_correct_replacement(self):
        program = f"{BENCH}/cmd/treedb_cluster_bench"
        modules = {ENGINE: {"version": "v0.1.10", "replacement": "/pins/engine", "sum": ""},
                   CLUSTER: {"version": "v0.0.0", "replacement": "/pins/cluster", "sum": ""}}
        build = (f"binary: go1.26.0\n\tpath\t{program}\n"
                 f"\tdep\t{ENGINE}\tv0.1.10\n\t=>\t/pins/engine\t(devel)\n"
                 f"\tdep\t{CLUSTER}\tv0.0.0\n\t=>\t/pins/cluster\t(devel)\n"
                 f"\tbuild\tvcs.revision={BENCH_SHA}\n\tbuild\tvcs.modified=false\n")
        check_binary(build, program, BENCH_SHA, modules)
        # In candidate-planned, MVS may advance the nominal version of a local
        # replacement (e.g. when a replaced sibling requires a newer pseudo-version)
        # while still compiling the exact pinned replacement directory.
        check_binary(build.replace(f"{ENGINE}\tv0.1.10", f"{ENGINE}\tv0.1.11-0.20261224000000-0123456789ab"),
                     program, BENCH_SHA, modules)
        with self.assertRaisesRegex(ValueError, rf"wrong {re.escape(CLUSTER)} replacement"):
            check_binary(build.replace("/pins/cluster", "/wrong/cluster"), program, BENCH_SHA, modules)

    def test_released_binary_requires_matching_module_sum_and_no_replacement(self):
        program = f"{BENCH}/cmd/unified_bench"
        modules = {ENGINE: {"version": "v0.1.10", "replacement": None, "sum": "h1:x"}}
        build = (f"binary: go1.26.0\n\tpath\t{program}\n\tdep\t{ENGINE}\tv0.1.10\th1:x\n"
                 f"\tbuild\tvcs.revision={BENCH_SHA}\n\tbuild\tvcs.modified=false\n")
        check_binary(build, program, BENCH_SHA, modules)
        for bad in (build.replace("h1:x", "h1:y"), build.replace("h1:x", "h1:x\n\t=>\t/other")):
            with self.assertRaisesRegex(ValueError, "module checksum or replacement"):
                check_binary(bad, program, BENCH_SHA, modules)

    def test_cluster_report_rejects_zero_validated_operations(self):
        result = cluster_result()
        cluster_report(result)
        result["results"][0]["b5"]["verified_keys"] = 0
        with self.assertRaisesRegex(ValueError, "did not verify all 128 cluster keys"):
            cluster_report(result)

    def test_cluster_report_rejects_duplicate_driver_results(self):
        result = cluster_result()
        result["results"][1] = copy.deepcopy(result["results"][0])
        with self.assertRaisesRegex(ValueError, "duplicate cluster driver"):
            cluster_report(result)

    def test_unified_reopen_matches_the_written_fixture(self):
        with tempfile.TemporaryDirectory() as root:
            scratch = Path(root).resolve()
            data = scratch / "tree"
            data.mkdir()
            config = {"case": "structured256", "keys": KEYS, "aggregate_reads": READS,
                      "updates": UPDATES, "seed": 24, "workers": 1}
            row = {"engine": "treedb", "config": config, "updated_keys": UPDATES,
                   "verified_keys": KEYS, "verified_misses": KEYS, "data_dir": str(data),
                   "phases": [{"name": name, "ops": READS, "requested_present": READS,
                               "requested_absent": 0, "observed_hits": READS} for name in PHASES]}
            self.assertEqual(unified_report([row], scratch), data)
            verify = {**row, "verification_only": True}
            unified_reopen(verify, [row], data)
            verify["verified_keys"] = 0
            with self.assertRaisesRegex(ValueError, "same fixture"):
                unified_reopen(verify, [row], data)

    def test_successful_package_skip_cannot_fulfill_required_case(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root, "events.jsonl")
            with path.open("w") as stream:
                for action, name in [("skip", "TestRequired"), ("pass", "TestOther"), ("pass", "")]:
                    event = {"Action": action, "Package": "pkg"}
                    if name:
                        event["Test"] = name
                    print(json.dumps(event), file=stream)
            self.assertEqual(test_events(path, [("pkg", "TestOther")]), 1)
            with self.assertRaisesRegex(ValueError, "missing required Go pass events"):
                test_events(path, [("pkg", "TestRequired")])


if __name__ == "__main__":
    unittest.main()
