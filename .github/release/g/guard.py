"""Compare complete PG schedules and collect alternating, same-host benchmark pairs."""
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys

BASE = "826de3fc7753416503fa0f3c680ac6926fecf70a"
ITER = "BenchmarkSnapshotIteratorSeekNext"
DICT = "BenchmarkValueLogDictCompressibilitySweep"
KINDS = ("highly_compressible_tail64", "medium_compressible", "incompressible")
ROWS = {f"{ITER}/keys={keys}/{op}" for keys in (1024, 16384)
        for op in ("snapshot_seek", "snapshot_next", "public_seek_baseline", "public_next_baseline")}
ROWS.update(f"{DICT}/valsize=1024/{kind}/dict_{mode}/k=4" for kind in KINDS for mode in ("off", "on"))
PAIRS = 8


def parse(rows):
    if len(rows) != 230 or rows[0] != "test\tpsql_exit\texact":
        raise ValueError("expected complete PG17 schedule")
    cases = {}
    for row in rows[1:]:
        case, code, exact = row.split("\t")
        if not case or case in cases or code != "0" or exact not in {"0", "1"}:
            raise ValueError(f"invalid PG17 result {row}")
        cases[case] = exact == "1"
    return cases


def compare(old, new):
    if old.keys() != new.keys():
        raise ValueError("schedule changed")
    lost = [name for name in old if old[name] and not new[name]]
    if lost:
        raise ValueError(f"PG17 regressions: {lost}")
    return [name for name in new if new[name] and not old[name]]


def report(folder):
    total, missing, passed, _, _, panics = map(int, (folder / "counts").read_text().split())
    cases = parse((folder / "results.tsv").read_text().splitlines())
    if (total, missing, passed, panics) != (229, 0, sum(cases.values()), 0) or (folder / "failures.txt").stat().st_size:
        raise ValueError("PG17 counts, infrastructure or panic failure")
    return cases


def measurements(lines):
    result = {}
    for line in lines:
        if not line.startswith("Benchmark"):
            continue
        fields = line.split()
        name = re.sub(r"-[0-9]+$", "", fields[0])
        if name not in ROWS or name in result or int(fields[1]) < 1:
            raise ValueError(f"unexpected benchmark: {name}")
        row = {}
        for key in ("ns/op", "B/op", "allocs/op"):
            value = float(fields[fields.index(key) - 1])
            if not 0 <= value < float("inf") or (not value and key == "ns/op"):
                raise ValueError("invalid sample")
            row[key] = value
        if name.startswith(DICT):
            ratio = float(fields[fields.index("observed_ratio") - 1])
            if not 0 < ratio < float("inf"):
                raise ValueError("invalid compression ratio")
            row["observed_ratio"] = ratio
        result[name] = row
    if result.keys() != ROWS:
        raise ValueError(f"missing benchmark rows: {ROWS - result.keys()}")
    return result


def collect(out):
    cpu = min(os.sched_getaffinity(0))
    samples = {"baseline": [], "candidate": []}
    for i in range(PAIRS):
        for side in (list(samples) if i % 2 == 0 else list(reversed(samples))):
            raw = out / f"{side}-{i}.txt"
            with raw.open("w") as log:
                for name, selector in (("iter", f"^{ITER}$"),
                                       ("dict", f"^{DICT}$/^valsize=1024$/^({'|'.join(KINDS)})$/^dict_(off|on)$/^k=4$")):
                    subprocess.run(["taskset", "-c", str(cpu), str(out / f"{side}-{name}.test"),
                                    "-test.run=^$", "-test.cpu=1", "-test.benchmem",
                                    "-test.benchtime=200ms", "-test.bench=" + selector],
                                   check=True, timeout=180, stdout=log, stderr=subprocess.STDOUT)
            samples[side].append(measurements(raw.read_text().splitlines()))
    summary = {}
    for side, series in samples.items():
        summary[side] = {}
        for row in sorted(ROWS):
            values = [point[row]["ns/op"] for point in series]
            summary[side][row] = {"median_ns": statistics.median(values),
                                  "variance_ns2": statistics.variance(values)}
    return {"affinity": cpu, "pairs": PAIRS, "tags": [], "samples": samples,
            "observational": summary, "benchtime": "200ms"}


if __name__ == "__main__":
    out = Path(sys.argv[1]).resolve()
    old, new = [report(out / f"{side}.json.files") for side in ("baseline", "candidate")]
    pinned = parse(Path("scripts/pg17/upstream-baseline/results.tsv").read_text().splitlines())
    compare(pinned, old)
    gains = compare(old, new)
    evidence = {"baseline_sha": BASE, "candidate_sha": os.environ["ENGINE_SHA"],
                "gains": gains, "passing": sum(new.values()), "mode": os.environ["MODE"],
                "tests": {"pg17-regress": "pass"}}
    if sys.argv[2] == "release":
        evidence["measurements"] = collect(out)
        evidence["cpu"] = (out / "cpu.txt").read_text()
        evidence["tests"].update({"snapshot": "pass", "value-log": "pass"})
    (out / "evidence.json").write_text(json.dumps(evidence, indent=2))
