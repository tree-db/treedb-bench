"""Qualify the benchmark commands against immutable engine and cluster inputs."""
import argparse
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import signal
import subprocess
import sys
import time

BENCH = "github.com/tree-db/treedb-bench"
ENGINE = "treedb.dev"
CLUSTER = "github.com/tree-db/treedb-distributed"
SLOT = "bench-engine"
TESTS = {"module-pins", "vet", "race", "comparator-build", "bounded-smoke"}
SHA = re.compile(r"[0-9a-f]{40}")
RACE_PACKAGES = ["./clusterbench/...", "./cmd/treedb_cluster_bench", "./cmd/pg_ycsb"]
COMMANDS = ("unified_bench", "treedb_cluster_bench", "benchprof",
            "mongo_gateway_bench", "clickbench_treedb")
SQLITE_TESTS = ["TestSQLiteBenchmarkSchemaExtractsIndexedFields",
                "TestSQLiteNativeColumnsBenchmarkSchemaStoresIndexedFields",
                "TestParseSQLiteDurabilitySettings", "TestSQLiteDurabilityModesOpenAndWrite"]
DRIVERS = ["treedb-cluster-hot", "treedb-cluster-cold", "treedb-cluster-selfhosted"]
PHASES = ["quicksilver_hits", "quicksilver_misses", "quicksilver_mixed", "quicksilver_concurrent"]
KEYS = 128
READS = 256
UPDATES = 8


def require(condition, message):
    if not condition:
        raise ValueError(message)


def write(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True, timeout=120).strip()


def input_json(path):
    def unique(pairs):
        result = dict(pairs)
        require(len(result) == len(pairs), "duplicate request key")
        return result

    require(path.stat().st_size <= 16 * 1024 * 1024, "request too large")
    request = json.loads(path.read_text(), object_pairs_hook=unique)
    require(isinstance(request, dict), "request must be an object")
    return request


def refs(request):
    pins = request.get("consumer_shas")
    require(isinstance(pins, dict), "missing consumer SHAs")
    result = {"engine": request.get("engine_sha"), "cluster": request.get("cluster_sha"),
              "bench": pins.get("bench")}
    for role, sha in result.items():
        require(isinstance(sha, str) and SHA.fullmatch(sha), f"invalid {role} SHA")
    require(result["cluster"] == pins.get("cluster"), "inconsistent cluster SHA")
    return result


def workflow_identity(bench_sha):
    require(os.getenv("GITHUB_SHA") == os.getenv("GITHUB_WORKFLOW_SHA") == bench_sha
            and os.getenv("GITHUB_REPOSITORY") == BENCH.removeprefix("github.com/")
            and os.getenv("GITHUB_WORKFLOW_REF") ==
            "tree-db/treedb-bench/.github/workflows/qualify-engine.yml@refs/heads/main"
            and os.getenv("GITHUB_EVENT_NAME") == "workflow_dispatch",
            "bench checkout or workflow identity differs from the request")


def trusted_source(repo, sha, checkout):
    main = "refs/remotes/origin/main"
    require(not git(repo, "status", "--porcelain"), f"dirty source checkout: {repo}")
    git(repo, "merge-base", "--is-ancestor", sha, main)
    if checkout:
        git(repo, "checkout", "--detach", sha)
    require(git(repo, "rev-parse", "HEAD") == sha, f"wrong source commit in {repo}")


def version_commit(repo, version):
    pseudo = re.search(r"-(\d{14})-([0-9a-f]{12})(?:\+incompatible)?$", version)
    if pseudo:
        return git(repo, "rev-parse", "--verify", pseudo[2] + "^{commit}")
    return git(repo, "rev-parse", "--verify", f"refs/tags/{version}^{{commit}}")


def objects(raw):
    decoder = json.JSONDecoder()
    result = {}
    while raw := raw.lstrip():
        value, end = decoder.raw_decode(raw)
        path = value["Path"]
        require(path not in result, f"duplicate effective module {path}")
        result[path] = value
        raw = raw[end:]
    return result


def build_info(raw):
    settings = {}
    dependencies = {}
    current = None
    program = None
    for line in raw.splitlines():
        parts = line.strip().split("\t")
        if parts[0] == "path":
            program = parts[1]
        elif parts[0] == "dep":
            current = parts[1]
            require(current not in dependencies, f"duplicate binary dependency {current}")
            dependencies[current] = {"version": parts[2], "checksum": parts[3] if len(parts) > 3 else ""}
        elif parts[0] == "=>":
            require(current is not None, "unexpected dependency replacement")
            dependencies[current]["replacement"] = parts[1:]
            current = None
        elif parts[0] == "build" and "=" in parts[1]:
            key, value = parts[1].split("=", 1)
            settings[key] = value
    return program, dependencies, settings


def check_binary(raw, program, bench_sha, modules):
    actual, dependencies, settings = build_info(raw)
    require(actual == program and settings.get("vcs.revision") == bench_sha
            and settings.get("vcs.modified") == "false", f"wrong benchmark binary source: {program}")
    for name, module in modules.items():
        item = dependencies.get(name)
        require(item is not None, f"{program} is missing {name}")
        if module["replacement"]:
            require(item.get("replacement", [None])[0] == module["replacement"],
                    f"{program} has the wrong {name} replacement")
        else:
            require(item["version"] == module["version"], f"{program} has the wrong {name} version")
            require("replacement" not in item and item["checksum"] == module["sum"],
                    f"{program} has the wrong {name} module checksum or replacement")
    return dependencies


def test_events(path, required=()):
    passes = set()
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            if event["Action"] == "pass" and event.get("Test"):
                passes.add((event["Package"], event["Test"]))
    require(bool(passes), f"no Go tests passed: {path.name}")
    require(set(required) <= passes, f"missing required Go pass events: {sorted(set(required) - passes)}")
    return len(passes)


def unified_report(value, scratch):
    require(isinstance(value, list) and len(value) == 1, "expected one unified result")
    row = value[0]
    expected = {"case": "structured256", "keys": KEYS, "aggregate_reads": READS, "updates": UPDATES,
                "seed": 24, "workers": 1}
    require(row["engine"] == "treedb" and all(row["config"].get(k) == v for k, v in expected.items()),
            "unified fixture identity differs")
    require(row["updated_keys"] == UPDATES and row["verified_keys"] == KEYS
            and row["verified_misses"] == KEYS, "unified workload did not verify the fixture")
    phases = row["phases"]
    require([phase["name"] for phase in phases] == PHASES, "missing unified read phases")
    for index, phase in enumerate(phases):
        require((phase["ops"] == READS if index < 3 else phase["ops"] > 0)
                and phase["requested_present"] + phase["requested_absent"] == phase["ops"]
                and phase["observed_hits"] == phase["requested_present"],
                f"unified read counts differ in {phase['name']}")
    data = Path(row["data_dir"]).resolve()
    require(data.is_relative_to(scratch) and data.is_dir(), "unexpected unified data path")
    return data


def unified_reopen(value, workload, data):
    require(value["verification_only"] is True and value["config"] == workload[0]["config"]
            and value["engine"] == "treedb" and Path(value["data_dir"]).resolve() == data
            and value["verified_keys"] == KEYS and value["verified_misses"] == KEYS,
            "unified reopen did not verify the same fixture")


def cluster_report(value):
    require(value["passed"] is True and value["scale"] == "smoke" and value["cells"] == ["B5"]
            and sorted(value["drivers"]) == sorted(DRIVERS), "incomplete cluster smoke report")
    require(sorted(row["driver"] for row in value["results"]) == sorted(DRIVERS),
            "missing or duplicate cluster driver result")
    for row in value["results"]:
        require(row["passed"] is True and row["cell"] == "B5" and row["scale"] == "smoke"
                and not row.get("error"), f"{row['driver']} did not complete B5")
        b5 = row["b5"]
        require(b5["burst_keys"] == KEYS and b5["verified_keys"] == KEYS
                and 0 < b5["snapshot_bytes"] <= b5["wire_bytes"],
                f"{row['driver']} did not verify all {KEYS} cluster keys")


class Run:
    def __init__(self, out, scratch, go_parallel):
        self.out = out
        self.out.mkdir()
        self.scratch = scratch
        self.scratch.mkdir()
        inherited = ("PATH", "HOME", "GOROOT", "GOCACHE", "GOMODCACHE")
        self.env = {key: os.environ[key] for key in inherited if key in os.environ}
        self.env.update(CGO_ENABLED="1", GOENV="off", GOWORK="off", GOTOOLCHAIN="local",
                        TMPDIR=str(scratch), GOFLAGS=f"-p={go_parallel} -mod=readonly",
                        GIT_TERMINAL_PROMPT="0", GOPROXY="https://proxy.golang.org,direct",
                        GOSUMDB="sum.golang.org")
        self.commands = {}

    def run(self, name, command, timeout=300, suffix="log"):
        file = self.out / f"{name}.{suffix}"
        started = time.monotonic()
        print(name, *command, flush=True)
        with file.open("wb") as output, (self.out / f"{name}.stderr").open("wb") as err:
            with subprocess.Popen(command, env=self.env, stdout=output, stderr=err,
                                  start_new_session=True) as process:
                try:
                    exit_code = process.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
                    exit_code = "timeout"
        self.commands[name] = {"command": [str(arg) for arg in command], "timeout": timeout,
                               "exit": exit_code, "elapsed_seconds": round(time.monotonic() - started, 3)}
        require(exit_code == 0, f"{name} exited with {exit_code}, see {file.name} and stderr")
        return file

    def go(self, name, *args, **kwargs):
        return self.run(name, ["go", *args], **kwargs)


def module_state(run, arm, versions, sources, pins):
    original = json.loads(run.go("checked-in-modfile", "mod", "edit", "-json").read_text())
    require(original["Module"]["Path"] == BENCH and not original.get("Replace"),
            "benchmark module has a checked-in replacement or differing module path")
    declared = {item["Path"]: item["Version"] for item in original["Require"]}
    repos = {ENGINE: sources["engine"], CLUSTER: sources["cluster"]}
    expected = {ENGINE: (versions["engine"], pins["engine"]),
                CLUSTER: (versions["cluster"], pins["cluster"])}
    replacements = {}
    if arm == "released":
        require(all(declared[path] == version and version_commit(repos[path], version) == sha
                    for path, (version, sha) in expected.items()), "released module versions or SHAs differ")
    else:
        replacements[ENGINE] = str(repos[ENGINE])
        if arm == "candidate-planned":
            replacements[CLUSTER] = str(repos[CLUSTER])
            expected[CLUSTER] = (declared[CLUSTER], pins["cluster"])
        else:
            expected[CLUSTER] = (declared[CLUSTER], version_commit(repos[CLUSTER], declared[CLUSTER]))
        # A filename in the repository is unnecessary. Go loads the temporary mod/sum pair.
        modfile = run.scratch / "candidate.mod"
        shutil.copyfile("go.mod", modfile)
        shutil.copyfile("go.sum", modfile.with_suffix(".sum"))
        run.go("candidate-replacements", "mod", "edit", *(f"-replace={k}={v}" for k, v in replacements.items()),
               str(modfile))
        run.env["GOFLAGS"] += f" '-modfile={modfile}'"
        run.env["GOFLAGS"] = run.env["GOFLAGS"].replace("-mod=readonly", "-mod=mod")

    raw = run.go("effective-modules", "list", "-m", "-json", ENGINE, CLUSTER).read_text()
    selected = objects(raw)
    resolved = {}
    for path, (version, sha) in expected.items():
        item = selected[path]
        replacement = replacements.get(path)
        checksum = ""
        if replacement:
            require(item.get("Replace", {}).get("Dir") == replacement
                    and git(repos[path], "rev-parse", "HEAD") == sha, f"wrong effective {path} checkout")
        else:
            require(not item.get("Replace") and item["Version"] == version, f"wrong effective {path} version")
            dl = json.loads(run.go(f"download-{repos[path].name}", "mod", "download", "-json",
                                   f"{path}@{version}").read_text())
            origin = dl.get("Origin", {})
            require(dl["Path"] == path and dl["Version"] == version and dl["Sum"].startswith("h1:")
                    and origin.get("Hash") == sha, f"wrong downloaded {path} identity")
            checksum = dl["Sum"]
        resolved[path] = {"version": item["Version"], "sha": sha, "replacement": replacement,
                          "sum": checksum}
    return resolved


def verify_binary(run, name, path, pins, modules):
    raw = run.go(f"{path.name}-build-info", "version", "-m", path).read_text()
    return check_binary(raw, f"{BENCH}/cmd/{name}", pins["bench"], modules)


def arm_tests(run, arm, request, sources, pins):
    outcomes = {}
    evidence = {"tests": outcomes, "commands": run.commands}
    try:
        modules = module_state(run, arm, request["module_versions"], sources, pins)
        evidence["modules"] = modules
        run.go("vet", "vet", "-trimpath", "./...", timeout=900)
        outcomes["vet"] = "pass"
        race = run.go("race", "test", "-json", "-trimpath", "-race", "-short", "-count=1",
                      "-timeout=10m", *RACE_PACKAGES, timeout=1200, suffix="jsonl")
        evidence["race_test_passes"] = test_events(race, [
            (f"{BENCH}/clusterbench/drivers/treedbcluster", "TestDrivers_SnapshotAndRejoin"),
        ])
        outcomes["race"] = "pass"
        sqlite = run.go("sqlite-tests", "test", "-json", "-trimpath", "-count=1", "-tags=sqlite_bench",
                        "./collections_comparators", suffix="jsonl")
        evidence["sqlite_test_passes"] = test_events(
            sqlite, [(f"{BENCH}/collections_comparators", name) for name in SQLITE_TESTS])
        run.go("sqlite-build", "test", "-c", "-trimpath", "-tags=sqlite_bench", "-o",
               run.scratch / "sqlite.test", "./collections_comparators")
        run.go("comparator-build", "build", "-trimpath", "-buildvcs=true", "-tags=lmdb", "-o",
               run.scratch / "unified-lmdb", "./cmd/unified_bench", timeout=900)
        lmdb = verify_binary(run, "unified_bench", run.scratch / "unified-lmdb", pins,
                             {ENGINE: modules[ENGINE]})
        require("github.com/bmatsuo/lmdb-go" in lmdb, "LMDB comparator is absent from the tagged binary")
        outcomes["comparator-build"] = "pass"

        binaries = run.scratch / "bin"
        binaries.mkdir()
        run.go("benchmark-builds", "build", "-trimpath", "-buildvcs=true", "-o", str(binaries) + "/",
               *(f"./cmd/{name}" for name in COMMANDS), timeout=900)
        for name in ("unified_bench", "treedb_cluster_bench"):
            dependencies = modules if name == "treedb_cluster_bench" else {ENGINE: modules[ENGINE]}
            verify_binary(run, name, binaries / name, pins, dependencies)
        outcomes["module-pins"] = "pass"

        flags = ["-suite=quicksilver", "-dbs=treedb", "-quicksilver-case=structured256",
                 f"-keys={KEYS}", f"-quicksilver-reads={READS}", f"-quicksilver-updates={UPDATES}",
                 "-quicksilver-duration=40ms", "-read-workers=1", "-max-wall=30s"]
        unified = [binaries / "unified_bench", *flags]
        workload = json.loads(run.run("unified", [*unified, "-keep"], timeout=45, suffix="json").read_text())
        data = unified_report(workload, run.scratch)
        reopened = json.loads(run.run("unified-reopen", [*unified, f"-quicksilver-verify-dir={data}"],
                                      timeout=45, suffix="json").read_text())
        unified_reopen(reopened, workload, data)

        cluster = run.out / "cluster.json"
        run.run("cluster", [binaries / "treedb_cluster_bench", f"-drivers={','.join(DRIVERS)}",
                            "-cells=B5", "-scale=smoke", "-fsync=true", f"-out-json={cluster}"],
                timeout=120)
        cluster_report(json.loads(cluster.read_text()))
        require(not git(Path.cwd(), "status", "--porcelain"), "qualification changed the benchmark checkout")
        outcomes["bounded-smoke"] = "pass"

        # Preserve module, build and workload diagnostics even if the full suite fails.
        evidence["full_tests"] = "fail"
        full = run.go("full-tests", "test", "-json", "-trimpath", "-count=1", "-timeout=12m",
                      "./...", timeout=1350, suffix="jsonl")
        evidence["full_test_passes"] = test_events(full)
        evidence["full_tests"] = "pass"
    except (ValueError, TypeError, OSError, KeyError, subprocess.SubprocessError) as exc:
        evidence["error"] = str(exc)
        print(f"{arm} failed: {exc}", file=sys.stderr)
    return evidence


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=["refs", "qualify"])
    cli.add_argument("--request", type=Path, required=True)
    cli.add_argument("--mode", choices=["candidate", "released"])
    cli.add_argument("--engine", type=Path)
    cli.add_argument("--cluster", type=Path)
    cli.add_argument("--scratch", type=Path)
    cli.add_argument("--out", type=Path)
    cli.add_argument("--go-parallel", type=int, default=2)
    args = cli.parse_args()
    request = input_json(args.request)
    pins = refs(request)
    workflow_identity(pins["bench"])
    if args.action == "refs":
        print(f"engine={pins['engine']}\ncluster={pins['cluster']}")
        return 0
    require(args.mode and args.engine and args.cluster and args.scratch and args.out,
            "qualification requires mode, source checkouts, scratch and evidence paths")
    require(1 <= args.go_parallel <= 16, "invalid Go parallelism")
    sources = {"engine": args.engine.resolve(), "cluster": args.cluster.resolve()}
    trusted_source(Path.cwd(), pins["bench"], checkout=False)
    # Resolve the engine contract from trusted main ancestry before executing it.
    for role, repo in sources.items():
        trusted_source(repo, pins[role], checkout=True)
    contract = runpy.run_path(str(sources["engine"] / ".github/release/a/contract.py"))
    policy, policy_digest = contract["read_policy"](sources["engine"] / ".github/release-policy.json")
    contract["check_request"](request, policy_digest)
    require(set(policy["slots"][SLOT]["tests"]) == TESTS, "unexpected bench-engine policy tests")

    args.scratch.mkdir()
    args.out.mkdir()
    arms = ["candidate-pinned", "candidate-planned"] if args.mode == "candidate" else ["released"]
    evidence = {"mode": args.mode, "bench_sha": pins["bench"], "bench_tree": git(Path.cwd(), "rev-parse", "HEAD^{tree}"),
                "arms": {}, "tests": {}}
    for arm in arms:
        run = Run(args.out / arm, (args.scratch / arm).resolve(), args.go_parallel)
        evidence["arms"][arm] = arm_tests(run, arm, request, sources, pins)
    evidence["tests"] = {name: ("pass" if all(arm["tests"].get(name) == "pass" for arm in evidence["arms"].values())
                                else "fail") for name in TESTS}
    evidence["passed"] = ("fail" not in evidence["tests"].values()
                          and all(arm.get("full_tests") == "pass" for arm in evidence["arms"].values()))
    write(args.out / "evidence.json", evidence)
    return not evidence["passed"]


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, KeyError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
