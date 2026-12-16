"""Run the pinned PostgreSQL regression schedule serially via psql."""
from collections import Counter
import difflib
import os
from pathlib import Path
import re
import signal
import subprocess
import sys


def execute(root, target, port, seconds, pid, client="psql"):
    (root / "results").mkdir(exist_ok=True)  # upstream psql uses :abs_builddir/results
    schedule = (root / "parallel_schedule").read_text().splitlines()
    names = [name for row in schedule if row.startswith("test:") for name in row.split()[1:]]
    if not names or len(names) != len(set(names)):
        raise ValueError("empty or duplicate schedule")
    args = [client, "-X", "-a", "-q", "-w"]
    for key, value in (("abs_srcdir", root), ("abs_builddir", root), ("libdir", root),
                       ("dlsuffix", ".so"), ("regresslib", root / "regress.so")):
        args.extend(["-v", f"{key}={value}"])
    args.append(f"host=127.0.0.1 port={port} dbname=treedb user=postgres sslmode=disable")
    failures, raw, results = [], [], []
    missing = passed = sets = panics = 0
    env = dict(PATH=os.environ["PATH"], LC_ALL="C", HOME=str(root), PGCONNECT_TIMEOUT="5")
    for name in names:
        src, expected = root / "sql" / (name + ".sql"), root / "expected" / (name + ".out")
        if not src.is_file() or not expected.is_file():
            failures.append(f"{name} missing input or expectation")
            missing += 1
            continue
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            failures.append(f"{name} server exited")
            panics += 1
            break
        with src.open("rb") as inp, (target / (name + ".out")).open("wb") as out:
            with subprocess.Popen(args, stdin=inp, stdout=out, stderr=subprocess.STDOUT,
                                  cwd=root, env=env, start_new_session=True) as proc:
                try:
                    code = proc.wait(timeout=seconds)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
                    code = 124
                except BaseException:
                    if proc.poll() is None:
                        os.killpg(proc.pid, signal.SIGKILL)
                    raise
        actual = (target / (name + ".out")).read_bytes()
        want = expected.read_bytes()
        if code:
            failures.append(f"{name} psql exit {code}")
        exact = actual == want and not code
        passed += int(exact)
        results.append(f"{name}\t{code}\t{int(exact)}")
        if not exact:
            diff = difflib.diff_bytes(difflib.unified_diff, want.splitlines(True),
                                      actual.splitlines(True), b"expected", b"actual")
            with (target / (name + ".diff")).open("wb") as f:
                f.writelines(diff)
        for line in actual.decode(errors="replace").splitlines():
            if re.fullmatch(r"\(\d+ rows?\)", line):
                sets += 1
            if line.startswith("ERROR:"):
                raw.append(line.removeprefix("ERROR:").strip())
    log = (target / "server.log").read_text(errors="replace")
    panics = max(panics, len(re.findall(r"(?im)^.*?(?:\bpanic:|panicked|fatal error:|panic recovered)", log)))
    counts = Counter(re.sub(r"\d+", "N", re.sub(r'"[^"]*"', '"X"', s)) for s in raw)
    (target / "raw_errors.txt").write_text("".join(f"{s}\n" for s in raw))
    (target / "all_errors.txt").write_text("".join(f"{n} {s}\n" for s, n in counts.most_common()))
    (target / "failures.txt").write_text("".join(f"{s}\n" for s in failures))
    (target / "results.tsv").write_text("test\tpsql_exit\texact\n" + "\n".join(results) + "\n")
    (target / "counts").write_text(f"{len(names)} {missing} {passed} {sets} {len(raw)} {panics}\n")


def interrupted(signum, frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    execute(Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]))
