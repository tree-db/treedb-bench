"""Run a pinned Hindsight smoke test on two fresh private loopback databases."""
import argparse
import asyncio
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit

REVISION = "39803fb540f41e2ce3d6dde674acdf6329b504eb"
TOKEN = "saffron"
FACT = "Mira stores the saffron compass in the lighthouse."
QUERY = "Where does Mira store the saffron compass?"


def validate(dsn):
    parsed = urlsplit(dsn)
    if (parsed.scheme != "postgresql" or parsed.hostname != "127.0.0.1" or not parsed.port
            or parsed.query not in ("", "sslmode=disable") or not parsed.path.strip("/")):
        raise ValueError("require explicit local postgresql URL and port")
    return parsed.port


def vector(text):
    values = [0.] * 384
    for token in re.findall("[a-z]+", text.lower()):
        values[int.from_bytes(hashlib.sha256(token.encode()).digest()[:4], "big") % len(values)] += 1
    norm = math.sqrt(sum(x*x for x in values)) or 1
    return [x / norm for x in values]


def diagnostics(exc):
    chain = []
    while exc and len(chain) < 8:
        item = {"exception": type(exc).__name__}
        if isinstance(exc, ImportError) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]{0,127}", exc.name or ""):
            item["module"] = exc.name
        code = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
        if code and re.fullmatch("[A-Z0-9]{5}", str(code)):
            item["sqlstate"] = code
        if getattr(exc, "diag", None):
            # Record only a short server diagnostic. Do not report a driver's DSN or parameters.
            primary = exc.diag.message_primary or ""
            if not re.search(r"password|secret|://|dsn|@", primary, re.I):
                item["primary"] = primary[:250]
        chain.append(item)
        exc = exc.__cause__ or exc.__context__
    return chain


def checkpoint(path, state, stage):
    state["stage"] = stage
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(state))
    temp.replace(path)


def interrupted(result, exc):
    try:
        row = json.loads(result.read_text())
        if not isinstance(row, dict) or not isinstance(row.get("samples"), list):
            raise ValueError("invalid checkpoint")
    except (OSError, ValueError):
        row = {"stage": "setup", "samples": []}
    row.update(status="setup" if row.get("stage") in ("setup", "import") else "failed",
               exception=type(exc).__name__)
    return row


async def exercise(dsn, state, source, repetitions, out):
    import hindsight_api
    from hindsight_api import MemoryEngine, RequestContext
    from hindsight_api.engine.embeddings import Embeddings
    from hindsight_api.engine.cross_encoder import CrossEncoderModel
    from hindsight_api.engine.db.postgresql import PostgreSQLBackend
    from hindsight_api.engine.query_analyzer import DateparserQueryAnalyzer
    from hindsight_api.engine.task_backend import SyncTaskBackend

    if not Path(hindsight_api.__file__).resolve().is_relative_to(source):
        raise ValueError("unexpected Hindsight installation")

    class LocalVectors(Embeddings):
        dimension = 384
        provider_name = "fixture"

        async def initialize(self):
            pass

        async def encode(self, texts):
            return [vector(text) for text in texts]

    class LocalRanking(CrossEncoderModel):
        provider_name = "fixture"

        async def initialize(self):
            pass

        async def _predict(self, pairs):
            return [sum(x*y for x, y in zip(vector(q), vector(doc))) for q, doc in pairs]

    checkpoint(out, state, "migrate")
    PostgreSQLBackend().run_migrations(dsn)
    checkpoint(out, state, "initialize")
    engine = MemoryEngine(db_url=dsn, memory_llm_provider="mock", memory_llm_api_key="", memory_llm_model="mock",
                          embeddings=LocalVectors(), cross_encoder=LocalRanking(), query_analyzer=DateparserQueryAnalyzer(),
                          pool_min_size=1, pool_max_size=5, run_migrations=False, task_backend=SyncTaskBackend())
    await exercise_engine(engine, state, repetitions, out, RequestContext)


async def exercise_engine(engine, state, repetitions, out, request_context):
    try:
        await engine.initialize()
        ctx = request_context()
        for i in range(repetitions):
            bank = f"test-{i}"
            checkpoint(out, state, "retain")
            begin = time.perf_counter_ns()
            ids = await engine.retain_async(bank, FACT, request_context=ctx)
            retained = time.perf_counter_ns()
            if not ids:
                raise ValueError("no retained ids")
            checkpoint(out, state, "recall")
            recall_begin = time.perf_counter_ns()
            result = await engine.recall_async(bank, QUERY, request_context=ctx)
            end = time.perf_counter_ns()
            if not any(TOKEN in r.text.lower() and str(r.id) in {str(v) for v in ids} for r in result.results):
                raise ValueError("retained fact missing")
            state["samples"].append(dict(retain_ns=retained-begin, recall_ns=end-recall_begin))
        checkpoint(out, state, "close")
    except Exception as exc:
        # Cleanup can outlast the parent deadline. Persist the original failure first.
        state["causes"] = diagnostics(exc)
        checkpoint(out, state, state["stage"])
        raise
    finally:
        try:
            await engine.close()
        except Exception as exc:
            state["cleanup"] = diagnostics(exc)
            if state["stage"] == "close":
                raise
    state.update(status="passed", stage="verified")


def worker(args):
    dsn = os.environ["TEST_URL"]
    port = validate(dsn)

    def restrict(event, args):
        if event == "socket.connect" and args[1] != ("127.0.0.1", port):
            raise PermissionError("fixture permits only the private database")

    sys.addaudithook(restrict)
    state = dict(status="failed", stage="import", samples=[])
    checkpoint(args.out, state, "import")
    try:
        asyncio.run(exercise(dsn, state, args.source, args.reps, args.out))
    except Exception as exc:
        state["causes"] = diagnostics(exc)
        if state["stage"] == "import":
            state["status"] = "setup"
    checkpoint(args.out, state, state["stage"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine-sha", required=True)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.reps < 1 or not re.fullmatch("[a-f0-9]{40}", args.engine_sha) or args.out.exists():
        parser.error("expected positive reps, engine SHA and fresh output")

    def git(*argv):
        return subprocess.check_output(["git", "-C", args.source, *argv], text=True,
                                       stderr=subprocess.DEVNULL, timeout=30).strip()

    try:
        args.source = args.source.resolve(strict=True)
        if not args.out.parent.is_dir() or not args.source.is_dir():
            parser.error("expected source directory and existing output parent")
        if args.worker:
            validate(os.environ["TEST_URL"])
        else:
            if git("rev-parse", "HEAD") != REVISION or git("status", "--porcelain", "--untracked-files=all"):
                parser.error("use a clean pinned Hindsight checkout")
            controls = {name: os.environ[name+"_DSN"] for name in ("REFERENCE", "CANDIDATE")}
            if len(set(map(validate, controls.values()))) != 2:
                parser.error("require separate database servers")
    except (ValueError, KeyError, OSError, RuntimeError, subprocess.SubprocessError):
        parser.error("check the pinned source checkout, output path and private loopback database URLs")
    if args.worker:
        return worker(args)
    report = dict(hindsight=REVISION, engine=args.engine_sha, reps=args.reps, arms={})
    for name, url in controls.items():
        with tempfile.TemporaryDirectory() as temp:
            result = Path(temp) / "result.json"
            env = dict(PATH=os.environ["PATH"], HOME=temp, TEST_URL=url, LITELLM_LOCAL_MODEL_COST_MAP="True",
                       HINDSIGHT_API_LLM_PROVIDER="mock", HINDSIGHT_API_LLM_MODEL="mock",
                       HINDSIGHT_API_DATABASE_URL=url, HINDSIGHT_API_TEXT_SEARCH_EXTENSION="native",
                       OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1", PYTHONDONTWRITEBYTECODE="1")
            try:
                subprocess.run([sys.executable, "-B", Path(__file__).resolve(), "--worker",
                                "--out", result, "--source", args.source, "--engine-sha", args.engine_sha,
                                "--reps", str(args.reps)], cwd=temp, env=env, check=True,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=240)
                row = json.loads(result.read_text())
            except (subprocess.SubprocessError, OSError, ValueError) as exc:
                row = interrupted(result, exc)
            report["arms"][name] = row
    report["qualified"] = all(r["status"]=="passed" and len(r["samples"])==args.reps for r in report["arms"].values())
    with args.out.open("x") as dest:
        json.dump(report, dest, indent=2)
    return int(not report["qualified"])


if __name__ == "__main__":
    sys.exit(main())
