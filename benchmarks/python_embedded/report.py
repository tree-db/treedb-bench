"""Markdown and ``site_payload.json`` report generator for python_embedded runs."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import shlex
import sys
from pathlib import Path
from typing import Any, Mapping, Sequence

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from queries import SPOTLIGHT_QUERY_IDS  # noqa: E402
from runner import validate_site_payload  # noqa: E402

CANONICAL_STAGES: tuple[tuple[str, str, str], ...] = (
    ("stage_1_load", "1", "Stage 1 — Parquet Load & On-Disk Size"),
    ("stage_2_compact", "2", "Stage 2 — Compaction / Checkpoint"),
    ("stage_3a_queries", "3A", "Stage 3A — Analytical Queries (ClickBench)"),
    ("stage_3b_extract", "3B", "Stage 3B — Projected Extract"),
    ("stage_4a_secondary", "4A", "Stage 4A — Secondary Configurations"),
    ("stage_4b_oltp", "4B", "Stage 4B — Mixed OLTP (hits_oltp)"),
    ("stage_4c_go_control", "4C", "Stage 4C — Go-Native Control (cmd/clickbench_treedb)"),
)

STAGE_KEY_TO_SHORT: dict[str, str] = {full: short for full, short, _ in CANONICAL_STAGES}

REQUIRED_REPORT_CAVEATS: tuple[str, ...] = (
    "Durability labels: strict_durable (WAL+fsync), relaxed_sync, disable_wal, and ephemeral (read-only Parquet scan) are reported explicitly per row.",
    "TSV vs Parquet (Stage 4C): cmd/clickbench_treedb is TSV-only, so Stage 4C always runs with -skip-load against the compacted Stage 2 DB directory (Stage 1 Parquet load is skipped_unsupported on go_control).",
    "Reopen mode (TreeDB C ABI): read_only=true is KV-only in TDB_CABI_V1, so TreeDB columnar reopen uses writable_v1 (recorded in metadata.adapter_reopen_mode).",
    "Stage 3B schema casting: treedb.dev v0.1.24 omits RowsColumnTypeDatabaseTypeName, so TreeDB Stage 3B casts fetchall() columns explicitly using the frozen ClickBench schema.",
    "OFFSET tie-sensitivity: queries using LIMIT ... OFFSET ... without full tie-breaking (Q08, Q09, Q17, Q23, Q38-Q41) may differ across engines when equal-count ties occur.",
    "Cache state: warm_only_no_root indicates Linux /proc/sys/vm/drop_caches was unavailable or denied without root.",
)


def _fmt_num(value: Any, suffix: str = "", digits: int = 4) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, (int, float)):
        if isinstance(value, float):
            return f"{value:.{digits}f}{suffix}"
        return f"{value}{suffix}"
    return str(value)


def _fmt_bytes(value: Any) -> str:
    if value is None:
        return "n/a"
    val = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if val < 1024.0 or unit == "TiB":
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{int(value)} B"


def load_run_artifacts(run_dir: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Load ``summary.json`` (if present) and the result JSON records for that run.

    When ``summary.json`` specifies ``result_files``, only those manifest files
    are loaded so stale files from unselected engines/stages are excluded.
    """
    summary_path = run_dir / "summary.json"
    summary: dict[str, Any] = {}
    if summary_path.exists():
        summary = json.loads(summary_path.read_text(encoding="utf-8"))

    results_dir = run_dir / "results"
    results: list[dict[str, Any]] = []
    manifest_files = summary.get("result_files")
    if isinstance(manifest_files, list):
        for name in manifest_files:
            path = results_dir / str(name)
            if not path.exists():
                raise FileNotFoundError(
                    f"Result file {name!r} listed in summary.json not found under {results_dir}"
                )
            results.append(json.loads(path.read_text(encoding="utf-8")))
        return summary, results

    if results_dir.exists():
        for path in sorted(results_dir.glob("*.json")):
            results.append(json.loads(path.read_text(encoding="utf-8")))
    return summary, results


def _group_by_stage(results: Sequence[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {full: [] for full, _, _ in CANONICAL_STAGES}
    for res in results:
        stage = str(res.get("stage") or "stage_3a_queries")
        grouped.setdefault(stage, []).append(dict(res))
    return grouped


def _collect_caveats(summary: Mapping[str, Any], results: Sequence[Mapping[str, Any]]) -> list[str]:
    out: list[str] = list(REQUIRED_REPORT_CAVEATS)
    seen = set(out)
    if summary.get("git_dirty"):
        note = "Run executed with --allow-dirty; artifact is ineligible for retained evidence."
        if note not in seen:
            out.append(note)
            seen.add(note)
    for warn in summary.get("parity_warnings", []):
        text = str(warn)
        if text not in seen:
            out.append(text)
            seen.add(text)
    for res in results:
        for cav in res.get("caveats", []):
            text = str(cav)
            if text not in seen:
                out.append(text)
                seen.add(text)
    return out


def _build_site_payload(
    summary: Mapping[str, Any],
    results: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    tier = str(summary.get("tier") or (results[0]["tier"] if results else "synthetic"))
    generated_at = str(
        summary.get("generated_at") or dt.datetime.now(dt.timezone.utc).isoformat()
    )
    repos = dict(summary.get("git_shas") or (results[0].get("git_shas") if results else {"treedb_bench": "0000000"}))
    hardware = dict(summary.get("hardware") or (results[0].get("hardware") if results else {}))
    grouped = _group_by_stage(results)

    parity_status = summary.get("parity_status")
    if parity_status is None:
        raw_ok = summary.get("parity_ok")
        parity_status = "passed" if raw_ok is True else ("failed" if raw_ok is False else "not_checked")
    parity_error = summary.get("parity_error")
    missing_coverage = list(summary.get("missing_coverage") or [])
    has_summary_eligibility = "retained_evidence_eligible" in summary
    run_eligible = (
        bool(summary.get("retained_evidence_eligible"))
        if has_summary_eligibility
        else (parity_status != "failed" and not bool(summary.get("git_dirty")))
    )

    stages_payload: dict[str, dict[str, Any]] = {}
    for full, short, _title in CANONICAL_STAGES:
        entries = grouped.get(full, [])
        engine_map: dict[str, Any] = {}
        for item in entries:
            rec = dict(item)
            if not run_eligible:
                meta = dict(rec.get("metadata") or {})
                meta["retained_evidence_eligible"] = False
                rec["metadata"] = meta
            eng = str(rec.get("engine", "unknown"))
            if full == "stage_4c_go_control" and eng == "treedb_go_control":
                src_eng = (rec.get("metadata") or {}).get("source_engine")
                if src_eng:
                    eng = f"{eng}:{src_eng}"
            engine_map[eng] = rec
        stages_payload[short] = engine_map

    payload: dict[str, Any] = {
        "schema_version": "treedb_python_embedded_site_payload/v1",
        "tier": tier,
        "generated_at": generated_at,
        "repos": repos,
        "hardware": hardware,
        "stages": stages_payload,
        "spotlight_queries": list(SPOTLIGHT_QUERY_IDS),
        "caveats": _collect_caveats(summary, results),
        "retained_evidence_eligible": run_eligible,
        "parity_status": str(parity_status),
        "parity_error": str(parity_error) if parity_error is not None else None,
        "missing_coverage": missing_coverage,
    }
    validate_site_payload(payload)
    return payload


def _render_stage_table(short: str, entries: Sequence[Mapping[str, Any]]) -> list[str]:
    if not entries:
        return ["_No results recorded for this stage in this run._", ""]

    if short == "1":
        lines = [
            "| Engine | Version | Durability | Cache | Status | Load (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |",
            "| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |",
        ]
        for r in entries:
            t = r.get("timings", {})
            lines.append(
                f"| `{r['engine']}` | `{r['engine_version']}` | `{r['durability_mode']}` | "
                f"`{r['cache_state']}` | `{r['status']}` | {_fmt_num(t.get('load_seconds'), 's')} | "
                f"{_fmt_bytes(r.get('disk_wal_excluded_bytes'))} | {_fmt_bytes(r.get('disk_total_bytes'))} | "
                f"{_fmt_bytes(r.get('peak_rss_bytes'))} |"
            )
        lines.append("")
        return lines

    if short == "2":
        lines = [
            "| Engine | Durability | Status | Compact (s) | Disk (WAL-excl) | Disk (Total) | Peak RSS |",
            "| --- | --- | --- | ---: | ---: | ---: | ---: |",
        ]
        for r in entries:
            t = r.get("timings", {})
            lines.append(
                f"| `{r['engine']}` | `{r['durability_mode']}` | `{r['status']}` | "
                f"{_fmt_num(t.get('compact_seconds'), 's')} | {_fmt_bytes(r.get('disk_wal_excluded_bytes'))} | "
                f"{_fmt_bytes(r.get('disk_total_bytes'))} | {_fmt_bytes(r.get('peak_rss_bytes'))} |"
            )
        lines.append("")
        return lines

    if short in ("3A", "4C"):
        lines = [
            "| Engine | Durability | Reopen | Cache | Status | Query Total (s) | Queries OK | Peak RSS |",
            "| --- | --- | --- | --- | --- | ---: | ---: | ---: |",
        ]
        for r in entries:
            t = r.get("timings", {})
            qlist = r.get("queries", [])
            ok_cnt = sum(1 for q in qlist if q.get("status") == "ok")
            meta = r.get("metadata") or {}
            reopen_label = str(meta.get("adapter_reopen_mode") or r.get("reopen_mode"))
            lines.append(
                f"| `{r['engine']}` | `{r['durability_mode']}` | `{reopen_label}` | "
                f"`{r['cache_state']}` | `{r['status']}` | {_fmt_num(t.get('query_total_seconds'), 's')} | "
                f"{ok_cnt}/{len(qlist)} | {_fmt_bytes(r.get('peak_rss_bytes'))} |"
            )
        lines.append("")
        return lines

    if short == "3B":
        lines = [
            "| Engine | Status | Extract (s) | Rows | Peak RSS | Notes |",
            "| --- | --- | ---: | ---: | ---: | --- |",
        ]
        for r in entries:
            t = r.get("timings", {})
            s3b = (r.get("metadata") or {}).get("stage_3b") or {}
            note = str(r.get("error") or s3b.get("extract_format") or s3b.get("schema_cast_source") or "")
            lines.append(
                f"| `{r['engine']}` | `{r['status']}` | {_fmt_num(t.get('extract_seconds'), 's')} | "
                f"{_fmt_num(s3b.get('row_count'))} | {_fmt_bytes(r.get('peak_rss_bytes'))} | {note} |"
            )
        lines.append("")
        return lines

    if short == "4B":
        lines = [
            "| Engine | Durability | Status | Lookup (s) | Insert (s) | Peak RSS | Notes |",
            "| --- | --- | --- | ---: | ---: | ---: | --- |",
        ]
        for r in entries:
            t = r.get("timings", {})
            note = str(r.get("error") or "")
            lines.append(
                f"| `{r['engine']}` | `{r['durability_mode']}` | `{r['status']}` | "
                f"{_fmt_num(t.get('oltp_lookup_seconds'), 's')} | {_fmt_num(t.get('oltp_insert_seconds'), 's')} | "
                f"{_fmt_bytes(r.get('peak_rss_bytes'))} | {note} |"
            )
        lines.append("")
        return lines

    if short == "4A":
        lines = [
            "| Engine | Durability | Cache | Status | Compact (s) | Query Total (s) | Queries OK | Peak RSS | Notes |",
            "| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- |",
        ]
        for r in entries:
            t = r.get("timings", {})
            qlist = r.get("queries", [])
            ok_cnt = sum(1 for q in qlist if q.get("status") == "ok")
            q_label = f"{ok_cnt}/{len(qlist)}" if qlist else "n/a"
            lines.append(
                f"| `{r['engine']}` | `{r['durability_mode']}` | `{r['cache_state']}` | "
                f"`{r['status']}` | {_fmt_num(t.get('compact_seconds'), 's')} | "
                f"{_fmt_num(t.get('query_total_seconds'), 's')} | {q_label} | "
                f"{_fmt_bytes(r.get('peak_rss_bytes'))} | {r.get('error') or ''} |"
            )
        lines.append("")
        return lines

    lines = [
        "| Engine | Status | Notes |",
        "| --- | --- | --- |",
    ]
    for r in entries:
        lines.append(f"| `{r['engine']}` | `{r['status']}` | {r.get('error') or ''} |")
    lines.append("")
    return lines


def render_report_md(
    summary: Mapping[str, Any],
    results: Sequence[Mapping[str, Any]],
    site_payload: Mapping[str, Any],
) -> str:
    """Render ``report.md`` covering Stages 1, 2, 3A, 3B, 4A, 4B, and 4C."""
    hw = site_payload.get("hardware") or {}
    repos = site_payload.get("repos") or {}
    grouped = _group_by_stage(results)
    eligible = summary.get("retained_evidence_eligible", False)

    parity_status = summary.get("parity_status")
    if parity_status is None:
        raw_ok = summary.get("parity_ok")
        parity_status = "passed" if raw_ok is True else ("failed" if raw_ok is False else "not_checked")
    parity_ok = summary.get("parity_ok")
    compared_queries = summary.get("compared_queries", 0)
    missing_coverage = summary.get("missing_coverage") or []

    lines: list[str] = [
        f"# TreeDB Embedded Python Benchmark Report (`{site_payload['tier']}`)",
        "",
        f"- **Generated:** `{site_payload['generated_at']}`",
        f"- **Tier:** `{site_payload['tier']}`",
        f"- **Retained evidence eligible:** `{eligible}`",
        f"- **Parity status:** `{parity_status}` (compared queries: `{compared_queries}`)",
        f"- **Parity OK:** `{parity_ok}`",
        f"- **Repos / SHAs:** " + ", ".join(f"`{k}={v}`" for k, v in repos.items()),
        f"- **Hardware:** `{hw.get('os', 'unknown')}/{hw.get('arch', 'unknown')}`, "
        f"`{hw.get('cpu_count', '?')}` CPUs (`{hw.get('cpu_model', 'unknown')}`), "
        f"RAM `{_fmt_bytes(hw.get('total_memory_bytes'))}`, "
        f"storage `{hw.get('storage_kind', 'unknown')}`, "
        f"swap `{_fmt_bytes(hw.get('swap_total_bytes'))}`, "
        f"Python `{hw.get('python_version', 'unknown')}`",
        "",
    ]
    if missing_coverage:
        lines.append(f"- **Parity missing coverage:** " + ", ".join(f"`{m}`" for m in missing_coverage))
        lines.append("")

    for full, short, title in CANONICAL_STAGES:
        lines.append(f"## {title}")
        lines.append("")
        lines.extend(_render_stage_table(short, grouped.get(full, [])))

    lines.append("## Caveats & Methodology Notes")
    lines.append("")
    for cav in site_payload.get("caveats", []):
        lines.append(f"- {cav}")
    lines.append("")

    recorded_cmd = summary.get("command")
    if isinstance(recorded_cmd, list) and recorded_cmd and all(isinstance(c, str) for c in recorded_cmd):
        runner_cmd_str = shlex.join(recorded_cmd)
        out_dir_arg = None
        for idx, tok in enumerate(recorded_cmd):
            if tok == "--out" and idx + 1 < len(recorded_cmd):
                out_dir_arg = recorded_cmd[idx + 1]
            elif tok.startswith("--out="):
                out_dir_arg = tok.split("=", 1)[1]
        rep_out = out_dir_arg or "./out_pybench"
        report_cmd_str = shlex.join(
            [recorded_cmd[0], "-E", "-s", "benchmarks/python_embedded/report.py", "--input", rep_out, "--out", rep_out]
        )
        lines.extend(
            [
                "## Reproduction Commands",
                "",
                "```sh",
                runner_cmd_str,
                "",
                report_cmd_str,
                "```",
                "",
            ]
        )
    else:
        tier = site_payload["tier"]
        engines = ",".join(summary.get("engines") or ["duckdb", "polars", "sqlite"])
        queries = summary.get("queries") or "spotlight"
        tries = summary.get("tries") or 3
        example_cmd = shlex.join(
            [
                "python3",
                "-E",
                "-s",
                "benchmarks/python_embedded/runner.py",
                "--tier",
                str(tier),
                "--engines",
                str(engines),
                "--stages",
                "1,2,3a,3b,4b",
                "--queries",
                str(queries),
                "--tries",
                str(tries),
                "--out",
                "./out_pybench",
            ]
        )
        example_rep = shlex.join(
            [
                "python3",
                "-E",
                "-s",
                "benchmarks/python_embedded/report.py",
                "--input",
                "./out_pybench",
                "--out",
                "./out_pybench",
            ]
        )
        lines.extend(
            [
                "## Reproduction Commands",
                "",
                "_Example only (no invocation command was recorded in `summary.json`):_",
                "",
                "```sh",
                example_cmd,
                "",
                example_rep,
                "```",
                "",
            ]
        )
    return "\n".join(lines)


def generate_reports(input_dir: Path, out_dir: Path) -> tuple[Path, Path]:
    """Generate ``report.md`` and ``site_payload.json`` from a runner output directory."""
    summary, results = load_run_artifacts(input_dir)
    if not results:
        raise ValueError(f"No result JSON files found under {input_dir / 'results'}")
    out_dir.mkdir(parents=True, exist_ok=True)
    site_payload = _build_site_payload(summary, results)
    report_md = render_report_md(summary, results, site_payload)

    report_path = out_dir / "report.md"
    payload_path = out_dir / "site_payload.json"
    report_path.write_text(report_md, encoding="utf-8")
    payload_path.write_text(json.dumps(site_payload, indent=2) + "\n", encoding="utf-8")
    return report_path, payload_path


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate report.md and site_payload.json from runner.py output."
    )
    parser.add_argument("--input", required=True, help="Runner output directory containing results/")
    parser.add_argument("--out", default=None, help="Output directory (defaults to --input)")
    args = parser.parse_args(list(argv) if argv is not None else None)

    in_dir = Path(args.input).resolve()
    out_dir = Path(args.out).resolve() if args.out else in_dir
    generate_reports(in_dir, out_dir)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
