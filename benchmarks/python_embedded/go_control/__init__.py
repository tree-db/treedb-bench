"""Go-native ClickBench control wrapper (Stage 4C) for Python overhead isolation."""

from __future__ import annotations

from .run_control import (
    GO_PROFILE_MAP,
    build_clickbench_command,
    build_control_env,
    map_go_profile,
    normalize_control_report,
    run_go_control,
)

__all__ = [
    "GO_PROFILE_MAP",
    "build_clickbench_command",
    "build_control_env",
    "map_go_profile",
    "normalize_control_report",
    "run_go_control",
]
