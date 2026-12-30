# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""SLO suite: open-loop latency objectives (statistical: 3 runs, at least 2 must pass; each run redeploys)."""

from __future__ import annotations

from _common import judge_slo, run_load


def wl_a(ctx):
    """REQ-F1-SLO-001: WL-F1-A at rate_A; GET and PUT p99 each within p99_A_ms; only OK/NOT_FOUND."""
    th = float(ctx.cal["p99_A_ms"])
    summary = run_load(ctx, "WL-F1-A", float(ctx.cal["rate_A"]), {"GET": th, "PUT": th},
                       window=float(ctx.cal["window_s"]))
    judge_slo(ctx, summary, ["GET", "PUT"], {"OK", "NOT_FOUND"}, "WL-F1-A")


def wl_e(ctx):
    """REQ-F1-SLO-002 (SHOULD): WL-F1-E at rate_E; SCAN p99 within p99_E_ms."""
    th = float(ctx.cal["p99_E_ms"])
    summary = run_load(ctx, "WL-F1-E", float(ctx.cal["rate_E"]), {"SCAN": th, "PUT": th},
                       window=float(ctx.cal["window_s"]))
    judge_slo(ctx, summary, ["SCAN"], {"OK"}, "WL-F1-E")
