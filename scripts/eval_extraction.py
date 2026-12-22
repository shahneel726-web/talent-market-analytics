#!/usr/bin/env python3
"""Gold evaluation harness for extraction quality (Precision / Recall / F1 + SLO gates).

Usage:
  python scripts/eval_extraction.py --gold fixtures/gold_300.jsonl
  python scripts/eval_extraction.py --build-sample --out fixtures/gold_300.jsonl
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from enrich_jobs import enrich_record

SLO_MIN_PRECISION = {
    "h1b_status": 0.95,
    "visa_sponsorship_status": 0.95,
    "security_clearance": 0.95,
    "reports_to": 0.93,
    "industry": 0.92,
    "work_mode": 0.93,
    "job_type": 0.93,
}


def _norm(val) -> str:
    if val is None:
        return ""
    s = str(val).strip().lower()
    return "" if s in ("unknown", "not_stated", "none", "null") else s


def score_dataset(rows: list[dict], fields: list[str]) -> tuple[dict, bool]:
    metrics = {}
    ok = True
    for field in fields:
        tp = fp = fn = 0
        fps = []
        fns = []
        for row in rows:
            expected = _norm((row.get("expected") or {}).get(field))
            pred_raw = row.get("_pred", {}).get(field)
            if pred_raw is None and field == "job_type":
                pred_raw = row.get("_pred", {}).get("employment_type")
            pred = _norm(pred_raw)
            if expected and pred:
                if field == "reports_to":
                    match = (expected in pred or pred in expected)
                else:
                    match = (expected == pred)
                if match:
                    tp += 1
                else:
                    fp += 1
                    fn += 1
                    if len(fps) < 5:
                        fps.append((row.get("id"), expected, pred))
            elif pred and not expected:
                fp += 1
                if len(fps) < 5:
                    fps.append((row.get("id"), "<empty>", pred))
            elif expected and not pred:
                fn += 1
                if len(fns) < 5:
                    fns.append((row.get("id"), expected, "<empty>"))
        prec = tp / (tp + fp) if (tp + fp) else 1.0
        rec = tp / (tp + fn) if (tp + fn) else 1.0
        f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else 0.0
        metrics[field] = {"tp": tp, "fp": fp, "fn": fn, "precision": prec, "recall": rec, "f1": f1, "sample_fp": fps, "sample_fn": fns}
        min_p = SLO_MIN_PRECISION.get(field)
        if min_p and (tp + fp) > 0 and prec < min_p:
            ok = False
    return metrics, ok


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gold", required=True, help="Path to gold JSONL file")
    parser.add_argument("--enforce-slo", action="store_true", help="Exit non-zero if any precision SLO fails")
    args = parser.parse_args()

    gold_path = Path(args.gold)
    rows = [json.loads(line) for line in gold_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    for row in rows:
        row["_pred"] = enrich_record(row.get("input") or {})

    fields = sorted({k for r in rows for k in (r.get("expected") or {}).keys()})
    metrics, ok = score_dataset(rows, fields)
    print(f"\n=== Gold Extraction Eval (N={len(rows)}) ===")
    print(f"{'field':26s} {'tp':>4s} {'fp':>4s} {'fn':>4s} {'prec':>7s} {'rec':>7s} {'f1':>7s}")
    for f, m in metrics.items():
        print(f"{f:26s} {m['tp']:4d} {m['fp']:4d} {m['fn']:4d} {m['precision']*100:6.1f}% {m['recall']*100:6.1f}% {m['f1']*100:6.1f}%")
    for f, m in metrics.items():
        if m["sample_fp"]:
            print(f"  FP [{f}]: {m['sample_fp']}")
        if m["sample_fn"]:
            print(f"  FN [{f}]: {m['sample_fn']}")
    return 0 if (ok or not args.enforce_slo) else 1


if __name__ == "__main__":
    raise SystemExit(main())
