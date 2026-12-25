#!/usr/bin/env python3
"""
Unified Job Description Enrichment Engine (jd-v13, Zero-Fabrication).

Used by:
  - extract_live_jobs.py (inline enrichment during scraping)
  - enrich_jobs.py CLI (--db live_jobs.db / --csv live_jobs.csv)
  - scripts/backfill_neon_extraction.py

Zero fabricated defaults: unstated fields stay empty/NULL/unknown instead of
guessing "Bachelor's Degree or equivalent experience" or title seniority years.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import csv
import json
import logging
import math
import os
import sqlite3
import sys
from typing import Any, Dict, List

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
if CURRENT_DIR not in sys.path:
    sys.path.insert(0, CURRENT_DIR)

from scrapers.job_extraction.engine import VERSION as EXTRACTION_VERSION, extract_job
from scrapers.job_extraction.company_industry import lookup_company_industry
from matching.jd_facts import extract_jd_facts


log = logging.getLogger(__name__)

ENRICHED_COLUMNS: list[tuple[str, str]] = [
    ("salary", "TEXT"),
    ("salary_min", "REAL"),
    ("salary_max", "REAL"),
    ("salary_currency", "TEXT"),
    ("salary_period", "TEXT"),
    ("skills", "TEXT"),
    ("skills_required", "TEXT"),
    ("skills_preferred", "TEXT"),
    ("work_mode", "TEXT"),
    ("experience", "TEXT"),
    ("experience_min", "REAL"),
    ("experience_max", "REAL"),
    ("education", "TEXT"),
    ("study_qualifications", "TEXT"),
    ("basic_qualifications", "TEXT"),
    ("preferred_qualifications", "TEXT"),
    ("key_responsibilities", "TEXT"),
    ("h1b_status", "TEXT"),
    ("visa_sponsorship_status", "TEXT"),
    ("citizenship_required", "INTEGER"),
    ("security_clearance", "TEXT"),
    ("clearance_evidence", "TEXT"),
    ("sponsorship_evidence", "TEXT"),
    ("reports_to", "TEXT"),
    ("reports_to_evidence", "TEXT"),
    ("industry", "TEXT"),
    ("industry_source", "TEXT"),
    ("industry_evidence", "TEXT"),
    ("certifications", "TEXT"),
    ("travel", "TEXT"),
    ("relocation_assistance", "INTEGER"),
    ("languages", "TEXT"),
    ("work_schedule", "TEXT"),
    ("extraction_version", "TEXT"),
    ("extraction_json", "TEXT"),
    ("is_enriched", "INTEGER DEFAULT 0"),
]


def _is_empty_field(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, float) and math.isnan(val):
        return True
    s = str(val).strip()
    return s == "" or s.lower() in ("nan", "none", "null")


def cap_plain_text(text: str, max_chars: int = 6000) -> str:
    """Keep head (About Us/role), middle (qualifications), and tail (sponsorship/pay)."""
    cleaned = (text or "").strip()
    if max_chars <= 0 or len(cleaned) <= max_chars:
        return cleaned
    head = int(max_chars * 0.42)
    tail = int(max_chars * 0.34)
    mid = max_chars - head - tail - 15
    if mid < 200:
        return cleaned[:head] + "\n...\n" + cleaned[-tail:]
    center = len(cleaned) // 2
    m_start = max(head, center - mid // 2)
    return cleaned[:head].rstrip() + "\n...\n" + cleaned[m_start:m_start + mid].strip() + "\n...\n" + cleaned[-tail:].lstrip()


def _normalize_work_mode(val: Any) -> str:
    s = str(val or "").strip()
    low = s.lower()
    if low in ("on-site", "on site", "in-office", "in office", "in-person", "in person", "onsite"):
        return "Onsite"
    if low in ("hybrid", "hybrid remote"):
        return "Hybrid"
    if low in ("remote", "fully remote", "wfh", "work from home"):
        return "Remote"
    return s


def _normalize_period(val: Any) -> str:
    low = str(val or "").lower().strip()
    if low in ("annual", "annually", "yearly", "yr", "per year"):
        return "year"
    if low in ("hourly", "hr", "per hour"):
        return "hour"
    if low in ("monthly", "mo", "per month"):
        return "month"
    if low in ("bi-weekly", "biweekly", "fortnightly"):
        return "biweekly"
    if low in ("semi-monthly", "semimonthly"):
        return "semimonthly"
    if low in ("weekly", "wk", "per week"):
        return "week"
    if low in ("daily", "per day"):
        return "day"
    return low


def _normalize_job_type(val: Any) -> str:
    low = str(val or "").lower().strip().replace("-", "_")
    low = " ".join(low.split()).replace(" ", "_")
    if low in ("full_time", "fulltime"):
        return "full_time"
    if low in ("part_time", "parttime"):
        return "part_time"
    if low in ("contract", "contractor", "freelance"):
        return "contract"
    if low in ("temporary", "temp", "seasonal"):
        return "temporary"
    if low in ("internship", "intern", "co_op"):
        return "internship"
    return str(val or "").strip()


_ENGAGEMENT_LABELS = {
    "permanent": "permanent",
    "permanent employee": "permanent",
    "permanent employment": "permanent",
    "fixed term": "fixed_term",
    "fixed term contract": "fixed_term",
    "fixed term employment": "fixed_term",
    "independent contractor": "independent_contractor",
    "self employed": "independent_contractor",
    "selfemployed": "independent_contractor",
    "freelancer": "independent_contractor",
    "freelance": "independent_contractor",
    "temporary": "temporary",
    "temporary employment": "temporary",
    "apprentice": "apprenticeship",
    "apprenticeship": "apprenticeship",
    "intern": "internship",
    "internship": "internship",
}


def _infer_engagement_type(val: Any) -> str:
    if not isinstance(val, str):
        return ""
    label = " ".join(val.strip().lower().replace("_", " ").replace("-", " ").split())
    for prefix in ("full time ", "part time "):
        if label.startswith(prefix):
            label = label[len(prefix):]
    for suffix in (" full time", " part time"):
        if label.endswith(suffix):
            label = label[:-len(suffix)]
    return _ENGAGEMENT_LABELS.get(label.strip(), "")


def enrich_record(
    raw: Dict[str, Any],
    *,
    company_industry_index: dict[str, dict[str, Any]] | None = None,
) -> Dict[str, Any]:
    """Enriches a single job record dict with zero fabrication and full provenance."""
    out = dict(raw)
    desc = str(raw.get("content") or raw.get("description") or raw.get("body") or "")
    title = str(raw.get("title") or raw.get("job_title") or "")
    location = str(raw.get("location") or "")
    company = str(raw.get("company_name") or raw.get("company") or "")
    platform = str(raw.get("platform") or raw.get("source_board") or "")

    # Truthful empty defaults (never fabricate education/experience/skills)
    for col, _ in ENRICHED_COLUMNS:
        if col in ("h1b_status", "visa_sponsorship_status"):
            out.setdefault(col, "unknown")
        elif col in ("salary_min", "salary_max", "experience_min", "experience_max", "citizenship_required", "relocation_assistance"):
            out.setdefault(col, None)
        elif col == "is_enriched":
            out[col] = 1
        elif col == "extraction_version":
            out[col] = EXTRACTION_VERSION
        else:
            out.setdefault(col, "")
    out.setdefault("employment_type", raw.get("job_type") or "")

    sidebar_work_mode = raw.get("work_mode") or raw.get("office") or ""
    sidebar_job_type = raw.get("employment_type") or raw.get("job_type") or ""
    sidebar_comp = raw.get("compensation")
    board_fields = dict(raw["structured_fields"]) if isinstance(raw.get("structured_fields"), dict) else {}
    for key, value in (("work_mode", sidebar_work_mode), ("job_type", sidebar_job_type)):
        if value:
            board_fields.setdefault(key, value)
    compact_ext: dict[str, Any] = {"version": EXTRACTION_VERSION}

    # 1. Main JD extraction engine (jd-v13)
    if desc or sidebar_comp or board_fields or any(raw.get(k) for k in ("salary", "baseSalary", "salaryRange")):
        try:
            eng = extract_job({
                "title": title,
                "location": location,
                "description": desc,
                "company": company,
                "source_board": platform,
                "work_mode": sidebar_work_mode,
                "job_type": sidebar_job_type,
                "compensation": sidebar_comp,
                "salary": raw.get("salary") or "",
                "structured_fields": board_fields,
                "baseSalary": raw.get("baseSalary"),
                "salaryRange": raw.get("salaryRange"),
            })
            if eng:
                out["salary"] = eng.get("salary") or ""
                out["salary_min"] = eng.get("salary_min")
                out["salary_max"] = eng.get("salary_max")
                out["salary_currency"] = eng.get("salary_currency") or ""
                out["salary_period"] = _normalize_period(eng.get("salary_period"))
                if eng.get("skills"):
                    out["skills"] = eng.get("skills") or ""
                if eng.get("skills_required"):
                    out["skills_required"] = ", ".join(eng.get("skills_required") or [])
                if eng.get("skills_preferred"):
                    out["skills_preferred"] = ", ".join(eng.get("skills_preferred") or [])
                if eng.get("work_mode"):
                    out["work_mode"] = _normalize_work_mode(eng.get("work_mode"))
                if eng.get("job_type"):
                    out["employment_type"] = _normalize_job_type(eng.get("job_type"))
                if eng.get("experience"):
                    out["experience"] = eng.get("experience") or ""
                if eng.get("experience_min") is not None:
                    out["experience_min"] = eng.get("experience_min")
                if eng.get("experience_max") is not None:
                    out["experience_max"] = eng.get("experience_max")
                edu = eng.get("education_requirements") or []
                if edu:
                    out["education"] = ", ".join(edu) if isinstance(edu, list) else str(edu)
                if eng.get("study_qualifications"):
                    out["study_qualifications"] = eng.get("study_qualifications") or ""
                if eng.get("basic_qualifications"):
                    out["basic_qualifications"] = eng.get("basic_qualifications") or ""
                if eng.get("preferred_qualifications"):
                    out["preferred_qualifications"] = eng.get("preferred_qualifications") or ""
                if eng.get("key_responsibilities"):
                    out["key_responsibilities"] = eng.get("key_responsibilities") or ""

                ext = eng.get("extraction") or {}
                if ext.get("certifications"):
                    out["certifications"] = ", ".join(ext["certifications"])
                    compact_ext["certifications"] = ext["certifications"]
                if ext.get("travel"):
                    out["travel"] = ext["travel"]
                    compact_ext["travel"] = ext["travel"]
                if ext.get("relocation_assistance") is not None:
                    out["relocation_assistance"] = 1 if ext["relocation_assistance"] else 0
                    compact_ext["relocation_assistance"] = ext["relocation_assistance"]
                if ext.get("languages"):
                    out["languages"] = ", ".join(ext["languages"])
                    compact_ext["languages"] = ext["languages"]
                if ext.get("work_schedule"):
                    out["work_schedule"] = ext["work_schedule"]
                    compact_ext["work_schedule"] = ext["work_schedule"]
                if ext.get("salary_status"):
                    compact_ext["salary_status"] = ext["salary_status"]
                if ext.get("work_mode"):
                    compact_ext["work_mode"] = {k: ext["work_mode"].get(k) for k in ("value", "status", "source") if ext["work_mode"].get(k) is not None}
                if ext.get("job_type"):
                    compact_ext["job_type"] = {k: ext["job_type"].get(k) for k in ("value", "status", "source") if ext["job_type"].get(k) is not None}
                if ext.get("model"):
                    compact_ext["model"] = ext["model"]
        except Exception:
            log.warning("extraction engine failed for %s", raw.get("job_id") or raw.get("id"), exc_info=True)

    # 2. No second salary parser: when the engine finds no pay, there is none. The legacy
    # parse_salary() read headcounts, founding years, "ISO 9001" and "401k" as salaries.

    # 3. No second work_mode parser: when engine.py returns conflict/not_stated,
    #    do not override it with loose description keywords ("distributed", "anywhere", "virtual").
    out["work_mode"] = _normalize_work_mode(out.get("work_mode"))
    raw_emp_label = raw.get("employment_type") or raw.get("job_type") or ""
    engagement = _infer_engagement_type(raw_emp_label)
    if engagement:
        compact_ext["engagement_type"] = engagement
    out["employment_type"] = _normalize_job_type(out.get("employment_type"))
    out["salary_period"] = _normalize_period(out.get("salary_period"))

    # 4. JD Facts: H-1B, Visa Sponsorship, Citizenship, Security Clearance, Industry, Reports To
    structured_ind = raw.get("industry") if not _is_empty_field(raw.get("industry")) else None
    if desc or structured_ind:
        try:
            facts = extract_jd_facts(desc, structured_industry=str(structured_ind) if structured_ind else None, include_industry=True)
            if facts:
                out["h1b_status"] = facts.h1b_status or "unknown"
                out["visa_sponsorship_status"] = facts.visa_sponsorship_status or "unknown"
                out["citizenship_required"] = None if facts.citizenship_required is None else (1 if facts.citizenship_required else 0)
                out["security_clearance"] = facts.security_clearance or ""
                out["clearance_evidence"] = facts.clearance_evidence or ""
                out["sponsorship_evidence"] = " | ".join(facts.sponsorship_evidence)
                out["reports_to"] = facts.reports_to or ""
                out["reports_to_evidence"] = facts.reports_to_evidence or ""
                if facts.industry:
                    out["industry"] = facts.industry
                    out["industry_source"] = facts.industry_source or "jd"
                    out["industry_evidence"] = facts.industry_evidence or ""
        except Exception:
            log.warning("JD facts failed for %s", raw.get("job_id") or raw.get("id"), exc_info=True)

    # 5. Company-level Industry Consensus fallback (never guesses from skills/customers)
    if _is_empty_field(out.get("industry")) and company_industry_index:
        hit = lookup_company_industry(company_industry_index, company)
        if hit:
            out["industry"] = hit["industry"]
            out["industry_source"] = "company_consensus"
            out["industry_evidence"] = hit["industry_evidence"]

    # Persist compact metadata JSON for zero-loss Neon sync
    for k in ("industry", "industry_source", "industry_evidence", "reports_to", "reports_to_evidence",
              "h1b_status", "visa_sponsorship_status", "security_clearance", "clearance_evidence", "sponsorship_evidence"):
        v = out.get(k)
        if v not in (None, "", "unknown"):
            compact_ext[k] = v
    if out.get("citizenship_required") is not None:
        compact_ext["citizenship_required"] = bool(out["citizenship_required"])
    out["extraction_json"] = json.dumps(compact_ext, ensure_ascii=False, separators=(",", ":"))
    out["extraction_version"] = EXTRACTION_VERSION
    return out


def sanitize_sqlite_value(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, bool):
        return int(val)
    if isinstance(val, int):
        if val > 9223372036854775807 or val < -9223372036854775808:
            return str(val)
        return val
    if isinstance(val, float):
        if math.isnan(val) or math.isinf(val):
            return None
        return val
    if isinstance(val, (str, bytes)):
        return val
    if isinstance(val, (list, tuple, set)):
        return ", ".join(str(x) for x in val if x is not None)
    if isinstance(val, dict):
        for k in ("name", "label", "text", "value", "title", "name_text", "addressLocality"):
            if k in val and val[k]:
                return str(val[k])
        try:
            return json.dumps(val, default=str)
        except Exception:
            return str(val)
    return str(val)


def _enrich_single_record_wrapper(raw: Dict[str, Any]) -> Dict[str, Any]:
    enr = enrich_record(raw)
    return {k: sanitize_sqlite_value(v) for k, v in enr.items()}


def ensure_sqlite_columns(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(live_jobs);")
    existing_cols = {r[1] for r in cur.fetchall()}
    for col_name, col_type in ENRICHED_COLUMNS:
        if col_name not in existing_cols:
            cur.execute(f"ALTER TABLE live_jobs ADD COLUMN {col_name} {col_type};")
    conn.commit()


def print_board_quality_report(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        return
    by_board: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_board[str(r.get("platform") or r.get("source_board") or "unknown").lower()].append(r)
    print(f"\n=== Per-Board Extraction Quality Audit ({EXTRACTION_VERSION}, Zero-Fabrication) ===")
    print(f"{'board':16s} {'n':>6s} {'sal%':>5s} {'exp%':>5s} {'edu%':>5s} {'wm%':>5s} {'jt%':>5s} {'sk%':>5s} {'h1b%':>5s} {'ind%':>5s} {'rep%':>5s} {'bq%':>5s} {'clr%':>5s}")
    for board, items in sorted(by_board.items(), key=lambda kv: -len(kv[1])):
        n = len(items)
        pct = lambda fn: sum(1 for x in items if fn(x)) * 100 / n
        print(
            f"{board:16s} {n:6,d} "
            f"{pct(lambda x: not _is_empty_field(x.get('salary')) or x.get('salary_min') is not None):5.1f} "
            f"{pct(lambda x: x.get('experience_min') is not None):5.1f} "
            f"{pct(lambda x: not _is_empty_field(x.get('education'))):5.1f} "
            f"{pct(lambda x: not _is_empty_field(x.get('work_mode'))):5.1f} "
            f"{pct(lambda x: not _is_empty_field(x.get('employment_type'))):5.1f} "
            f"{pct(lambda x: not _is_empty_field(x.get('skills'))):5.1f} "
            f"{pct(lambda x: str(x.get('h1b_status') or 'unknown') not in ('', 'unknown')):5.1f} "
            f"{pct(lambda x: not _is_empty_field(x.get('industry'))):5.1f} "
            f"{pct(lambda x: not _is_empty_field(x.get('reports_to'))):5.1f} "
            f"{pct(lambda x: not _is_empty_field(x.get('basic_qualifications'))):5.1f} "
            f"{pct(lambda x: not _is_empty_field(x.get('security_clearance'))):5.1f}"
        )


def enrich_csv_file(input_path: str, output_path: str) -> int:
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"CSV file not found: {input_path}")
    with open(input_path, "r", encoding="utf-8", errors="ignore") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        print(f"No rows found in {input_path}")
        return 0
    print(f"Enriching {len(rows):,} jobs from {input_path} ({EXTRACTION_VERSION})...")
    enriched_rows = [enrich_record(r) for r in rows]
    print_board_quality_report(enriched_rows)
    fieldnames = list(dict.fromkeys(k for r in enriched_rows for k in r.keys()))
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(enriched_rows)
    print(f"\nDone! Enriched dataset saved to: {output_path}")
    return len(enriched_rows)


def export_sqlite_to_csv(db_path: str, csv_path: str, include_content: bool = False):
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(live_jobs);")
    cols = [r[1] for r in cur.fetchall()]
    if not include_content and "content" in cols:
        cols = [c for c in cols if c != "content"]
    col_str = ", ".join(f'"{c}"' for c in cols)
    cur.execute(f"SELECT {col_str} FROM live_jobs ORDER BY posted_at DESC;")
    columns = [desc[0] for desc in cur.description]
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        while rows := cur.fetchmany(5000):
            writer.writerows(rows)
    count = cur.execute("SELECT COUNT(*) FROM live_jobs;").fetchone()[0]
    conn.close()
    print(f"Exported {count:,} enriched jobs to '{csv_path}' (include_content={include_content}).")


def enrich_sqlite_db(
    db_path: str,
    export_csv: str | None = None,
    include_content_in_csv: bool = False,
    workers: int | None = None,
    force: bool = False,
) -> int:
    import concurrent.futures

    if not os.path.exists(db_path):
        raise FileNotFoundError(f"Database not found: {db_path}")

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("PRAGMA synchronous = OFF;")
    cur.execute("PRAGMA journal_mode = MEMORY;")
    cur.execute("PRAGMA cache_size = -200000;")
    cur.execute("PRAGMA temp_store = MEMORY;")
    ensure_sqlite_columns(conn)
    cur.execute("CREATE INDEX IF NOT EXISTS idx_live_jobs_job_id ON live_jobs(job_id);")
    conn.commit()

    if not force:
        cur.execute(
            """
            SELECT * FROM live_jobs
            WHERE (is_enriched IS NULL OR is_enriched = 0)
               OR (extraction_version IS NULL OR extraction_version != ?)
               OR (content IS NOT NULL AND length(content) > 30 AND (salary IS NULL OR salary = ''))
            """,
            (EXTRACTION_VERSION,),
        )
    else:
        cur.execute("SELECT * FROM live_jobs;")

    jobs = [dict(r) for r in cur.fetchall()]
    total = len(jobs)
    if total == 0:
        total_in_db = cur.execute("SELECT COUNT(*) FROM live_jobs;").fetchone()[0]
        print(f"All {total_in_db:,} jobs in {db_path} are already enriched at {EXTRACTION_VERSION}!")
        if export_csv:
            export_sqlite_to_csv(db_path, export_csv, include_content=include_content_in_csv)
        conn.close()
        return 0

    workers = workers or min(os.cpu_count() or 4, 16)
    print(f"Enriching {total:,} jobs in {db_path} ({EXTRACTION_VERSION}, workers={workers}, force={force})...")

    update_cols = [c for c, _ in ENRICHED_COLUMNS] + ["employment_type"]
    set_sql = ", ".join(f"{c} = :{c}" for c in update_cols)
    update_sql = f"UPDATE live_jobs SET {set_sql} WHERE job_id = :job_id;"

    all_results: list[dict[str, Any]] = []
    batch_size = 2000
    try:
        with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as executor:
            for i in range(0, total, batch_size):
                chunk = jobs[i:i + batch_size]
                chunk_results = list(executor.map(_enrich_single_record_wrapper, chunk, chunksize=100))
                cur.executemany(update_sql, chunk_results)
                conn.commit()
                all_results.extend(chunk_results)
                print(f"[{len(all_results):,}/{total:,}] Enriched", flush=True)
    except Exception as exc:
        print(f"Parallel executor notice ({exc}), falling back to single-threaded batching...")
        batch = []
        for idx, j in enumerate(jobs, 1):
            clean = _enrich_single_record_wrapper(j)
            batch.append(clean)
            all_results.append(clean)
            if len(batch) >= 500 or idx == total:
                cur.executemany(update_sql, batch)
                conn.commit()
                batch.clear()
                print(f"[{idx:,}/{total:,}] Enriched", flush=True)

    conn.commit()
    conn.close()
    print_board_quality_report(all_results)
    if export_csv:
        export_sqlite_to_csv(db_path, export_csv, include_content=include_content_in_csv)
    return total


def main():
    parser = argparse.ArgumentParser(description=f"Unified JD Enrichment Engine ({EXTRACTION_VERSION})")
    parser.add_argument("--csv", help="Input CSV file to enrich")
    parser.add_argument("--output", help="Output enriched CSV path")
    parser.add_argument("--db", help="SQLite database to enrich in-place")
    parser.add_argument("--export-csv", help="Optional CSV export path")
    parser.add_argument("--include-content", action="store_true", help="Include descriptions in exported CSV")
    parser.add_argument("--workers", type=int, default=None, help="Parallel worker processes")
    parser.add_argument("--force", action="store_true", help="Re-enrich even if already at current version")
    args = parser.parse_args()
    if args.db:
        enrich_sqlite_db(args.db, export_csv=args.export_csv, include_content_in_csv=args.include_content, workers=args.workers, force=args.force)
    elif args.csv:
        enrich_csv_file(args.csv, args.output or args.csv.replace(".csv", "_enriched.csv"))
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
