#!/usr/bin/env python3
"""Safe, batched, dry-run-first Neon extraction backfill (jd-v10).

Capabilities:
  1. Rich-description shards (DB2-DB5): re-extract h1b_status, visa_sponsorship_status,
     security_clearance, citizenship_required, industry, reports_to, salary,
     experience, education, work_mode, job_type, basic/preferred qualifications,
     key_responsibilities, certifications, travel, relocation, languages, schedule.
  2. Build Company-Level Industry Consensus Index strictly from unambiguous explicit
     employer self-descriptions in DB2-DB5.
  3. Metadata-only shards (DB6-DB12):
     - Promote existing extraction->>'h1b_status' / 'visa_sponsorship_status' to top-level columns.
     - Propagate unambiguous company-consensus industry into extraction->>'industry'.
     - Clear exact-match fabricated education fallback strings from legacy enrich_jobs.py.
  4. Legacy junk cleanup on rich shards: salaries the old parse_salary() read from headcounts,
     founding years, "ISO 9001" or "401k", stray salary text such as "2", and experience years
     taken from "must be 18 years of age" are cleared when the current engine finds none.
  5. Hard storage guard: halts if any shard exceeds --max-bytes (default 820 MB).

Never prints credentials or full DB URLs.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import sys
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from enrich_jobs import enrich_record
from scrapers.job_extraction.jd_enricher import parse_salary
from scrapers.job_extraction.company_industry import build_company_industry_index, lookup_company_industry
from scrapers.job_extraction.engine import VERSION as EXTRACTION_VERSION

_DERIVED_KEYS = (
    "industry", "industry_source", "industry_evidence", "reports_to", "reports_to_evidence",
    "h1b_status", "visa_sponsorship_status", "security_clearance", "clearance_evidence", "sponsorship_evidence",
    "citizenship_required", "relocation_assistance", "education", "travel", "work_schedule",
    "certifications", "languages",
)

FABRICATED_EDU_STRINGS = (
    "Bachelor's Degree or equivalent experience",
    "Bachelor's Degree in related field",
    "Bachelor's Degree required; Master's preferred",
    "Master's Degree / PhD preferred",
)


def load_shard_urls() -> dict[str, str]:
    urls: dict[str, str] = {}
    for num in range(2, 13):
        v = (os.environ.get(f"JOBS_DATABASE_URL_{num}") or "").strip().strip('"').strip("'")
        if v.startswith("postgres") and "${" not in v and "HOST" not in v:
            urls[f"DB{num}"] = v
    env_file = ROOT.parent / "getworkin-ats" / ".env.local"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            m = re.match(r"^\s*(JOBS_DATABASE_URL_(?:[2-9]|1[0-2]))\s*=\s*(.+?)\s*$", line)
            if m:
                num = m.group(1).rsplit("_", 1)[1]
                v = m.group(2).strip().strip('"').strip("'")
                if f"DB{num}" not in urls and v.startswith("postgres") and "${" not in v and "HOST" not in v:
                    urls[f"DB{num}"] = v
    elif not urls:
        raise FileNotFoundError(f"Env file not found and no JOBS_DATABASE_URL_* env vars set: {env_file}")
    return urls


def host_label(url: str) -> str:
    return (urlparse(url).hostname or "unknown").split(".")[0]


def _status_or_none(val: str | None) -> str | None:
    s = str(val or "").strip().lower()
    return None if s in ("", "unknown", "not_stated", "unspecified") else s


def backfill_metadata_shard(conn, name: str, company_idx: dict, *, apply: bool, max_bytes: int) -> dict:
    db_bytes, total = conn.execute("SELECT pg_database_size(current_database()), COUNT(*) FROM public.jobs").fetchone()
    report = {"shard": name, "host": "", "mb": round(db_bytes / 1e6, 1), "total": total, "mode": "metadata"}

    h1b_promo = conn.execute("""
        SELECT COUNT(*) FROM public.jobs
        WHERE (h1b_status IS NULL OR lower(h1b_status) IN ('', 'unknown'))
          AND lower(coalesce(extraction->>'h1b_status', 'unknown')) NOT IN ('', 'unknown')
    """).fetchone()[0]
    visa_promo = conn.execute("""
        SELECT COUNT(*) FROM public.jobs
        WHERE (visa_sponsorship_status IS NULL OR lower(visa_sponsorship_status) IN ('', 'unknown'))
          AND lower(coalesce(extraction->>'visa_sponsorship_status', 'unknown')) NOT IN ('', 'unknown')
    """).fetchone()[0]
    fab_edu = conn.execute(
        "SELECT COUNT(*) FROM public.jobs WHERE extraction->>'education' = ANY(%s)",
        (list(FABRICATED_EDU_STRINGS),),
    ).fetchone()[0]

    ind_candidates = []
    if company_idx:
        rows = conn.execute("""
            SELECT id, company FROM public.jobs
            WHERE coalesce(trim(extraction->>'industry'), '') = ''
              AND company IS NOT NULL
        """).fetchall()
        for jid, comp in rows:
            hit = lookup_company_industry(company_idx, comp)
            if hit:
                ind_candidates.append((jid, hit["industry"], hit["industry_evidence"]))

    report.update(
        h1b_promote=h1b_promo,
        visa_promote=visa_promo,
        fabricated_edu_clear=fab_edu,
        industry_consensus_fill=len(ind_candidates),
    )
    if not apply:
        return report
    if db_bytes >= max_bytes:
        report["skipped"] = f"above max_bytes ({db_bytes/1e6:.1f} MB >= {max_bytes/1e6:.1f} MB)"
        return report

    with conn.cursor() as cur:
        if h1b_promo or visa_promo:
            cur.execute("""
                UPDATE public.jobs SET
                  h1b_status = CASE
                    WHEN (h1b_status IS NULL OR lower(h1b_status) IN ('', 'unknown'))
                         AND lower(coalesce(extraction->>'h1b_status', 'unknown')) NOT IN ('', 'unknown')
                    THEN lower(extraction->>'h1b_status')
                    ELSE h1b_status END,
                  visa_sponsorship_status = CASE
                    WHEN (visa_sponsorship_status IS NULL OR lower(visa_sponsorship_status) IN ('', 'unknown'))
                         AND lower(coalesce(extraction->>'visa_sponsorship_status', 'unknown')) NOT IN ('', 'unknown')
                    THEN lower(extraction->>'visa_sponsorship_status')
                    ELSE visa_sponsorship_status END
                WHERE ((h1b_status IS NULL OR lower(h1b_status) IN ('', 'unknown'))
                       AND lower(coalesce(extraction->>'h1b_status', 'unknown')) NOT IN ('', 'unknown'))
                   OR ((visa_sponsorship_status IS NULL OR lower(visa_sponsorship_status) IN ('', 'unknown'))
                       AND lower(coalesce(extraction->>'visa_sponsorship_status', 'unknown')) NOT IN ('', 'unknown'))
            """)
        if fab_edu:
            cur.execute(
                "UPDATE public.jobs SET extraction = extraction - 'education' WHERE extraction->>'education' = ANY(%s)",
                (list(FABRICATED_EDU_STRINGS),),
            )
        if ind_candidates:
            for i in range(0, len(ind_candidates), 1000):
                batch = ind_candidates[i:i + 1000]
                cur.executemany(
                    """
                    UPDATE public.jobs
                    SET extraction = coalesce(extraction, '{}'::jsonb) || jsonb_build_object(
                        'industry', %s::text,
                        'industry_source', 'company_consensus'::text,
                        'industry_evidence', %s::text
                    )
                    WHERE id = %s AND coalesce(trim(extraction->>'industry'), '') = ''
                    """,
                    [(ind, ev, jid) for jid, ind, ev in batch],
                )
    conn.commit()
    return report


def _same(a, b) -> bool:
    return a is not None and b is not None and abs(float(a) - float(b)) < 0.5


def _legacy_salary(desc: str, smin, smax) -> bool:
    """The stored pay is the old parse_salary() reading of this description (not a board field)."""
    if smin is None and smax is None:
        return False
    try:
        old = parse_salary(desc or "")
    except Exception:
        return False
    return (smin is None or _same(old.get("salary_min"), smin)) and (smax is None or _same(old.get("salary_max"), smax)) \
        and (old.get("salary_min") is not None or old.get("salary_max") is not None)


_PAY_STATED = re.compile(
    r"\b(?:salary|compensation|pay|wages?|hourly rate|OTE|earnings)\b[^.]{0,60}?(?:[$£€]\s?\d|\d{2,3}[,.]\d{3}|\d+(?:\.\d+)?\s?k\b)",
    re.I,
)


def _junk_salary_text(sal, smin, smax) -> bool:
    """Salary text with no amount in it ("2") and no numbers behind it."""
    text = str(sal or "").strip()
    return bool(text) and smin is None and smax is None and not re.search(r"[$£€₹¥]|\d{3}|\b\d+\s*k\b", text, re.I)


def _implausible_salary(smin, smax) -> bool:
    """No pay is 2 a period or 7e18 a year: corrupt values, whatever produced them."""
    values = [float(v) for v in (smin, smax) if v is not None]
    return bool(values) and (max(values) < 7 or max(values) > 5_000_000)


def _enrich_worker(item: tuple) -> tuple:
    (jid, board, title, comp, loc, desc, wm, jt, sal, smin, smax, scur, sper,
     exp, emin, emax, bq, pq, kr, sk_req, sk_pref, h1b, visa, ext) = item
    ext_dict = dict(ext) if isinstance(ext, dict) else {}
    # Extract from the description alone first: the stored salary may be a legacy guess, and the
    # engine treats a passed-in salary string as board data.
    raw = {
        "job_id": jid, "source_board": board or "", "job_title": title or "",
        "company": comp or "", "location": loc or "", "description": desc or "",
        "work_mode": wm or "", "employment_type": jt or "",
        "industry": ext_dict.get("industry") if ext_dict.get("industry_source") == "board" else None,
    }
    enr = enrich_record(raw)
    found_salary = enr.get("salary_min") is not None or enr.get("salary_max") is not None
    found_exp = enr.get("experience_min") is not None
    # When the description states pay next to a number the engine could not read, keep what is stored.
    enr["_clear_salary"] = not found_salary and (
        _implausible_salary(smin, smax) or _junk_salary_text(sal, smin, smax)
        or (_legacy_salary(desc, smin, smax) and not _PAY_STATED.search(desc or "")))
    # Experience years with no stored text behind them came from the old parser ("18 years of age").
    enr["_clear_experience"] = not found_exp and emin is not None and not str(exp or "").strip()
    return (item, enr)


def backfill_rich_shard(conn, name: str, company_obs: list[dict], company_idx: dict | None, *, apply: bool, batch_size: int, max_bytes: int, limit: int = 0, workers: int = 6, only_stale: bool = False) -> dict:
    from concurrent.futures import ProcessPoolExecutor
    from psycopg.types.json import Jsonb

    db_bytes, total = conn.execute("SELECT pg_database_size(current_database()), COUNT(*) FROM public.jobs").fetchone()
    stale_sql = " AND coalesce(extraction->>'version','') IS DISTINCT FROM %s" if only_stale else ""
    stale_args = (EXTRACTION_VERSION,) if only_stale else ()
    rich_cnt = conn.execute(
        f"SELECT COUNT(*) FROM public.jobs WHERE length(coalesce(description,'')) > 50{stale_sql}",
        stale_args,
    ).fetchone()[0]
    report = {"shard": name, "mb": round(db_bytes / 1e6, 1), "total": total, "rich_rows": rich_cnt, "mode": "rich", "only_stale": only_stale}
    if not apply and limit == 0:
        limit = 500  # fast representative dry-run sample per rich shard

    if apply and db_bytes >= max_bytes:
        report["skipped"] = f"above max_bytes ({db_bytes/1e6:.1f} MB >= {max_bytes/1e6:.1f} MB)"
        return report

    changed = Counter()
    updates = []
    scanned = 0
    last_id = ""
    fetch_batch = min(batch_size, limit) if limit > 0 else batch_size

    def flush():
        if not updates:
            return
        with conn.cursor() as uw:
            uw.executemany(
                """
                UPDATE public.jobs SET
                  h1b_status = %(h1b)s::text,
                  visa_sponsorship_status = %(visa)s::text,
                  work_mode = CASE WHEN coalesce(trim(work_mode),'') = '' AND %(wm)s::text IS NOT NULL THEN %(wm)s::text ELSE work_mode END,
                  job_type = CASE WHEN coalesce(trim(job_type),'') = '' AND %(jt)s::text IS NOT NULL THEN %(jt)s::text ELSE job_type END,
                  salary = CASE WHEN %(clear_sal)s THEN NULL
                                WHEN coalesce(trim(salary),'') = '' AND %(sal)s::text IS NOT NULL THEN %(sal)s::text ELSE salary END,
                  salary_min = CASE WHEN %(clear_sal)s THEN NULL
                                    WHEN salary_min IS NULL AND %(smin)s::real IS NOT NULL THEN %(smin)s::real ELSE salary_min END,
                  salary_max = CASE WHEN %(clear_sal)s THEN NULL
                                    WHEN salary_max IS NULL AND %(smax)s::real IS NOT NULL THEN %(smax)s::real ELSE salary_max END,
                  salary_currency = CASE WHEN %(clear_sal)s THEN NULL
                                         WHEN coalesce(trim(salary_currency),'') = '' AND %(scur)s::text IS NOT NULL THEN %(scur)s::text ELSE salary_currency END,
                  salary_period = CASE WHEN %(clear_sal)s THEN NULL
                                       WHEN coalesce(trim(salary_period),'') = '' AND %(sper)s::text IS NOT NULL THEN %(sper)s::text ELSE salary_period END,
                  experience = CASE WHEN %(clear_exp)s THEN NULL
                                    WHEN coalesce(trim(experience),'') = '' AND %(exp)s::text IS NOT NULL THEN %(exp)s::text ELSE experience END,
                  experience_min = CASE WHEN %(clear_exp)s THEN NULL
                                        WHEN experience_min IS NULL AND %(emin)s::real IS NOT NULL THEN %(emin)s::real ELSE experience_min END,
                  experience_max = CASE WHEN %(clear_exp)s THEN NULL
                                        WHEN experience_max IS NULL AND %(emax)s::real IS NOT NULL THEN %(emax)s::real ELSE experience_max END,
                  basic_qualifications = CASE WHEN coalesce(trim(basic_qualifications),'') = '' AND %(bq)s::text IS NOT NULL THEN %(bq)s::text ELSE basic_qualifications END,
                  preferred_qualifications = CASE WHEN coalesce(trim(preferred_qualifications),'') = '' AND %(pq)s::text IS NOT NULL THEN %(pq)s::text ELSE preferred_qualifications END,
                  key_responsibilities = CASE WHEN coalesce(trim(key_responsibilities),'') = '' AND %(kr)s::text IS NOT NULL THEN %(kr)s::text ELSE key_responsibilities END,
                  extraction = %(ext)s::jsonb,
                  updated_at = now()
                WHERE id = %(id)s::text
                """,
                updates,
            )
        conn.commit()
        updates.clear()

    executor = ProcessPoolExecutor(max_workers=workers) if workers > 1 else None
    try:
      while True:
        remaining = (limit - scanned) if limit > 0 else fetch_batch
        if remaining <= 0:
            break
        cur_lim = min(fetch_batch, remaining)
        rows = conn.execute(f"""
            SELECT id, source_board, job_title, company, location, description,
                   work_mode, job_type, salary, salary_min, salary_max, salary_currency, salary_period,
                   experience, experience_min, experience_max,
                   basic_qualifications, preferred_qualifications, key_responsibilities,
                   skills_required, skills_preferred,
                   h1b_status, visa_sponsorship_status, extraction
            FROM public.jobs
            WHERE length(coalesce(description,'')) > 50{stale_sql} AND id > %s
            ORDER BY id
            LIMIT %s
        """, (*stale_args, last_id, cur_lim)).fetchall()
        if not rows:
            break
        last_id = rows[-1][0]
        pairs = list(executor.map(_enrich_worker, rows, chunksize=50)) if executor else [_enrich_worker(r) for r in rows]
        for r, enr in pairs:
            scanned += 1
            (jid, board, title, comp, loc, desc, wm, jt, sal, smin, smax, scur, sper,
             exp, emin, emax, bq, pq, kr, sk_req, sk_pref, h1b, visa, ext) = r
            ext_dict = dict(ext) if isinstance(ext, dict) else {}
            if not enr.get("industry") and company_idx:
                hit = lookup_company_industry(company_idx, comp)
                if hit:
                    enr["industry"] = hit["industry"]
                    enr["industry_source"] = "company_consensus"
                    enr["industry_evidence"] = hit["industry_evidence"]

            new_h1b = _status_or_none(enr.get("h1b_status"))
            new_visa = _status_or_none(enr.get("visa_sponsorship_status"))
            if enr.get("industry") and enr.get("industry_source") == "jd":
                company_obs.append({
                    "company": comp or "",
                    "industry": enr["industry"],
                    "evidence": enr.get("industry_evidence") or "",
                    "job_id": jid,
                })

            new_ext = dict(ext_dict)
            # Facts re-derived from the description replace earlier runs' values, including ones the
            # current rules no longer find (a board-supplied industry is kept unless re-derived).
            keep_board_industry = ext_dict.get("industry_source") == "board"
            for stale in _DERIVED_KEYS:
                if keep_board_industry and stale in ("industry", "industry_source", "industry_evidence"):
                    continue
                new_ext.pop(stale, None)
            new_ext["version"] = EXTRACTION_VERSION
            for ek in ("industry", "industry_source", "industry_evidence", "reports_to", "reports_to_evidence",
                       "h1b_status", "visa_sponsorship_status",
                       "security_clearance", "clearance_evidence", "sponsorship_evidence",
                       "education", "travel", "work_schedule"):
                ev = enr.get(ek)
                if ev not in (None, "", "unknown"):
                    new_ext[ek] = ev
            if enr.get("citizenship_required") is not None:
                new_ext["citizenship_required"] = bool(enr["citizenship_required"])
            if enr.get("relocation_assistance") is not None:
                new_ext["relocation_assistance"] = bool(enr["relocation_assistance"])
            if enr.get("certifications"):
                new_ext["certifications"] = [x.strip() for x in enr["certifications"].split(",") if x.strip()]
            if enr.get("languages"):
                new_ext["languages"] = [x.strip() for x in enr["languages"].split(",") if x.strip()]

            # Track net gains
            if new_h1b and not _status_or_none(h1b): changed["h1b_added"] += 1
            if new_visa and not _status_or_none(visa): changed["visa_added"] += 1
            if enr.get("security_clearance") and not ext_dict.get("security_clearance"): changed["clearance_added"] += 1
            if enr.get("industry") and not ext_dict.get("industry"): changed["industry_added"] += 1
            if enr.get("reports_to") and not ext_dict.get("reports_to"): changed["reports_to_added"] += 1
            if not (bq or "").strip() and enr.get("basic_qualifications"): changed["bq_added"] += 1
            if not (pq or "").strip() and enr.get("preferred_qualifications"): changed["pq_added"] += 1
            if not (kr or "").strip() and enr.get("key_responsibilities"): changed["kr_added"] += 1
            if not (jt or "").strip() and enr.get("employment_type"): changed["job_type_added"] += 1
            if not (wm or "").strip() and enr.get("work_mode"): changed["work_mode_added"] += 1
            if smin is None and enr.get("salary_min") is not None: changed["salary_added"] += 1
            if emin is None and enr.get("experience_min") is not None: changed["exp_added"] += 1
            if enr.get("_clear_salary"): changed["legacy_salary_cleared"] += 1
            if enr.get("_clear_experience"): changed["legacy_experience_cleared"] += 1

            if apply:
                updates.append({
                    "id": jid, "h1b": new_h1b, "visa": new_visa,
                    "wm": enr.get("work_mode") or None, "jt": enr.get("employment_type") or None,
                    "clear_sal": bool(enr.get("_clear_salary")),
                    "sal": enr.get("salary") or None, "smin": enr.get("salary_min"), "smax": enr.get("salary_max"),
                    "scur": enr.get("salary_currency") or None, "sper": enr.get("salary_period") or None,
                    "clear_exp": bool(enr.get("_clear_experience")),
                    "exp": enr.get("experience") or None, "emin": enr.get("experience_min"), "emax": enr.get("experience_max"),
                    "bq": enr.get("basic_qualifications") or None, "pq": enr.get("preferred_qualifications") or None,
                    "kr": enr.get("key_responsibilities") or None,
                    "ext": Jsonb(new_ext),
                })
        if apply and len(updates) >= batch_size:
            flush()
            print(f"  [{name}] {scanned:,} / {rich_cnt:,} processed...", flush=True)
    finally:
      if executor:
          executor.shutdown(wait=True)
    if apply:
        flush()
    report["scanned"] = scanned
    report["gains"] = dict(changed)
    return report


def main() -> int:
    import psycopg

    parser = argparse.ArgumentParser()
    parser.add_argument("--shards", default="ALL", help="Comma-separated (e.g. DB2,DB3,DB6) or ALL")
    parser.add_argument("--apply", action="store_true", help="Write changes (default is dry-run)")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--only-stale", action="store_true", help="Only process rows not yet at current extraction version")
    parser.add_argument("--max-bytes", type=int, default=820_000_000)
    parser.add_argument("--limit", type=int, default=0, help="Row limit per rich shard (0 = all when --apply)")
    parser.add_argument("--save-company-index", default="", help="Optional JSON path to persist company industry index")
    parser.add_argument("--load-company-index", default="", help="Optional JSON path to reuse company industry index")
    args = parser.parse_args()

    urls = load_shard_urls()
    selected = list(urls.keys()) if args.shards.upper() == "ALL" else [s.strip().upper() for s in args.shards.split(",")]
    selected = [s for s in selected if s in urls]

    company_idx: dict = {}
    if args.load_company_index and Path(args.load_company_index).exists():
        company_idx = json.loads(Path(args.load_company_index).read_text())

    company_obs: list[dict] = []
    reports = []
    rich_shards = [s for s in selected if s in ("DB2", "DB3", "DB4", "DB5")]
    meta_shards = [s for s in selected if s not in ("DB2", "DB3", "DB4", "DB5")]

    for s in rich_shards:
        with psycopg.connect(urls[s], connect_timeout=15) as conn:
            rep = backfill_rich_shard(
                conn, s, company_obs, company_idx or None,
                apply=args.apply, batch_size=args.batch_size, max_bytes=args.max_bytes, limit=args.limit, workers=args.workers, only_stale=args.only_stale,
            )
            rep["host"] = host_label(urls[s])
            reports.append(rep)
            print(json.dumps(rep), flush=True)

    if company_obs and not company_idx:
        company_idx = build_company_industry_index(company_obs)
        print(f"Built company_industry_index: {len(company_idx):,} unambiguous companies", flush=True)
        if args.save_company_index:
            Path(args.save_company_index).write_text(json.dumps(company_idx, indent=2))

    # Second pass: apply company-consensus industry to metadata shards (and optionally save index)
    for s in meta_shards:
        with psycopg.connect(urls[s], connect_timeout=15) as conn:
            rep = backfill_metadata_shard(conn, s, company_idx, apply=args.apply, max_bytes=args.max_bytes)
            rep["host"] = host_label(urls[s])
            reports.append(rep)
            print(json.dumps(rep), flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
