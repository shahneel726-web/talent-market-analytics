#!/usr/bin/env python3
"""Publish a harvested SQLite dataset to the Getworkin Neon catalog.

The GitHub artifact remains the durable fallback.  Catalog cleanup is bounded to
inactive or old jobs and never touches user/application/hiring-post tables.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
import sqlite3
import uuid
from typing import Any, Iterable


PUBLIC_JOBS_COLUMNS = (
    "id", "job_title", "company", "description",
    "skills_required", "skills_preferred",
    "experience_min", "experience_max", "experience",
    "location", "country", "work_mode", "is_remote",
    "job_type", "role_category", "status",
    "salary", "salary_min", "salary_max", "salary_currency", "salary_period",
    "posted_at", "source_board",
    "basic_qualifications", "preferred_qualifications", "key_responsibilities",
    "h1b_status", "visa_sponsorship_status",
    "extraction", "job_url", "apply_url",
)

_PUBLIC_THIN = "(nullif(EXCLUDED.description, '') IS NULL AND nullif(jobs.description, '') IS NOT NULL)"
_PUBLIC_NON_UNKNOWN_H1B = "(EXCLUDED.h1b_status IS NOT NULL AND EXCLUDED.h1b_status NOT IN ('', 'unknown'))"
_PUBLIC_NON_UNKNOWN_VISA = "(EXCLUDED.visa_sponsorship_status IS NOT NULL AND EXCLUDED.visa_sponsorship_status NOT IN ('', 'unknown'))"

PUBLIC_JOBS_CONFLICT = f"""
ON CONFLICT (id) DO UPDATE SET
  job_title=EXCLUDED.job_title,
  company=EXCLUDED.company,
  location=EXCLUDED.location,
  country=EXCLUDED.country,
  source_board=EXCLUDED.source_board,
  role_category=coalesce(EXCLUDED.role_category, jobs.role_category),
  work_mode=CASE WHEN {_PUBLIC_THIN} THEN coalesce(nullif(EXCLUDED.work_mode, ''), jobs.work_mode) ELSE EXCLUDED.work_mode END,
  is_remote=CASE WHEN {_PUBLIC_THIN} THEN coalesce(EXCLUDED.is_remote, jobs.is_remote) ELSE EXCLUDED.is_remote END,
  job_type=CASE WHEN {_PUBLIC_THIN} THEN coalesce(nullif(EXCLUDED.job_type, ''), jobs.job_type) ELSE EXCLUDED.job_type END,
  posted_at=LEAST(jobs.posted_at, EXCLUDED.posted_at),
  description=CASE WHEN {_PUBLIC_THIN} THEN jobs.description
                   WHEN jobs.description IS DISTINCT FROM EXCLUDED.description THEN EXCLUDED.description
                   ELSE jobs.description END,
  extraction=CASE WHEN {_PUBLIC_THIN} THEN jobs.extraction
                  WHEN jobs.extraction IS DISTINCT FROM EXCLUDED.extraction THEN EXCLUDED.extraction
                  ELSE jobs.extraction END,
  skills_required=CASE WHEN {_PUBLIC_THIN} THEN jobs.skills_required ELSE EXCLUDED.skills_required END,
  skills_preferred=CASE WHEN {_PUBLIC_THIN} THEN jobs.skills_preferred ELSE EXCLUDED.skills_preferred END,
  experience_min=CASE WHEN {_PUBLIC_THIN} THEN jobs.experience_min ELSE EXCLUDED.experience_min END,
  experience_max=CASE WHEN {_PUBLIC_THIN} THEN jobs.experience_max ELSE EXCLUDED.experience_max END,
  experience=CASE WHEN {_PUBLIC_THIN} THEN jobs.experience ELSE EXCLUDED.experience END,
  salary=CASE WHEN {_PUBLIC_THIN} THEN jobs.salary ELSE EXCLUDED.salary END,
  salary_min=CASE WHEN {_PUBLIC_THIN} THEN jobs.salary_min ELSE EXCLUDED.salary_min END,
  salary_max=CASE WHEN {_PUBLIC_THIN} THEN jobs.salary_max ELSE EXCLUDED.salary_max END,
  salary_currency=CASE WHEN {_PUBLIC_THIN} THEN jobs.salary_currency ELSE EXCLUDED.salary_currency END,
  salary_period=CASE WHEN {_PUBLIC_THIN} THEN jobs.salary_period ELSE EXCLUDED.salary_period END,
  basic_qualifications=CASE WHEN {_PUBLIC_THIN} THEN jobs.basic_qualifications
                            WHEN nullif(EXCLUDED.basic_qualifications, '') IS NOT NULL AND jobs.basic_qualifications IS DISTINCT FROM EXCLUDED.basic_qualifications THEN EXCLUDED.basic_qualifications
                            ELSE jobs.basic_qualifications END,
  preferred_qualifications=CASE WHEN {_PUBLIC_THIN} THEN jobs.preferred_qualifications
                                WHEN nullif(EXCLUDED.preferred_qualifications, '') IS NOT NULL AND jobs.preferred_qualifications IS DISTINCT FROM EXCLUDED.preferred_qualifications THEN EXCLUDED.preferred_qualifications
                                ELSE jobs.preferred_qualifications END,
  key_responsibilities=CASE WHEN {_PUBLIC_THIN} THEN jobs.key_responsibilities
                            WHEN nullif(EXCLUDED.key_responsibilities, '') IS NOT NULL AND jobs.key_responsibilities IS DISTINCT FROM EXCLUDED.key_responsibilities THEN EXCLUDED.key_responsibilities
                            ELSE jobs.key_responsibilities END,
  h1b_status=CASE WHEN {_PUBLIC_NON_UNKNOWN_H1B} THEN EXCLUDED.h1b_status ELSE coalesce(jobs.h1b_status, EXCLUDED.h1b_status) END,
  visa_sponsorship_status=CASE WHEN {_PUBLIC_NON_UNKNOWN_VISA} THEN EXCLUDED.visa_sponsorship_status ELSE coalesce(jobs.visa_sponsorship_status, EXCLUDED.visa_sponsorship_status) END,
  job_url=EXCLUDED.job_url,
  apply_url=EXCLUDED.apply_url,
  status='active',
  updated_at=now(),
  last_seen_at=now()
"""

CATALOG_COLUMNS = (
    "catalog_key", "source_project", "source_job_id", "job_title", "company",
    "location", "country", "posted_at", "first_seen_at", "source_board",
    "job_type", "work_mode", "salary_min", "salary_max", "salary_currency",
    "salary_period", "industry", "h1b_status", "visa_sponsorship_status",
    "poster_name", "poster_title", "poster_profile_url", "poster_email",
    "job_url", "apply_url", "status", "canonical_identity", "content_hash",
    "source_updated_at",
)

DETAIL_COLUMNS = (
    "catalog_key", "description", "extraction", "skills_required",
    "skills_preferred", "experience_min", "experience_max",
    "basic_qualifications", "preferred_qualifications", "key_responsibilities",
    "raw_salary", "content_hash",
)

CATALOG_CONFLICT = """
ON CONFLICT (catalog_key) DO UPDATE SET
  job_title=EXCLUDED.job_title, company=EXCLUDED.company,
  location=EXCLUDED.location, country=EXCLUDED.country,
  posted_at=COALESCE(EXCLUDED.posted_at, job_catalog.posted_at),
  source_board=EXCLUDED.source_board, job_type=EXCLUDED.job_type,
  work_mode=EXCLUDED.work_mode, salary_min=EXCLUDED.salary_min,
  salary_max=EXCLUDED.salary_max, salary_currency=EXCLUDED.salary_currency,
  salary_period=EXCLUDED.salary_period, industry=EXCLUDED.industry,
  h1b_status=EXCLUDED.h1b_status,
  visa_sponsorship_status=EXCLUDED.visa_sponsorship_status,
  job_url=EXCLUDED.job_url, apply_url=EXCLUDED.apply_url, status='active',
  canonical_identity=EXCLUDED.canonical_identity,
  content_hash=EXCLUDED.content_hash,
  source_updated_at=EXCLUDED.source_updated_at, synced_at=now()
"""

DETAIL_CONFLICT = """
ON CONFLICT (catalog_key) DO UPDATE SET
  description=CASE WHEN EXCLUDED.description <> '' THEN EXCLUDED.description
                   ELSE job_details.description END,
  extraction=EXCLUDED.extraction,
  skills_required=EXCLUDED.skills_required,
  skills_preferred=EXCLUDED.skills_preferred,
  experience_min=EXCLUDED.experience_min,
  experience_max=EXCLUDED.experience_max,
  basic_qualifications=COALESCE(NULLIF(EXCLUDED.basic_qualifications, ''), job_details.basic_qualifications),
  preferred_qualifications=COALESCE(NULLIF(EXCLUDED.preferred_qualifications, ''), job_details.preferred_qualifications),
  key_responsibilities=COALESCE(NULLIF(EXCLUDED.key_responsibilities, ''), job_details.key_responsibilities),
  raw_salary=EXCLUDED.raw_salary,
  content_hash=EXCLUDED.content_hash, updated_at=now()
"""


def text(value: Any) -> str:
    return str(value or "").strip()


def number(value: Any) -> float | None:
    try:
        return float(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def timestamp(value: Any) -> str | None:
    value = text(value)
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).isoformat()
    except ValueError:
        return None


def string_list(value: Any) -> list[str]:
    if not value:
        return []
    if isinstance(value, list):
        return [text(item) for item in value if text(item)]
    raw = text(value)
    if raw.startswith("["):
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                return [text(item) for item in parsed if text(item)]
        except json.JSONDecodeError:
            pass
    return [part.strip() for part in raw.split(",") if part.strip()]


def stable_hash(payload: Any) -> str:
    return sha256(json.dumps(payload, sort_keys=True, default=str,
                             separators=(",", ":")).encode()).hexdigest()


def _build_extraction(row: dict[str, Any]) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    raw_json = row.get("extraction_json")
    if isinstance(raw_json, str) and raw_json.strip().startswith("{"):
        try:
            parsed = json.loads(raw_json)
            if isinstance(parsed, dict):
                merged.update(parsed)
        except json.JSONDecodeError:
            pass
    fields = {
        "version": text(row.get("extraction_version")) or merged.get("version") or None,
        "department": text(row.get("department")) or None,
        "office": text(row.get("office")) or None,
        "education": text(row.get("education")) or None,
        "industry": text(row.get("industry")) or None,
        "industry_source": text(row.get("industry_source")) or None,
        "industry_evidence": text(row.get("industry_evidence")) or None,
        "reports_to": text(row.get("reports_to")) or None,
        "reports_to_evidence": text(row.get("reports_to_evidence")) or None,
        "h1b_status": (text(row.get("h1b_status")) if text(row.get("h1b_status")) not in ("", "unknown") else None),
        "visa_sponsorship_status": (text(row.get("visa_sponsorship_status")) if text(row.get("visa_sponsorship_status")) not in ("", "unknown") else None),
        "security_clearance": text(row.get("security_clearance")) or None,
        "clearance_evidence": text(row.get("clearance_evidence")) or None,
        "sponsorship_evidence": text(row.get("sponsorship_evidence")) or None,
        "certifications": string_list(row.get("certifications")) or None,
        "travel": text(row.get("travel")) or None,
        "languages": string_list(row.get("languages")) or None,
        "work_schedule": text(row.get("work_schedule")) or None,
        "harvest_enriched": bool(row.get("is_enriched")),
    }
    if row.get("citizenship_required") is not None:
        fields["citizenship_required"] = bool(row.get("citizenship_required"))
    if row.get("relocation_assistance") is not None:
        fields["relocation_assistance"] = bool(row.get("relocation_assistance"))
    for k, v in fields.items():
        if v is not None:
            merged[k] = v
    return {k: v for k, v in merged.items() if v is not None and v != "" and v != []}


def _status_or_none(value: Any) -> str | None:
    s = text(value).lower()
    return None if s in ("", "unknown", "not_stated", "unspecified") else s


def transform(row: dict[str, Any], source: str) -> tuple[dict[str, Any], dict[str, Any]]:
    platform = text(row.get("platform")).lower() or "direct"
    raw_id = text(row.get("job_id"))
    source_id = f"{platform}:{raw_id}"
    key = f"{source}:{source_id}"
    title = text(row.get("title")) or "Untitled role"
    company = text(row.get("company_name") or row.get("company_slug"))
    location = text(row.get("location"))
    description = text(row.get("content"))
    required = string_list(row.get("skills_required") or row.get("skills"))
    preferred = string_list(row.get("skills_preferred"))
    extraction = _build_extraction(row)
    payload_hash = stable_hash({
        "title": title, "company": company, "location": location,
        "description": description, "apply_url": row.get("apply_url"),
        "posted_at": row.get("posted_at"), "extraction": extraction,
    })
    identity = stable_hash([company.lower(), title.lower(), location.lower(),
                            text(row.get("apply_url")).lower()])
    now = datetime.now(timezone.utc).isoformat()
    card = {
        "catalog_key": key,
        "source_project": source,
        "source_job_id": source_id,
        "job_title": title,
        "company": company,
        "location": location,
        "country": "United States" if row.get("is_us") else None,
        "posted_at": timestamp(row.get("posted_at")),
        "first_seen_at": timestamp(row.get("extracted_at")) or now,
        "source_board": platform,
        "job_type": text(row.get("employment_type")) or None,
        "work_mode": text(row.get("work_mode")) or None,
        "salary_min": number(row.get("salary_min")),
        "salary_max": number(row.get("salary_max")),
        "salary_currency": text(row.get("salary_currency")) or None,
        "salary_period": text(row.get("salary_period")) or None,
        "industry": text(row.get("industry")) or None,
        "h1b_status": text(row.get("h1b_status")) or "unknown",
        "visa_sponsorship_status": text(row.get("visa_sponsorship_status")) or "unknown",
        "poster_name": None, "poster_title": None,
        "poster_profile_url": None, "poster_email": None,
        "job_url": text(row.get("apply_url")) or None,
        "apply_url": text(row.get("apply_url")) or None,
        "status": "active",
        "canonical_identity": identity,
        "content_hash": payload_hash,
        "source_updated_at": timestamp(row.get("updated_at") or row.get("extracted_at")) or now,
    }
    detail = {
        "catalog_key": key, "description": description,
        "extraction": extraction, "skills_required": required,
        "skills_preferred": preferred,
        "experience_min": number(row.get("experience_min")),
        "experience_max": number(row.get("experience_max")),
        "basic_qualifications": text(row.get("basic_qualifications")) or None,
        "preferred_qualifications": text(row.get("preferred_qualifications")) or None,
        "key_responsibilities": text(row.get("key_responsibilities")) or None,
        "raw_salary": {"text": text(row.get("salary"))} if row.get("salary") else None,
        "content_hash": payload_hash,
    }
    return card, detail


def transform_public_job(row: dict[str, Any], source: str) -> dict[str, Any]:
    platform = text(row.get("platform")).lower() or "direct"
    raw_id = text(row.get("job_id"))
    source_id = f"{platform}:{raw_id}"
    key = f"{source}:{source_id}"
    work_mode = text(row.get("work_mode")) or None
    is_remote_raw = row.get("is_remote")
    is_remote = bool(is_remote_raw) if is_remote_raw not in (None, "") else (
        work_mode.lower() == "remote" if work_mode else False
    )
    required = string_list(row.get("skills_required") or row.get("skills"))
    preferred = string_list(row.get("skills_preferred"))
    extraction = _build_extraction(row)
    return {
        "id": key,
        "job_title": text(row.get("title")) or "Untitled role",
        "company": text(row.get("company_name") or row.get("company_slug")) or None,
        "description": text(row.get("content")),
        "skills_required": required,
        "skills_preferred": preferred,
        "experience_min": number(row.get("experience_min")),
        "experience_max": number(row.get("experience_max")),
        "experience": text(row.get("experience")) or None,
        "location": text(row.get("location")) or None,
        "country": "United States" if row.get("is_us") else (text(row.get("country")) or None),
        "work_mode": work_mode,
        "is_remote": is_remote,
        "job_type": text(row.get("employment_type")) or None,
        "role_category": text(row.get("department")) or None,
        "status": "active",
        "salary": text(row.get("salary")) or None,
        "salary_min": number(row.get("salary_min")),
        "salary_max": number(row.get("salary_max")),
        "salary_currency": text(row.get("salary_currency")) or None,
        "salary_period": text(row.get("salary_period")) or None,
        "posted_at": timestamp(row.get("posted_at")),
        "source_board": platform,
        "basic_qualifications": text(row.get("basic_qualifications")) or None,
        "preferred_qualifications": text(row.get("preferred_qualifications")) or None,
        "key_responsibilities": text(row.get("key_responsibilities")) or None,
        "h1b_status": _status_or_none(row.get("h1b_status")),
        "visa_sponsorship_status": _status_or_none(row.get("visa_sponsorship_status")),
        "extraction": extraction or None,
        "job_url": text(row.get("apply_url")) or None,
        "apply_url": text(row.get("apply_url")) or None,
    }


def bulk_upsert_public_jobs(connection, rows: Iterable[dict[str, Any]]) -> None:
    from psycopg.types.json import Jsonb

    values = list(rows)
    if not values:
        return
    placeholders = "(" + ",".join(["%s"] * len(PUBLIC_JOBS_COLUMNS)) + ",now())"
    statement = (
        f"INSERT INTO public.jobs ({', '.join(PUBLIC_JOBS_COLUMNS)}, last_seen_at) VALUES "
        + ",".join([placeholders] * len(values))
        + " "
        + PUBLIC_JOBS_CONFLICT
    )
    parameters: list[Any] = []
    json_fields = {"extraction", "skills_required", "skills_preferred"}
    for row in values:
        parameters.extend(
            Jsonb(row[col]) if col in json_fields and row[col] is not None else row[col]
            for col in PUBLIC_JOBS_COLUMNS
        )
    connection.execute(statement, parameters)


def bulk_upsert(connection, table: str, columns: tuple[str, ...],
                rows: Iterable[dict[str, Any]], conflict: str) -> None:
    from psycopg.types.json import Jsonb

    values = list(rows)
    if not values:
        return
    placeholders = "(" + ",".join(["%s"] * len(columns)) + ")"
    statement = (f"INSERT INTO public.{table} ({', '.join(columns)}) VALUES "
                 + ",".join([placeholders] * len(values)) + " " + conflict)
    parameters: list[Any] = []
    json_fields = {"extraction", "skills_required", "skills_preferred", "raw_salary"}
    for row in values:
        parameters.extend(Jsonb(row[col]) if col in json_fields and row[col] is not None
                          else row[col] for col in columns)
    connection.execute(statement, parameters)


def new_or_owned_cards(connection, cards: list[dict[str, Any]],
                       details: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """Skip jobs already represented by another source instead of duplicating cards."""
    identities = [card["canonical_identity"] for card in cards]
    keys = [card["catalog_key"] for card in cards]
    existing = connection.execute(
        "SELECT catalog_key, canonical_identity FROM public.job_catalog "
        "WHERE catalog_key = ANY(%s) OR canonical_identity = ANY(%s)",
        (keys, identities),
    ).fetchall()
    owned = {row["catalog_key"] for row in existing if row["catalog_key"] in keys}
    represented = {row["canonical_identity"] for row in existing
                   if row["catalog_key"] not in owned}
    keep_indexes = [index for index, card in enumerate(cards)
                    if card["catalog_key"] in owned
                    or card["canonical_identity"] not in represented]
    return ([cards[index] for index in keep_indexes],
            [details[index] for index in keep_indexes],
            len(cards) - len(keep_indexes))


def require_jobs_database(connection) -> None:
    private = connection.execute(
        """SELECT to_regnamespace('app_private') IS NOT NULL
            OR to_regclass('public.candidate_profiles') IS NOT NULL
            OR to_regclass('public.candidate_profile_drafts') IS NOT NULL
            OR to_regclass('public.user_job_recommendations') IS NOT NULL AS present"""
    ).fetchone()["present"]
    if private:
        raise RuntimeError("Neon sync requires a jobs-only database. The configured database contains user storage.")


def prune_public_jobs(connection, retention_days: int, max_rows: int) -> dict[str, int]:
    """Prune expired and old rows in the jobs-only database."""
    inactive = connection.execute(
        "DELETE FROM public.jobs WHERE lower(coalesce(status,'active')) "
        "IN ('expired','deleted','closed')"
    ).rowcount
    old = connection.execute(
        "DELETE FROM public.jobs WHERE coalesce(posted_at, last_seen_at, updated_at) < "
        "now() - make_interval(days => %s)",
        (retention_days,),
    ).rowcount
    overflow = 0
    if max_rows > 0:
        total = connection.execute("SELECT count(*) AS total FROM public.jobs").fetchone()["total"]
        excess = max(0, total - max_rows)
        if excess:
            overflow = connection.execute(
                "DELETE FROM public.jobs WHERE id IN ("
                "SELECT id FROM public.jobs "
                "ORDER BY coalesce(posted_at, last_seen_at, updated_at) ASC NULLS FIRST, id "
                "LIMIT %s)",
                (excess,),
            ).rowcount
    has_queue = connection.execute(
        "SELECT to_regclass('public.matching_job_queue') IS NOT NULL AS ok"
    ).fetchone()["ok"]
    if has_queue:
        connection.execute(
            "DELETE FROM public.matching_job_queue "
            "WHERE coalesce(updated_at, created_at) < now() - interval '7 days'"
        )
    connection.commit()
    return {"inactive": inactive, "older_than_retention": old, "overflow": overflow}


def prune(connection, retention_days: int, max_rows: int) -> dict[str, int]:
    """Reclaim reusable pages without touching posts, profiles, or applications."""
    inactive = connection.execute(
        "DELETE FROM public.job_catalog WHERE lower(coalesce(status,'active')) "
        "IN ('expired','deleted','closed') RETURNING 1"
    ).rowcount
    old = connection.execute(
        "DELETE FROM public.job_catalog WHERE "
        "coalesce(posted_at, first_seen_at, synced_at) < "
        "now() - make_interval(days => %s) RETURNING 1",
        (retention_days,),
    ).rowcount
    overflow = 0
    if max_rows > 0:
        total = connection.execute(
            "SELECT count(*) AS total FROM public.job_catalog"
        ).fetchone()["total"]
        excess = max(0, total - max_rows)
        if excess:
            overflow = connection.execute(
                "DELETE FROM public.job_catalog WHERE catalog_key IN ("
                "SELECT catalog_key FROM public.job_catalog "
                "ORDER BY coalesce(posted_at, first_seen_at, synced_at) ASC NULLS FIRST "
                "LIMIT %s) RETURNING 1", (excess,)
            ).rowcount
    connection.commit()
    return {"inactive": inactive, "older_than_retention": old, "overflow": overflow}


def prune_overflow(connection, max_rows: int) -> int:
    """Keep incremental inserts inside the row budget during a large harvest."""
    if max_rows <= 0:
        return 0
    total = connection.execute(
        "SELECT count(*) AS total FROM public.job_catalog"
    ).fetchone()["total"]
    excess = max(0, total - max_rows)
    if not excess:
        return 0
    removed = connection.execute(
        "DELETE FROM public.job_catalog WHERE catalog_key IN ("
        "SELECT catalog_key FROM public.job_catalog "
        "ORDER BY coalesce(posted_at, first_seen_at, synced_at) ASC NULLS FIRST "
        "LIMIT %s) RETURNING 1", (excess,)
    ).rowcount
    connection.commit()
    return removed


# Dedicated ATS storage projects. These labels are stable even if connection
# aliases or pooler hostnames change. The catalog is deliberately excluded.
ATS_PROJECTS = tuple(range(9, 16))
ATS_SOFT_BYTES = 850_000_000
ATS_HARD_BYTES = 950_000_000
ATS_MAX_ROWS = 200_000
INGEST_RUNS_SQL = """
CREATE TABLE IF NOT EXISTS public.ats_ingest_runs (
    run_id text PRIMARY KEY,
    project_number integer NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    planned_rows integer NOT NULL,
    new_rows integer NOT NULL,
    written_rows integer NOT NULL DEFAULT 0,
    status text NOT NULL CHECK (status IN ('running', 'complete', 'failed')),
    database_bytes bigint,
    active_recent_posted integer,
    active_recent_found integer
)
"""


def plan_shards(incoming_ids, owners, stats):
    """Preserve existing posting ownership; spread new rows within each budget."""
    assignments = {}
    remaining = {
        project: max(0, min(ATS_MAX_ROWS - row["rows"],
                            (ATS_SOFT_BYTES - row["bytes"]) // max(4096, (row["bytes"] - 10_000_000) // max(1, row["rows"]))))
        for project, row in stats.items()
    }
    new_counts = dict.fromkeys(stats, 0)
    for job_id in incoming_ids:
        existing = owners.get(job_id)
        if existing is not None:
            if stats[existing]["bytes"] >= ATS_HARD_BYTES:
                raise RuntimeError(f"Project {existing} is over its hard storage limit; harvest preserved for replay")
            assignments[job_id] = existing
            continue
        if not any(remaining.values()):
            raise RuntimeError("All ATS projects have reached their storage budgets; harvest preserved for replay")
        project = max(remaining, key=lambda key: (remaining[key], -key))
        assignments[job_id] = project
        remaining[project] -= 1
        new_counts[project] += 1
    return assignments, new_counts


def sync_sharded(db: str, source_project: str, batch_size: int) -> int:
    """Ingest only into the dedicated jobs projects and verify every committed row."""
    import psycopg
    from psycopg.rows import dict_row
    from psycopg.conninfo import conninfo_to_dict

    if source_project != "ats-harvest":
        raise RuntimeError("Dedicated ATS projects accept only the ats-harvest posting namespace")
    urls = {n: os.environ.get(f"ATS_JOBS_DATABASE_URL_{n}", "").strip() for n in ATS_PROJECTS}
    missing = [str(n) for n, url in urls.items() if not url]
    if missing:
        raise RuntimeError("Missing dedicated ATS project credentials: " + ", ".join(missing))
    identities = set()
    for url in urls.values():
        info = conninfo_to_dict(url)
        identity = (info.get("host", "").replace("-pooler.", "."), info.get("dbname"))
        if identity in identities:
            raise RuntimeError("Two ATS project credentials point to the same database")
        identities.add(identity)

    run_id = (os.getenv("GITHUB_RUN_ID") or str(uuid.uuid4())) + ":" + os.getenv("GITHUB_RUN_ATTEMPT", "1")
    with ExitStack() as stack:
        source = stack.enter_context(sqlite3.connect(db))
        source.row_factory = sqlite3.Row
        targets = {}
        stats = {}
        owners = {}
        incoming = [
            f"{source_project}:{text(row['platform']).lower() or 'direct'}:{text(row['job_id'])}"
            for row in source.execute("SELECT platform, job_id FROM live_jobs WHERE is_us = 1 ORDER BY job_id")
        ]
        if not incoming:
            raise RuntimeError("Harvest contains zero US jobs; review board coverage before publishing")
        incoming_set = set(incoming)
        if len(incoming_set) != len(incoming):
            raise RuntimeError("Harvest contains duplicate normalized posting IDs")

        for project, url in urls.items():
            connection = stack.enter_context(psycopg.connect(url, row_factory=dict_row, connect_timeout=15))
            targets[project] = connection
            require_jobs_database(connection)
            tables = connection.execute(
                "SELECT to_regclass('public.jobs') IS NOT NULL AS jobs, "
                "to_regclass('public.ats_ingest_runs') IS NOT NULL AS ledger, "
                "to_regclass('public.job_catalog') IS NOT NULL AS catalog"
            ).fetchone()
            if not tables["jobs"] or not tables["ledger"] or tables["catalog"]:
                raise RuntimeError(f"Project {project} is not an initialized dedicated ATS jobs database")
            assignment = connection.execute(
                "SELECT project_number, writer_namespace FROM public.job_project_identity"
            ).fetchall()
            if assignment != [{"project_number": project, "writer_namespace": "ats"}]:
                raise RuntimeError(f"Project credential {project} does not match its declared ATS project identity")
            stats[project] = dict(connection.execute(
                "SELECT count(*) AS rows, pg_database_size(current_database()) AS bytes FROM public.jobs"
            ).fetchone())
            for row in connection.execute("SELECT id FROM public.jobs"):
                job_id = row["id"]
                if job_id in incoming_set and owners.setdefault(job_id, project) != project:
                    raise RuntimeError("A posting already exists in multiple ATS projects; reconcile before ingesting")
            connection.commit()

        assignments, new_counts = plan_shards(incoming, owners, stats)
        planned = dict.fromkeys(ATS_PROJECTS, 0)
        for project in assignments.values():
            planned[project] += 1
        written = dict.fromkeys(ATS_PROJECTS, 0)
        started = set()
        try:
            for project, connection in targets.items():
                connection.execute(
                    """INSERT INTO public.ats_ingest_runs (run_id, project_number, planned_rows, new_rows, status)
                       VALUES (%s,%s,%s,%s,'running')
                       ON CONFLICT (run_id) DO UPDATE SET started_at=now(), finished_at=NULL,
                       planned_rows=EXCLUDED.planned_rows, new_rows=EXCLUDED.new_rows,
                       written_rows=0, status='running'""",
                    (run_id, project, planned[project], new_counts[project]),
                )
                connection.commit()
                started.add(project)

            cursor = source.execute("SELECT * FROM live_jobs WHERE is_us = 1 ORDER BY job_id")
            while raw_rows := cursor.fetchmany(batch_size):
                groups = {project: [] for project in ATS_PROJECTS}
                for row in raw_rows:
                    job = transform_public_job(dict(row), source_project)
                    groups[assignments[job["id"]]].append(job)
                for project, rows in groups.items():
                    if not rows:
                        continue
                    connection = targets[project]
                    db_bytes = connection.execute(
                        "SELECT pg_database_size(current_database()) AS bytes"
                    ).fetchone()["bytes"]
                    if db_bytes >= ATS_HARD_BYTES:
                        raise RuntimeError(f"Project {project} reached its hard storage limit; replay the saved harvest")
                    bulk_upsert_public_jobs(connection, rows)
                    confirmed = connection.execute(
                        "SELECT count(*) AS n FROM public.jobs WHERE id=ANY(%s)",
                        ([row["id"] for row in rows],),
                    ).fetchone()["n"]
                    if confirmed != len(rows):
                        raise RuntimeError(f"Project {project}: only {confirmed}/{len(rows)} rows verified")
                    connection.execute(
                        "UPDATE public.ats_ingest_runs SET written_rows=written_rows+%s WHERE run_id=%s",
                        (confirmed, run_id),
                    )
                    connection.commit()
                    written[project] += confirmed
                print(json.dumps({"processed": sum(written.values()), "expected": len(incoming)}), flush=True)

            if written != planned:
                raise RuntimeError("Written counts differ from planned posting counts")
            report = {}
            for project, connection in targets.items():
                metrics = dict(connection.execute(
                    """SELECT count(*) AS rows, pg_database_size(current_database()) AS bytes,
                       count(*) FILTER (WHERE status='active' AND posted_at BETWEEN now()-interval '24 hours' AND now()) AS posted_24h,
                       count(*) FILTER (WHERE status='active' AND created_at BETWEEN now()-interval '24 hours' AND now()) AS found_24h
                       FROM public.jobs"""
                ).fetchone())
                if metrics["bytes"] >= ATS_HARD_BYTES:
                    raise RuntimeError(f"Project {project} crossed its hard storage limit")
                connection.execute(
                    """UPDATE public.ats_ingest_runs SET status='complete', finished_at=now(),
                       database_bytes=%s, active_recent_posted=%s, active_recent_found=%s WHERE run_id=%s""",
                    (metrics["bytes"], metrics["posted_24h"], metrics["found_24h"], run_id),
                )
                connection.commit()
                report[str(project)] = {**metrics, "written": written[project], "new": new_counts[project]}
        except Exception:
            for project in started:
                connection = targets[project]
                try:
                    connection.rollback()
                    connection.execute(
                        "UPDATE public.ats_ingest_runs SET status='failed', finished_at=now() WHERE run_id=%s",
                        (run_id,),
                    )
                    connection.commit()
                except Exception:
                    connection.rollback()
            raise
        print(json.dumps({"run_id": run_id, "verified": sum(written.values()), "projects": report}), flush=True)
        if summary := os.getenv("GITHUB_STEP_SUMMARY"):
            with open(summary, "a", encoding="utf-8") as handle:
                handle.write(f"\n### Verified ATS database publication — {run_id}\n\n")
                handle.write("| Project | Written | New | Total rows | MB | Posted 24h | Found 24h |\n|---|---:|---:|---:|---:|---:|---:|\n")
                for project, row in report.items():
                    handle.write(f"| {project} | {row['written']} | {row['new']} | {row['rows']} | {row['bytes']/1e6:.1f} | {row['posted_24h']} | {row['found_24h']} |\n")
                if all(row["rows"] >= ATS_MAX_ROWS * 0.8 or row["bytes"] >= ATS_SOFT_BYTES * 0.8 for row in report.values()):
                    handle.write("\n**Capacity warning:** all dedicated projects are approaching their storage budgets. Review archival before the next large harvest.\n")
                    print("::warning::All ATS projects approaching publication budgets")
        return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="live_jobs.db")
    parser.add_argument("--source-project", default="ats-harvest")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--retention-days", type=int, default=30)
    parser.add_argument("--max-catalog-rows", type=int, default=450_000)
    parser.add_argument("--max-public-jobs-rows", type=int, default=200_000)
    parser.add_argument("--dedicated-ats-shards", action="store_true")
    args = parser.parse_args()
    if not os.path.isfile(args.db):
        raise SystemExit(f"Harvest database not found: {args.db}")
    if args.dedicated_ats_shards:
        if args.batch_size < 1 or args.batch_size > 1000:
            parser.error("--batch-size must be between 1 and 1000")
        return sync_sharded(args.db, args.source_project, args.batch_size)
    url = (
        os.environ.get("NEON_DATABASE_URL", "").strip()
        or os.environ.get("JOB_CATALOG_DATABASE_URL", "").strip()
    )
    if not url:
        raise SystemExit("NEON_DATABASE_URL or JOB_CATALOG_DATABASE_URL is required")
    if not os.path.exists(args.db):
        raise SystemExit(f"Harvest database not found: {args.db}")

    import psycopg
    from psycopg.rows import dict_row

    source = sqlite3.connect(args.db)
    source.row_factory = sqlite3.Row
    target = psycopg.connect(url, row_factory=dict_row)
    try:
        require_jobs_database(target)
        tables = {
            row["table_name"]
            for row in target.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='public' "
                "AND table_name IN ('jobs','job_catalog','job_details')"
            ).fetchall()
        }
        has_public_jobs = "jobs" in tables
        has_catalog = {"job_catalog", "job_details"}.issubset(tables)
        if not has_public_jobs and not has_catalog:
            raise RuntimeError("Neon public.jobs or job_catalog/job_details schema is missing")

        cleanup = prune(target, args.retention_days, args.max_catalog_rows) if has_catalog else {}
        if has_public_jobs:
            public_cleanup = prune_public_jobs(target, args.retention_days, args.max_public_jobs_rows)
            for k, v in public_cleanup.items():
                cleanup[f"public_{k}"] = v
        total = inserted = duplicates = 0
        cursor = source.execute("SELECT * FROM live_jobs WHERE is_us = 1 ORDER BY job_id")
        while True:
            raw_rows = cursor.fetchmany(args.batch_size)
            if not raw_rows:
                break
            row_dicts = [dict(row) for row in raw_rows]
            if has_public_jobs:
                public_rows = [transform_public_job(row, args.source_project) for row in row_dicts]
                bulk_upsert_public_jobs(target, public_rows)
                if not has_catalog:
                    inserted += len(public_rows)
            if has_catalog:
                transformed = [transform(row, args.source_project) for row in row_dicts]
                cards = [item[0] for item in transformed]
                details = [item[1] for item in transformed]
                cards, details, skipped = new_or_owned_cards(target, cards, details)
                bulk_upsert(target, "job_catalog", CATALOG_COLUMNS, cards, CATALOG_CONFLICT)
                bulk_upsert(target, "job_details", DETAIL_COLUMNS, details, DETAIL_CONFLICT)
                inserted += len(cards)
                duplicates += skipped
            target.commit()
            total += len(raw_rows)
            if has_catalog and inserted and inserted % 10_000 < args.batch_size:
                cleanup["overflow"] = cleanup.get("overflow", 0) + prune_overflow(target, args.max_catalog_rows)
            print(json.dumps({"processed": total, "written": inserted,
                              "duplicates_skipped": duplicates}), flush=True)
        final_cleanup = prune(target, args.retention_days, args.max_catalog_rows) if has_catalog else {}
        if has_public_jobs:
            public_final = prune_public_jobs(target, args.retention_days, args.max_public_jobs_rows)
            for k, v in public_final.items():
                final_cleanup[f"public_{k}"] = v
            has_state = target.execute(
                "SELECT to_regclass('public.matching_state') IS NOT NULL AS ok"
            ).fetchone()["ok"]
            if has_state:
                target.execute(
                    "UPDATE public.matching_state SET generation = generation + 1, "
                    "updated_at = now() WHERE singleton = true"
                )
                target.commit()
        stats: dict[str, Any] = dict(target.execute(
            "SELECT pg_database_size(current_database()) AS database_bytes"
        ).fetchone())
        if has_catalog:
            stats["catalog_rows"] = target.execute(
                "SELECT count(*) AS total FROM public.job_catalog"
            ).fetchone()["total"]
        if has_public_jobs:
            stats["public_jobs_rows"] = target.execute(
                "SELECT count(*) AS total FROM public.jobs"
            ).fetchone()["total"]
        report = {"harvest_rows": total, "upserted": inserted,
                  "duplicates_skipped": duplicates, "cleanup_before": cleanup,
                  "cleanup_after": final_cleanup,
                  **dict(stats)}
        print(json.dumps(report, default=str), flush=True)
        summary = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary:
            with open(summary, "a", encoding="utf-8") as handle:
                handle.write("\n### Neon catalog sync\n\n")
                handle.write(f"- Harvest rows upserted: **{inserted:,}**\n")
                if has_catalog:
                    removed = sum(cleanup.values()) + sum(final_cleanup.values())
                    handle.write(f"- Existing duplicates skipped: **{duplicates:,}**\n")
                    handle.write(f"- Old/inactive rows pruned: **{removed:,}**\n")
                    handle.write(f"- Catalog rows after sync: **{stats['catalog_rows']:,}**\n")
                if has_public_jobs:
                    handle.write(f"- Portal `public.jobs` rows after sync: **{stats['public_jobs_rows']:,}**\n")
        return 0
    finally:
        source.close()
        target.close()


if __name__ == "__main__":
    raise SystemExit(main())
