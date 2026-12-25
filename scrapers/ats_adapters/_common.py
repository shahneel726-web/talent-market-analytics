"""Shared helpers for modular ATS adapters (zero circular imports with extract_live_jobs)."""
from __future__ import annotations

import html as html_lib
import json
import re
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional, Tuple

try:
    from bs4 import BeautifulSoup
    HAS_BS4 = True
except ImportError:  # pragma: no cover
    HAS_BS4 = False

_TAG_RE = re.compile(r"<[^>]+>")
_XML_UNSAFE_RE = re.compile(r"<!\s*(?:DOCTYPE|ENTITY)\b", re.I)

_EMP_PATTERNS: Tuple[Tuple[str, str], ...] = (
    ("intern", "INTERN"),
    ("trainee", "INTERN"),
    ("working student", "INTERN"),
    ("apprentice", "INTERN"),
    ("temporary", "TEMPORARY"),
    ("seasonal", "TEMPORARY"),
    ("temp", "TEMPORARY"),
    ("freelance", "CONTRACT"),
    ("contractor", "CONTRACT"),
    ("fixed term", "CONTRACT"),
    ("fixed-term", "CONTRACT"),
    ("contract", "CONTRACT"),
    ("part time", "PART_TIME"),
    ("part-time", "PART_TIME"),
    ("parttime", "PART_TIME"),
    ("full time", "FULL_TIME"),
    ("full-time", "FULL_TIME"),
    ("fulltime", "FULL_TIME"),
    ("permanent", "FULL_TIME"),
    ("regular", "FULL_TIME"),
)

_PERIOD_MAP = {
    "hour": "hour", "hourly": "hour", "hr": "hour",
    "day": "day", "daily": "day",
    "week": "week", "weekly": "week",
    "month": "month", "monthly": "month",
    "year": "year", "yearly": "year", "annual": "year", "annually": "year",
}

_JSONLD_RE = re.compile(
    r"""<script\b[^>]*\stype\s*=\s*["']application/ld(?:\+|&#x2B;|&#43;|&plus;)json["'][^>]*>(.*?)</script\s*>""",
    re.I | re.S,
)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def collapse(val: Any) -> str:
    if val is None:
        return ""
    return re.sub(r"\s+", " ", str(val)).strip()


def _get_elj(attr: str) -> Any:
    """Resolve helpers from extract_live_jobs whether imported or run as __main__."""
    for mod_name in ("extract_live_jobs", "__main__"):
        mod = sys.modules.get(mod_name)
        if mod is not None and hasattr(mod, attr):
            return getattr(mod, attr)
    return None


def clean_html(raw_html: Any, max_chars: int = 25_000) -> str:
    if not raw_html:
        return ""
    s = str(raw_html)
    fn = _get_elj("clean_html")
    if fn is not None:
        out = fn(s)
        return out[:max_chars]
    unesc = html_lib.unescape(s)
    clean = re.sub(r"<(script|style)[^>]*>.*?</\1>", "", unesc, flags=re.I | re.S)
    clean = re.sub(r"<(?:br|p|li|tr|/p|/div|/li|/h[1-6])[^>]*>", "\n", clean, flags=re.I)
    clean = _TAG_RE.sub("", clean)
    clean = re.sub(r"[ \t]+", " ", clean)
    clean = re.sub(r"\n\s*\n+", "\n\n", clean).strip()
    return clean[:max_chars]


def parse_to_iso(val: Any) -> str:
    if val is None or val == "":
        return ""
    fn = _get_elj("parse_to_iso")
    if fn is not None:
        return fn(val)
    s = str(val).strip()
    if not s:
        return ""
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except (TypeError, ValueError):
        return ""


def is_us_job(loc_input: Any, extra_text: str = "", country_code: str = "") -> bool:
    fn = _get_elj("_is_us_job")
    if fn is not None:
        return bool(fn(loc_input, extra_text=extra_text, country_code=country_code))
    cc = (country_code or "").strip().upper()
    if cc in ("US", "USA"):
        return True
    if cc and len(cc) == 2:
        return False
    return "united states" in str(loc_input or "").lower()


def norm_employment_type(val: Any) -> str:
    s = collapse(val).replace("_", " ").casefold()
    if not s:
        return ""
    for needle, mapped in _EMP_PATTERNS:
        if needle in s:
            return mapped
    return collapse(val)


def norm_work_mode(val: Any) -> str:
    s = collapse(val).replace("_", " ").replace("-", " ").casefold()
    if not s:
        return ""
    if "hybrid" in s:
        return "Hybrid"
    if "remote" in s or "telecommute" in s or "telework" in s or s == "fully":
        return "Remote"
    if "onsite" in s or "on site" in s or "in office" in s or "in person" in s or s == "none":
        return "Onsite"
    return ""


def norm_period(val: Any) -> str:
    s = collapse(val).lower()
    s = re.sub(r"^(?:1|per)\s+", "", s)
    return _PERIOD_MAP.get(s, "")


def parse_xml_safe(xml_text: str) -> Optional[ET.Element]:
    text = (xml_text or "").lstrip("\ufeff").strip()
    if not text or _XML_UNSAFE_RE.search(text):
        return None
    try:
        return ET.fromstring(text)
    except ET.ParseError:
        return None


def _is_job_posting_ld(item: Any) -> bool:
    kind = item.get("@type") if isinstance(item, dict) else None
    kinds = kind if isinstance(kind, list) else [kind]
    return any(isinstance(k, str) and k.lower() == "jobposting" for k in kinds)


def _parse_jsonld_base_salary(bs: Any) -> Optional[Dict[str, Any]]:
    fn = _get_elj("_jsonld_base_salary")
    if fn is not None:
        return fn(bs)
    if not isinstance(bs, dict):
        return None
    inner = bs.get("value")
    holder = bs
    unit = bs.get("unitText")
    if isinstance(inner, dict):
        unit = inner.get("unitText") or unit
        if any(inner.get(k) is not None for k in ("minValue", "maxValue", "value")):
            holder = inner
    elif inner is not None:
        holder = {"value": inner}

    def _num(v: Any) -> Optional[float]:
        if isinstance(v, bool) or v is None:
            return None
        if isinstance(v, str):
            t = v.strip()
            if not re.fullmatch(r"\d+(?:\.\d+)?|\d{1,3}(?:,\d{3})+(?:\.\d+)?", t):
                return None
            v = t.replace(",", "")
        try:
            f = float(v)
        except (TypeError, ValueError):
            return None
        if f != f or f in (float("inf"), float("-inf")):
            return None
        return int(f) if f.is_integer() else f

    lo, hi = _num(holder.get("minValue")), _num(holder.get("maxValue"))
    if lo is None and hi is None:
        lo = hi = _num(holder.get("value"))
    if lo is None and hi is None:
        return None
    if (lo is not None and lo <= 0) or (hi is not None and hi <= 0) or (lo is not None and hi is not None and lo > hi):
        return None
    cur = bs.get("currency")
    cur = cur.strip().upper() if isinstance(cur, str) and re.fullmatch(r"\s*[A-Za-z]{3}\s*", cur) else None
    per = norm_period(unit) or None
    return {"min": lo, "max": hi, "currency": cur, "period": per}


def extract_jsonld_job_postings(html_text: str) -> List[Dict[str, Any]]:
    fn = _get_elj("extract_jsonld_job_postings")
    if fn is not None:
        return fn(html_text)
    out: List[Dict[str, Any]] = []
    for raw in _JSONLD_RE.findall(html_text or ""):
        parsed = None
        for candidate in (raw.strip(), html_lib.unescape(raw.strip())):
            try:
                parsed = json.loads(candidate, strict=False)
                break
            except ValueError:
                continue
        if parsed is None:
            continue
        pending = list(parsed) if isinstance(parsed, list) else [parsed]
        while pending:
            node = pending.pop(0)
            if not isinstance(node, dict):
                continue
            if _is_job_posting_ld(node):
                out.append(node)
            elif isinstance(node.get("@graph"), list):
                pending.extend(node["@graph"])
    return out


def apply_jsonld_to_record(rec: Dict[str, Any], html_text: str) -> bool:
    """Enrich a job dict from the first schema.org JobPosting JSON-LD block in html_text."""
    postings = extract_jsonld_job_postings(html_text)
    if not postings:
        return False
    jp = postings[0]
    changed = False
    desc = jp.get("description")
    if isinstance(desc, str) and desc.strip() and not rec.get("content"):
        rec["content"] = clean_html(desc)
        changed = True
    if not rec.get("posted_at") and jp.get("datePosted"):
        iso = parse_to_iso(jp["datePosted"])
        if iso:
            rec["posted_at"] = iso
            rec["raw_timestamp"] = str(jp["datePosted"])
            changed = True
    if not rec.get("employment_type") and jp.get("employmentType"):
        emp_v = jp["employmentType"]
        emp_s = emp_v[0] if isinstance(emp_v, list) and emp_v else emp_v
        mapped = norm_employment_type(emp_s)
        if mapped:
            rec["employment_type"] = mapped
            changed = True
    jlt = jp.get("jobLocationType")
    jlt_vals = jlt if isinstance(jlt, list) else ([jlt] if jlt else [])
    if any(isinstance(v, str) and v.strip().upper() == "TELECOMMUTE" for v in jlt_vals):
        if not rec.get("work_mode"):
            rec["work_mode"] = "Remote"
            rec["office"] = "Remote"
            changed = True
    if rec.get("salary_min") is None and rec.get("salary_max") is None:
        pay = _parse_jsonld_base_salary(jp.get("baseSalary"))
        if pay:
            rec["salary_min"], rec["salary_max"] = pay["min"], pay["max"]
            if pay["currency"]:
                rec["salary_currency"] = pay["currency"]
            if pay["period"]:
                rec["salary_period"] = pay["period"]
            changed = True
    return changed


def make_job_record(
    *,
    job_id: str,
    platform: str,
    company_name: str,
    company_slug: str,
    title: str,
    location: str,
    apply_url: str,
    country_code: str = "",
    department: str = "",
    office: str = "",
    employment_type: str = "",
    work_mode: str = "",
    posted_at: str = "",
    updated_at: str = "",
    raw_timestamp: str = "",
    content: str = "",
    date_source: str = "",
    salary: str = "",
    salary_min: Optional[float] = None,
    salary_max: Optional[float] = None,
    salary_currency: str = "",
    salary_period: str = "",
    extracted_at: str = "",
) -> Dict[str, Any]:
    """Build a job record matching live_jobs SQLite / enrich_record() schema."""
    rec: Dict[str, Any] = {
        "job_id": job_id,
        "platform": platform,
        "company_name": company_name,
        "company_slug": company_slug,
        "title": title,
        "location": location,
        "is_us": 1 if is_us_job(location, extra_text=title, country_code=country_code) else 0,
        "apply_url": apply_url,
        "department": department,
        "office": office or ("Remote" if work_mode == "Remote" else ""),
        "employment_type": employment_type,
        "work_mode": work_mode,
        "posted_at": posted_at,
        "updated_at": updated_at,
        "raw_timestamp": raw_timestamp,
        "content": content,
        "extracted_at": extracted_at or now_iso(),
    }
    if date_source:
        rec["date_source"] = date_source
    if salary:
        rec["salary"] = salary
    if salary_min is not None:
        rec["salary_min"] = salary_min
    if salary_max is not None:
        rec["salary_max"] = salary_max
    if salary_currency:
        rec["salary_currency"] = salary_currency
    if salary_period:
        rec["salary_period"] = salary_period
    return rec


def bs4_text(raw_html: str) -> str:
    if not raw_html:
        return ""
    if HAS_BS4:
        soup = BeautifulSoup(raw_html, "html.parser")
        for tag in soup(["script", "style", "noscript"]):
            tag.decompose()
        txt = soup.get_text(separator="\n", strip=True)
        return re.sub(r"\n{3,}", "\n\n", html_lib.unescape(txt)).strip()
    return clean_html(raw_html)
