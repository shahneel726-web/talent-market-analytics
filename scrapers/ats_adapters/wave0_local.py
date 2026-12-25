"""Wave 0 ATS adapters: Join.com, Personio, and Teamtailor (all have local exports/)."""
from __future__ import annotations

import asyncio
import html as html_lib
import json
import re
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote, urlparse

from ._common import (
    HAS_BS4,
    apply_jsonld_to_record,
    bs4_text,
    clean_html,
    collapse,
    make_job_record,
    norm_employment_type,
    norm_work_mode,
    now_iso,
    parse_to_iso,
    parse_xml_safe,
)

if HAS_BS4:
    from bs4 import BeautifulSoup

# ---------------------------------------------------------------------------
# Join.com (GraphQL publicJobs + JSON-LD detail enrichment)
# ---------------------------------------------------------------------------
_JOIN_BASE = "https://join.com"
_JOIN_GQL = f"{_JOIN_BASE}/candidate-api/graphql"
_JOIN_PAGE_SIZE = 100
_JOIN_JOBS_QUERY = """
query PublicJobsList($input: PublicJobsQueryInput!) {
  publicJobs(input: $input) {
    items {
      id
      idParam
      title
      createdAt
      workplaceType
      remoteType
      city { cityName countryName }
      category { name }
      employmentType { name }
    }
    pageInfo { pageCount rowCount }
  }
}
"""
_JOIN_COMPANY_RE = re.compile(
    r'"company"\s*:\s*\{\s*"id"\s*:\s*"?(?P<id>\d+)"?\s*,\s*"name"\s*:\s*"(?P<name>[^"]*)"\s*,\s*"domain"\s*:\s*"(?P<domain>[^"]+)"'
)
_JOIN_FALLBACK_ID_RES = (
    re.compile(r'"company"\s*:\s*\{\s*"id"\s*:\s*"?(\d+)"?'),
    re.compile(r'"companyId"\s*:\s*"?(\d+)"?'),
)


async def extract_join(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip().rstrip("/")
    if not raw:
        return 0, []
    if raw.startswith(("http://", "https://")):
        m = re.search(r"/companies/([^/?#]+)", urlparse(raw).path)
        slug = m.group(1) if m else ""
    else:
        slug = raw.strip("/")
    if not slug:
        return 0, []

    page_url = f"{_JOIN_BASE}/companies/{quote(slug, safe='')}"
    st, html_text, _ = await http.request_raw("GET", page_url, headers={"Accept": "text/html"})
    if st in (404, 410):
        return st, []
    if st != 200 or not html_text:
        return st, []

    company_id = ""
    company_name = slug.replace("-", " ").title()
    mc = _JOIN_COMPANY_RE.search(html_text)
    if mc:
        # Guard against placeholder/default tenant pages rendered for unhydrated slugs.
        if mc.group("domain").lower() != slug.lower():
            return 404, []
        company_id = mc.group("id")
        if mc.group("name").strip():
            company_name = html_lib.unescape(mc.group("name")).strip()
    else:
        for pat in _JOIN_FALLBACK_ID_RES:
            mf = pat.search(html_text)
            if mf:
                company_id = mf.group(1)
                break
    if not company_id:
        return 0, []

    deadline = time.monotonic() + 12.0
    gql_hdrs = {"content-language": "en-us", "Content-Type": "application/json", "Accept": "application/json"}
    by_id: Dict[str, Dict[str, Any]] = {}
    ts_now = now_iso()

    for page in range(1, 21):  # up to 2,000 postings
        if time.monotonic() >= deadline:
            break
        payload = {
            "query": _JOIN_JOBS_QUERY,
            "variables": {
                "input": {
                    "companyId": int(company_id),
                    "paginationPage": {"page": page, "pageSize": _JOIN_PAGE_SIZE},
                    "sort": [
                        {"name": "title", "direction": "ASC"},
                        {"name": "id", "direction": "ASC"},
                    ],
                }
            },
        }
        g_st, body = await http.post_json(_JOIN_GQL, payload, headers=gql_hdrs, max_retries=1)
        if g_st != 200 or not isinstance(body, dict) or body.get("errors"):
            if page == 1:
                return g_st or 0, []
            break
        listing = ((body.get("data") or {}).get("publicJobs")) if isinstance(body.get("data"), dict) else None
        if not isinstance(listing, dict):
            break
        items = listing.get("items") or []
        page_info = listing.get("pageInfo") or {}
        page_count = int(page_info.get("pageCount") or 1)
        for it in items:
            if not isinstance(it, dict) or it.get("id") is None:
                continue
            jid = str(it["id"]).strip()
            title = collapse(it.get("title"))
            if not jid or not title or jid in by_id:
                continue
            id_param = str(it.get("idParam") or jid).strip()
            city_obj = it.get("city") if isinstance(it.get("city"), dict) else {}
            city = collapse(city_obj.get("cityName"))
            country = collapse(city_obj.get("countryName"))
            loc = ", ".join(p for p in (city, country) if p)
            cat_obj = it.get("category") if isinstance(it.get("category"), dict) else {}
            emp_obj = it.get("employmentType") if isinstance(it.get("employmentType"), dict) else {}
            wm = norm_work_mode(it.get("workplaceType") or it.get("remoteType"))
            raw_dt = str(it.get("createdAt") or "").strip()
            by_id[jid] = make_job_record(
                job_id=f"join:{slug}:{jid}",
                platform="join",
                company_name=company_name,
                company_slug=slug,
                title=title,
                location=loc or ("Remote" if wm == "Remote" else ""),
                country_code="US" if country.lower() in ("united states", "usa", "us") else "",
                apply_url=f"{_JOIN_BASE}/companies/{slug}/{id_param}",
                department=collapse(cat_obj.get("name")),
                employment_type=norm_employment_type(emp_obj.get("name")),
                work_mode=wm,
                posted_at=parse_to_iso(raw_dt),
                raw_timestamp=raw_dt,
                date_source="join_graphql",
                extracted_at=ts_now,
            )
        if page >= page_count or not items:
            break

    extracted = list(by_id.values())
    if full_content and extracted and time.monotonic() < deadline:
        sem = asyncio.Semaphore(6)

        async def _enrich(rec: Dict[str, Any]) -> None:
            if time.monotonic() >= deadline:
                return
            async with sem:
                d_st, d_html, _ = await http.request_raw("GET", rec["apply_url"], headers={"Accept": "text/html"})
            if d_st == 200 and d_html:
                apply_jsonld_to_record(rec, d_html)

        await asyncio.gather(*(_enrich(r) for r in extracted[:40]), return_exceptions=True)
    return 200, extracted


# ---------------------------------------------------------------------------
# Personio (/xml primary feed + /search.json / /api/careers/jobs/list fallback)
# ---------------------------------------------------------------------------
_PERSONIO_DESC_CLS_RE = re.compile(r"page_jobDescription", re.I)


def _personio_parse_xml(xml_text: str) -> Dict[str, Dict[str, Any]]:
    root = parse_xml_safe(xml_text)
    if root is None:
        return {}
    entries: Dict[str, Dict[str, Any]] = {}
    for pos in root.iter("position"):
        pid = collapse(pos.findtext("id"))
        if not pid:
            continue
        parts: List[str] = []
        for sec in pos.iter("jobDescription"):
            name = collapse(sec.findtext("name"))
            body = bs4_text(sec.findtext("value") or "")
            if body:
                parts.append(f"{name}\n{body}" if name else body)
        offices = [collapse(o.text) for o in pos.findall("office") if collapse(o.text)]
        entries[pid] = {
            "id": pid,
            "name": collapse(pos.findtext("name")),
            "department": collapse(pos.findtext("department")),
            "office": ", ".join(dict.fromkeys(offices)),
            "schedule": collapse(pos.findtext("schedule")),
            "employmentType": collapse(pos.findtext("employmentType")),
            "createdAt": collapse(pos.findtext("createdAt")),
            "description": "\n\n".join(parts)[:25_000],
        }
    return entries


def _personio_extract_html_desc(html_text: str) -> str:
    if not HAS_BS4 or not html_text:
        return ""
    soup = BeautifulSoup(html_text, "html.parser")
    block = soup.find(class_=_PERSONIO_DESC_CLS_RE)
    if block is None:
        return ""
    txt = html_lib.unescape(block.get_text(separator="\n", strip=True))
    return re.sub(r"\n{3,}", "\n\n", txt).strip()[:25_000]


async def extract_personio(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip().rstrip("/")
    if not raw:
        return 0, []
    if raw.startswith(("http://", "https://")):
        parsed = urlparse(raw)
        if not parsed.hostname:
            return 0, []
        base = f"{parsed.scheme}://{parsed.netloc}"
        slug = parsed.hostname.split(".")[0]
    else:
        slug = raw.strip("/")
        base = f"https://{slug}.jobs.personio.com"

    host = urlparse(base).hostname or slug
    company_name = slug.replace("-", " ").title()
    ts_now = now_iso()

    # 1. XML feed has full descriptions + exact createdAt in 1 call.
    xml_st, xml_body, _ = await http.request_raw("GET", f"{base}/xml", headers={"Accept": "application/xml, text/xml"})
    xml_entries = _personio_parse_xml(xml_body) if xml_st == 200 and xml_body else {}

    jobs: Dict[str, Dict[str, Any]] = {}
    if xml_entries:
        for pid, e in xml_entries.items():
            if not e["name"]:
                continue
            raw_dt = e["createdAt"]
            jobs[pid] = make_job_record(
                job_id=f"personio:{host}:{pid}",
                platform="personio",
                company_name=company_name,
                company_slug=slug,
                title=e["name"],
                location=e["office"],
                apply_url=f"{base}/job/{pid}",
                department=e["department"],
                office=e["office"],
                employment_type=norm_employment_type(e["employmentType"] or e["schedule"]),
                posted_at=parse_to_iso(raw_dt),
                raw_timestamp=raw_dt,
                content=e["description"] if full_content else "",
                date_source="personio_xml",
                extracted_at=ts_now,
            )
        return 200, list(jobs.values())

    # 2. Fallback JSON listing endpoints (/search.json, /api/careers/jobs/list/)
    last_st = xml_st
    items: List[Dict[str, Any]] = []
    for path in ("/search.json", "/api/careers/jobs/list/"):
        j_st, payload = await http.get_json(f"{base}{path}", max_retries=1)
        last_st = j_st
        if j_st != 200 or payload is None:
            continue
        raw_list = payload
        if isinstance(payload, dict):
            if payload.get("success") is False:
                continue
            raw_list = next((payload[k] for k in ("data", "jobs", "results", "items") if isinstance(payload.get(k), list)), None)
        if isinstance(raw_list, list):
            items = [x for x in raw_list if isinstance(x, dict)]
            break

    if not items:
        return (404 if last_st == 404 else last_st), []

    for it in items:
        pid = str(it.get("id") or it.get("jobId") or it.get("uuid") or "").strip()
        title = collapse(it.get("name") or it.get("title") or it.get("subcompany"))
        if not pid or not title or pid in jobs:
            continue
        loc_raw = it.get("office") or it.get("location") or ""
        if isinstance(loc_raw, dict):
            loc = ", ".join(collapse(loc_raw.get(k)) for k in ("city", "name", "country") if collapse(loc_raw.get(k)))
        else:
            loc = collapse(loc_raw)
        dept_raw = it.get("department")
        dept = collapse(dept_raw.get("name")) if isinstance(dept_raw, dict) else collapse(dept_raw)
        raw_dt = str(it.get("createdAt") or it.get("created_at") or "").strip()
        jobs[pid] = make_job_record(
            job_id=f"personio:{host}:{pid}",
            platform="personio",
            company_name=company_name,
            company_slug=slug,
            title=title,
            location=loc,
            apply_url=str(it.get("url") or f"{base}/job/{pid}"),
            department=dept,
            office=loc,
            employment_type=norm_employment_type(it.get("employment_type") or it.get("employmentType") or it.get("schedule")),
            posted_at=parse_to_iso(raw_dt),
            raw_timestamp=raw_dt,
            date_source="personio_json" if raw_dt else "",
            extracted_at=ts_now,
        )

    extracted = list(jobs.values())
    if full_content and extracted:
        deadline = time.monotonic() + 12.0
        sem = asyncio.Semaphore(6)

        async def _enrich(rec: Dict[str, Any]) -> None:
            if time.monotonic() >= deadline:
                return
            async with sem:
                d_st, d_html, _ = await http.request_raw("GET", rec["apply_url"], headers={"Accept": "text/html"})
            if d_st == 200 and d_html:
                desc = _personio_extract_html_desc(d_html)
                if desc:
                    rec["content"] = desc

        await asyncio.gather(*(_enrich(r) for r in extracted[:40]), return_exceptions=True)
    return 200, extracted


# ---------------------------------------------------------------------------
# Teamtailor (single-call /jobs.rss with tt: location/department namespaces)
# ---------------------------------------------------------------------------
_TT_NS = {"tt": "https://teamtailor.com/locations"}
_TT_ID_RE = re.compile(r"/jobs/(\d+)")


async def extract_teamtailor(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip().rstrip("/")
    if not raw:
        return 0, []
    if raw.startswith(("http://", "https://")):
        parsed = urlparse(raw)
        if not parsed.hostname:
            return 0, []
        base = f"{parsed.scheme}://{parsed.netloc}{parsed.path}".rstrip("/")
        if base.endswith("/jobs"):
            base = base[:-5]
        slug = parsed.hostname.split(".")[0]
        rss_url = f"{base}/jobs.rss" if not raw.endswith(".rss") else raw
    else:
        slug = raw.strip("/")
        rss_url = f"https://{slug}.teamtailor.com/jobs.rss"

    st, xml_text, _ = await http.request_raw("GET", rss_url, headers={"Accept": "application/rss+xml, application/xml, text/xml"})
    if st != 200 or not xml_text:
        return st, []
    root = parse_xml_safe(xml_text)
    if root is None:
        return 0, []
    channel = root.find("channel")
    if channel is None:
        return 404, []

    ch_title = collapse(html_lib.unescape(channel.findtext("title") or ""))
    company_name = re.sub(r"\s*[-|–]\s*Jobs.*$", "", ch_title, flags=re.I).strip() or slug.replace("-", " ").title()
    host = (urlparse(rss_url).hostname or slug).lower()
    ts_now = now_iso()
    extracted: List[Dict[str, Any]] = []
    seen = set()

    for item in channel.findall("item"):
        link = collapse(item.findtext("link"))
        title = collapse(html_lib.unescape(item.findtext("title") or ""))
        if not link or not title:
            continue
        m_id = _TT_ID_RE.search(link)
        jid = m_id.group(1) if m_id else collapse(item.findtext("guid")) or str(abs(hash(link)))
        if jid in seen:
            continue
        seen.add(jid)

        locs: List[str] = []
        cc = ""
        for loc_el in item.findall("tt:locations/tt:location", _TT_NS):
            city = collapse(loc_el.findtext("tt:city", namespaces=_TT_NS))
            country = collapse(loc_el.findtext("tt:country", namespaces=_TT_NS))
            if not cc and country.lower() in ("united states", "usa", "us"):
                cc = "US"
            label = ", ".join(p for p in (city, country) if p) or collapse(loc_el.findtext("tt:name", namespaces=_TT_NS))
            if label and label not in locs:
                locs.append(label)
        loc_str = "; ".join(locs)
        dept = collapse(item.findtext("tt:department", namespaces=_TT_NS))
        wm = norm_work_mode(item.findtext("remoteStatus"))
        raw_dt = collapse(item.findtext("pubDate"))
        desc = clean_html(item.findtext("description") or "") if full_content else ""
        extracted.append(make_job_record(
            job_id=f"teamtailor:{host}:{jid}",
            platform="teamtailor",
            company_name=company_name,
            company_slug=slug,
            title=title,
            location=loc_str,
            country_code=cc,
            apply_url=link,
            department=dept,
            work_mode=wm,
            posted_at=parse_to_iso(raw_dt),
            raw_timestamp=raw_dt,
            content=desc,
            date_source="teamtailor_rss",
            extracted_at=ts_now,
        ))
    return 200, extracted
