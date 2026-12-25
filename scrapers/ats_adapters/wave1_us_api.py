"""Wave 1 US/Global pure-HTTP API, JSON, Atom, and RSS ATS adapters (11 scrapers)."""
from __future__ import annotations

import asyncio
import html as html_lib
import json
import re
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse

from ._common import (
    HAS_BS4,
    apply_jsonld_to_record,
    clean_html,
    collapse,
    make_job_record,
    norm_employment_type,
    norm_period,
    norm_work_mode,
    now_iso,
    parse_to_iso,
    parse_xml_safe,
)

if HAS_BS4:
    from bs4 import BeautifulSoup


# ---------------------------------------------------------------------------
# 1. Hireology (GET https://api.hireology.com/v2/public/careers/{tenant})
# ---------------------------------------------------------------------------
_US_STATES_SET = frozenset({
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DC", "DE", "FL", "GA", "HI", "ID",
    "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS", "MO",
    "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA",
    "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY", "PR", "GU", "VI",
})
_CA_PROV_SET = frozenset({"AB", "BC", "MB", "NB", "NL", "NS", "NT", "NU", "ON", "PE", "QC", "SK", "YT"})


def _float_pos(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool) or val == "":
        return None
    try:
        num = float(str(val).replace(",", "").replace("$", "").strip())
        return num if num > 0 else None
    except ValueError:
        return None


async def extract_hireology(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip()
    if raw.startswith(("http://", "https://")):
        segs = [unquote(s) for s in urlparse(raw).path.split("/") if s]
        tenant = segs[0] if segs else ""
    else:
        tenant = unquote(raw.strip("/"))
    if not tenant:
        return 0, []
    q_tenant = quote(tenant, safe="-._~")
    api_url = f"https://api.hireology.com/v2/public/careers/{q_tenant}"
    all_items: List[Dict[str, Any]] = []
    page_size = 1000
    first_st = 0
    for page in range(1, 11):
        st, payload = await http.get_json(f"{api_url}?page={page}&page_size={page_size}")
        if page == 1:
            first_st = st
        if st != 200 or not isinstance(payload, dict):
            break
        batch = payload.get("data")
        if not isinstance(batch, list) or not batch:
            break
        all_items.extend(x for x in batch if isinstance(x, dict))
        expected = payload.get("count")
        if isinstance(expected, int) and len(all_items) >= expected:
            break
        if len(batch) < page_size:
            break

    if first_st != 200 and not all_items:
        return first_st, []

    ts_now = now_iso()
    extracted: List[Dict[str, Any]] = []
    seen = set()
    for it in all_items:
        jid = collapse(it.get("id"))
        title = collapse(it.get("name"))
        if not jid or not title or jid in seen:
            continue
        if collapse(it.get("status")).casefold() not in ("", "open"):
            continue
        seen.add(jid)
        org = it.get("organization") if isinstance(it.get("organization"), dict) else {}
        company = collapse(org.get("name")) or tenant.replace("-", " ").title()
        locs_raw = it.get("locations") if isinstance(it.get("locations"), list) else []
        rendered_locs: List[str] = []
        states = set()
        for l in locs_raw:
            if not isinstance(l, dict):
                continue
            st_c = collapse(l.get("state")).upper()
            if st_c:
                states.add(st_c)
            txt = ", ".join(p for p in (collapse(l.get("city")), st_c, collapse(l.get("zip_code"))) if p)
            if txt and txt not in rendered_locs:
                rendered_locs.append(txt)
        is_rem = it.get("remote") is True
        loc_str = "; ".join(rendered_locs) or ("Remote" if is_rem else "")
        cc = "US" if (states and states <= _US_STATES_SET) else ("CA" if (states and states <= _CA_PROV_SET) else "")
        comp = it.get("compensation") if isinstance(it.get("compensation"), dict) else {}
        if comp.get("is_comp_range") is True:
            sal_min = _float_pos(comp.get("comp_range_min"))
            sal_max = _float_pos(comp.get("comp_range_max"))
        else:
            single = _float_pos(comp.get("comp_single_amount"))
            sal_min = sal_max = single
        per = norm_period(comp.get("comp_period"))
        curr = "CAD" if cc == "CA" else ("USD" if cc == "US" else "")
        jf = it.get("job_family") if isinstance(it.get("job_family"), dict) else {}
        raw_dt = collapse(it.get("created_at"))
        apply_u = collapse(it.get("career_site_url")) or f"https://careers.hireology.com/{q_tenant}/{jid}/description"
        extracted.append(make_job_record(
            job_id=f"hireology:{tenant}:{jid}",
            platform="hireology",
            company_name=company,
            company_slug=tenant,
            title=title,
            location=loc_str,
            country_code=cc,
            apply_url=apply_u,
            department=collapse(jf.get("name")),
            employment_type=norm_employment_type(it.get("employment_status")),
            work_mode="Remote" if is_rem else "",
            posted_at=parse_to_iso(raw_dt),
            raw_timestamp=raw_dt,
            content=clean_html(it.get("job_description")) if full_content else "",
            date_source="hireology_api",
            salary_min=sal_min,
            salary_max=sal_max,
            salary_currency=curr if (sal_min or sal_max) else "",
            salary_period=per if (sal_min or sal_max) else "",
            extracted_at=ts_now,
        ))
    return 200, extracted


# ---------------------------------------------------------------------------
# 2 & 3. ApplicantPro + isolved Hire (identical platform on different hosts)
# ---------------------------------------------------------------------------
_AP_DOMAIN_ID_RE = re.compile(r"\bdomainId\s*:\s*([0-9]+)")
_AP_TITLE_RE = re.compile(r"<title>(.*?)</title>", re.I | re.S)


async def _extract_applicantpro_family(
    http: Any, slug_or_url: str, full_content: bool, *, platform: str, default_host: str
) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip()
    host = default_host
    if raw.startswith(("http://", "https://")):
        parsed = urlparse(raw)
        h = (parsed.hostname or "").lower()
        if not h:
            return 0, []
        parts = h.split(".", 1)
        tenant = parts[0]
        if len(parts) == 2:
            host = parts[1]
    else:
        tenant = raw.strip("/")
    if not tenant:
        return 0, []

    careers_url = f"https://{tenant}.{host}/jobs/"
    st, html_text, _ = await http.request_raw("GET", careers_url, headers={"Accept": "text/html"})
    if st != 200 or not html_text:
        return st, []
    md = _AP_DOMAIN_ID_RE.search(html_text)
    if not md:
        return 404, []
    domain_id = md.group(1)

    company = tenant.replace("-", " ").title()
    mt = _AP_TITLE_RE.search(html_text)
    if mt:
        t_clean = collapse(html_lib.unescape(mt.group(1)))
        t_clean = re.sub(r"^Job Listings\s*-\s*", "", t_clean, flags=re.I)
        t_clean = re.sub(r"\s+Jobs\s*$", "", t_clean, flags=re.I).strip()
        if t_clean:
            company = t_clean

    list_base = f"https://{tenant}.{host}/core/jobs/{domain_id}"
    q_url = f"{list_base}?{urlencode({'getParams': '{}'})}"
    l_st, payload = await http.get_json(q_url)
    if l_st != 200 or not isinstance(payload, dict) or payload.get("success") is not True:
        return l_st or 0, []
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    items = list(data.get("jobs") or [])
    expected = int(data.get("jobCount") or len(items))
    by_id: Dict[str, Dict[str, Any]] = {str(x.get("id")): x for x in items if isinstance(x, dict) and x.get("id")}

    # ApplicantPro caps a single query at 300 rows; fan out by stateId when needed.
    if expected > len(by_id) and len(items) >= 300:
        f_url = f"{list_base}/search-filters/all?domainId={domain_id}&showLocation=1"
        f_st, f_data = await http.get_json(f_url, max_retries=1)
        states = []
        if f_st == 200 and isinstance(f_data, dict):
            s_opts = ((f_data.get("data") or {}).get("stateId")) or f_data.get("stateId") or []
            if isinstance(s_opts, list):
                states = [o["id"] for o in s_opts if isinstance(o, dict) and o.get("id") not in (None, "")]
        for state_id in states[:30]:
            gp = json.dumps({"stateId": state_id}, separators=(",", ":"))
            p_st, p_data = await http.get_json(f"{list_base}?{urlencode({'getParams': gp})}", max_retries=0)
            if p_st == 200 and isinstance(p_data, dict):
                for x in (p_data.get("data") or {}).get("jobs") or []:
                    if isinstance(x, dict) and x.get("id"):
                        by_id.setdefault(str(x["id"]), x)
            if len(by_id) >= expected:
                break

    ts_now = now_iso()
    extracted: List[Dict[str, Any]] = []
    for jid, it in by_id.items():
        title = collapse(html_lib.unescape(str(it.get("title") or "")))
        if not title:
            continue
        city = collapse(it.get("city"))
        state = collapse(it.get("state"))
        iso3 = collapse(it.get("iso3")).upper()
        cc = {"USA": "US", "CAN": "CA", "GBR": "GB", "IND": "IN", "AUS": "AU"}.get(iso3, "")
        loc = ", ".join(p for p in (city, state, cc or iso3) if p)
        sal_min = _float_pos(it.get("minSalary"))
        sal_max = _float_pos(it.get("maxSalary"))
        per = norm_period(it.get("payTypeFrame") or it.get("payType"))
        curr = {"US": "USD", "CA": "CAD", "GB": "GBP", "IN": "INR", "AU": "AUD"}.get(cc, "")
        raw_dt = collapse(it.get("startDateRef"))
        extracted.append(make_job_record(
            job_id=f"{platform}:{tenant}:{jid}",
            platform=platform,
            company_name=company,
            company_slug=tenant,
            title=title,
            location=loc,
            country_code=cc,
            apply_url=f"https://{tenant}.{host}/jobs/{jid}",
            department=collapse(it.get("orgTitle")),
            employment_type=norm_employment_type(it.get("employmentType")),
            work_mode=norm_work_mode(it.get("workplaceType")),
            posted_at=parse_to_iso(raw_dt),
            raw_timestamp=raw_dt,
            date_source=f"{platform}_api",
            salary_min=sal_min,
            salary_max=sal_max,
            salary_currency=curr if (sal_min or sal_max) else "",
            salary_period=per if (sal_min or sal_max) else "",
            extracted_at=ts_now,
        ))

    if full_content and extracted:
        deadline = time.monotonic() + 12.0
        sem = asyncio.Semaphore(6)

        async def _enrich(rec: Dict[str, Any]) -> None:
            if time.monotonic() >= deadline:
                return
            jid = rec["job_id"].rsplit(":", 1)[-1]
            d_url = f"{list_base}/{jid}/job-details"
            async with sem:
                d_st, d_data = await http.get_json(d_url, max_retries=0)
            if d_st == 200 and isinstance(d_data, dict) and d_data.get("success") is True:
                dd = d_data.get("data") if isinstance(d_data.get("data"), dict) else {}
                raw_desc = dd.get("advertisingDescriptionHtml") or dd.get("description") or dd.get("advertisingDescription") or ""
                if raw_desc:
                    rec["content"] = clean_html(raw_desc)
                if not rec["posted_at"] and dd.get("startDateRef"):
                    rec["posted_at"] = parse_to_iso(dd["startDateRef"])
                    rec["raw_timestamp"] = str(dd["startDateRef"])

        await asyncio.gather(*(_enrich(r) for r in extracted[:40]), return_exceptions=True)
    return 200, extracted


async def extract_applicantpro(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    return await _extract_applicantpro_family(
        http, slug_or_url, full_content, platform="applicantpro", default_host="applicantpro.com"
    )


async def extract_isolved_hire(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    return await _extract_applicantpro_family(
        http, slug_or_url, full_content, platform="isolved_hire", default_host="isolvedhire.com"
    )


# ---------------------------------------------------------------------------
# 4. Paycor / Newton Software (1-call Atom XML feed)
# ---------------------------------------------------------------------------
_PAYCOR_NS = {"a": "http://www.w3.org/2005/Atom", "n": "http://www.newtonsoftware.com"}


async def extract_paycor(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip()
    if "clientId=" in raw:
        cid = (parse_qs(urlparse(raw).query).get("clientId") or [""])[0].strip()
    else:
        cid = raw.strip("/")
    if not cid:
        return 0, []
    feed_url = f"https://recruitingbypaycor.com/career/CareerAtomFeed.action?clientId={quote(cid, safe='')}"
    st, xml_text, _ = await http.request_raw("GET", feed_url, headers={"Accept": "application/atom+xml, application/xml, text/xml"})
    if st != 200 or not xml_text:
        return st, []
    root = parse_xml_safe(xml_text)
    if root is None or (not root.tag.endswith("}feed") and root.tag != "feed"):
        return 0, []
    company = collapse(html_lib.unescape(root.findtext("a:generator", default="", namespaces=_PAYCOR_NS))) or cid
    ts_now = now_iso()
    extracted: List[Dict[str, Any]] = []
    seen = set()
    for entry in root.findall("a:entry", namespaces=_PAYCOR_NS):
        jid = collapse(entry.findtext("a:id", default="", namespaces=_PAYCOR_NS))
        title = collapse(html_lib.unescape(entry.findtext("a:title", default="", namespaces=_PAYCOR_NS)))
        if not jid or not title or jid in seen:
            continue
        seen.add(jid)
        city = collapse(html_lib.unescape(entry.findtext("n:location", default="", namespaces=_PAYCOR_NS)))
        state = collapse(html_lib.unescape(entry.findtext("n:state", default="", namespaces=_PAYCOR_NS)))
        country = collapse(html_lib.unescape(entry.findtext("n:country", default="", namespaces=_PAYCOR_NS)))
        author = collapse(html_lib.unescape(entry.findtext("a:author/a:name", default="", namespaces=_PAYCOR_NS)))
        loc = ", ".join(p for p in (city, state, country) if p) or author
        dept = collapse(html_lib.unescape(entry.findtext("n:department", default="", namespaces=_PAYCOR_NS)))
        if not dept:
            cat_el = entry.find("a:category", namespaces=_PAYCOR_NS)
            if cat_el is not None:
                dept = collapse(cat_el.attrib.get("term"))
        sal_txt = collapse(html_lib.unescape(entry.findtext("n:salary", default="", namespaces=_PAYCOR_NS)))
        pub = collapse(entry.findtext("a:published", default="", namespaces=_PAYCOR_NS))
        upd = collapse(entry.findtext("a:updated", default="", namespaces=_PAYCOR_NS))
        raw_dt = pub or upd
        desc = clean_html(entry.findtext("a:summary", default="", namespaces=_PAYCOR_NS)) if full_content else ""
        extracted.append(make_job_record(
            job_id=f"paycor:{cid}:{jid}",
            platform="paycor",
            company_name=company,
            company_slug=cid,
            title=title,
            location=loc,
            country_code="US" if country.lower() in ("united states", "usa", "us") else "",
            apply_url=f"https://recruitingbypaycor.com/career/JobIntroduction.action?clientId={cid}&id={jid}",
            department=dept,
            work_mode="Remote" if "remote" in loc.lower() else "",
            posted_at=parse_to_iso(raw_dt),
            updated_at=parse_to_iso(upd),
            raw_timestamp=raw_dt,
            content=desc,
            date_source="paycor_atom",
            salary=sal_txt,
            extracted_at=ts_now,
        ))
    return 200, extracted


# ---------------------------------------------------------------------------
# 5. NEOGOV / GovernmentJobs (1-call RSS 2.0 feed)
# ---------------------------------------------------------------------------
_NEOGOV_NS = {"j": "http://www.neogov.com/namespaces/JobListing"}
_NEOGOV_JID_RE = re.compile(r"/jobs/(\d+)")


async def extract_neogov(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip()
    if raw.startswith(("http://", "https://")):
        qs = parse_qs(urlparse(raw).query)
        agency = (qs.get("agency") or [""])[0].strip()
        if not agency:
            m = re.search(r"/careers/([^/?#]+)", urlparse(raw).path)
            agency = m.group(1) if m else ""
    else:
        agency = raw.strip("/")
    if not agency:
        return 0, []
    feed_url = f"https://www.governmentjobs.com/SearchEngine/JobsFeed?agency={quote(agency, safe='')}"
    st, xml_text, _ = await http.request_raw("GET", feed_url, headers={"Accept": "application/rss+xml, application/xml, text/xml"})
    if st != 200 or not xml_text:
        return st, []
    root = parse_xml_safe(xml_text)
    if root is None:
        return 0, []
    local_root = root.tag.split("}", 1)[-1]
    if local_root == "Error":
        return 404, []
    channel = root.find("channel")
    if channel is None:
        return 404, []
    ch_title = re.sub(r"\s+Jobs\s*$", "", collapse(html_lib.unescape(channel.findtext("title") or "")), flags=re.I)
    company = ch_title or agency
    ts_now = now_iso()
    extracted: List[Dict[str, Any]] = []
    seen = set()
    for item in channel.findall("item"):
        link = collapse(item.findtext("link") or item.findtext("guid"))
        jid = collapse(item.findtext("j:jobId", default="", namespaces=_NEOGOV_NS))
        if not jid and link:
            mj = _NEOGOV_JID_RE.search(link)
            jid = mj.group(1) if mj else ""
        title = collapse(html_lib.unescape(item.findtext("title") or ""))
        if not jid or not title or jid in seen:
            continue
        seen.add(jid)
        loc = collapse(html_lib.unescape(item.findtext("j:location", default="", namespaces=_NEOGOV_NS)))
        sal_min = _float_pos(item.findtext("j:minimumSalary", default="", namespaces=_NEOGOV_NS))
        sal_max = _float_pos(item.findtext("j:maximumSalary", default="", namespaces=_NEOGOV_NS))
        if sal_min is not None and sal_max is not None and sal_min > sal_max:
            sal_min, sal_max = sal_max, sal_min
        raw_curr = collapse(item.findtext("j:salaryCurrency", default="", namespaces=_NEOGOV_NS)).upper()
        # jd-v13: never assume USD when currency is omitted; engine reads it from the job's country.
        curr = raw_curr if re.fullmatch(r"[A-Z]{3}", raw_curr) else ""
        per = norm_period(item.findtext("j:salaryInterval", default="", namespaces=_NEOGOV_NS))
        dept = collapse(html_lib.unescape(item.findtext("j:department", default="", namespaces=_NEOGOV_NS)))
        raw_dt = collapse(item.findtext("pubDate") or item.findtext("j:advertiseFromDateUTC", default="", namespaces=_NEOGOV_NS))
        desc = ""
        if full_content:
            parts: List[str] = []
            for tag in ("description", "j:examplesofduties", "j:qualifications", "j:supplementalinformation"):
                rp = item.findtext(tag, default="", namespaces=_NEOGOV_NS) if tag.startswith("j:") else (item.findtext(tag) or "")
                cleaned = clean_html(rp)
                if cleaned and cleaned not in parts:
                    parts.append(cleaned)
            desc = "\n\n".join(parts)[:25_000]
        extracted.append(make_job_record(
            job_id=f"neogov:{agency}:{jid}",
            platform="neogov",
            company_name=company,
            company_slug=agency,
            title=title,
            location=loc,
            country_code="US",
            apply_url=link if link.startswith(("http://", "https://")) else f"https://www.governmentjobs.com/careers/{agency}/jobs/{jid}",
            department=dept,
            employment_type=norm_employment_type(item.findtext("j:jobType", default="", namespaces=_NEOGOV_NS)),
            work_mode="Remote" if "remote" in loc.lower() else "",
            posted_at=parse_to_iso(raw_dt),
            raw_timestamp=raw_dt,
            content=desc,
            date_source="neogov_rss",
            salary_min=sal_min,
            salary_max=sal_max,
            salary_currency=curr,
            salary_period=per if (sal_min or sal_max) else "",
            extracted_at=ts_now,
        ))
    return 200, extracted


# ---------------------------------------------------------------------------
# 6. ClearCompany (data-site-id UUID -> careers-api.clearcompany.com/v1)
# ---------------------------------------------------------------------------
_CC_SITE_ID_RE = re.compile(
    r'\bdata-site-id\s*=\s*["\']([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})["\']',
    re.I,
)


async def extract_clearcompany(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip().rstrip("/")
    if not raw:
        return 0, []
    if raw.startswith(("http://", "https://")):
        site = [p for p in urlparse(raw).path.split("/") if p][0] if urlparse(raw).path.strip("/") else ""
        page_url = raw
    else:
        site = raw.strip("/")
        page_url = f"https://apply.clearcompany.com/{site}"
    if not site:
        return 0, []

    st, html_text, _ = await http.request_raw("GET", page_url, headers={"Accept": "text/html"})
    if st != 200 or not html_text:
        return st, []
    ms = _CC_SITE_ID_RE.search(html_text)
    if not ms:
        return 404, []
    site_id = ms.group(1)

    ts_now = now_iso()
    extracted: List[Dict[str, Any]] = []
    seen = set()
    deadline = time.monotonic() + 12.0
    for page_idx in range(25):  # up to 2,500 postings
        if time.monotonic() >= deadline:
            break
        api_url = f"https://careers-api.clearcompany.com/v1/{site_id}?pageIndex={page_idx}&pageSize=100"
        p_st, data = await http.get_json(api_url, max_retries=1)
        if p_st != 200 or not isinstance(data, dict):
            if page_idx == 0:
                return p_st or 0, []
            break
        rows = data.get("results") or []
        if not rows:
            break
        for row in rows:
            if not isinstance(row, dict):
                continue
            jid = collapse(row.get("id")).lower()
            title = collapse(row.get("positionTitle"))
            if not jid or not title or jid in seen:
                continue
            seen.add(jid)
            locs_raw = row.get("locations") if isinstance(row.get("locations"), list) else []
            loc_labels: List[str] = []
            cc_set = set()
            is_rem = False
            for lp in locs_raw:
                if not isinstance(lp, dict):
                    continue
                if lp.get("isRemote") is True:
                    is_rem = True
                cc_v = collapse(lp.get("country")).upper()
                if len(cc_v) == 2:
                    cc_set.add(cc_v)
                lbl = ", ".join(p for p in (collapse(lp.get("city")), collapse(lp.get("subdivision")), cc_v) if p)
                if lbl and lbl not in loc_labels:
                    loc_labels.append(lbl)
            loc_str = "; ".join(loc_labels) or collapse(row.get("location"))
            cc = next(iter(cc_set)) if len(cc_set) == 1 else ""
            sal_min = _float_pos(row.get("salaryRangeLow"))
            sal_max = _float_pos(row.get("salaryRangeHigh"))
            per = norm_period(row.get("salaryType")) if (sal_min or sal_max) else ""
            raw_dt = collapse(row.get("postedDate"))
            extracted.append(make_job_record(
                job_id=f"clearcompany:{site}:{jid}",
                platform="clearcompany",
                company_name=collapse(row.get("brandName")) or site.replace("-", " ").title(),
                company_slug=site,
                title=title,
                location=loc_str,
                country_code=cc,
                apply_url=f"https://apply.clearcompany.com/{site}?jobId={jid}",
                department=collapse(row.get("departmentName") or row.get("jobFunctionName")),
                work_mode="Remote" if is_rem else "",
                posted_at=parse_to_iso(raw_dt),
                raw_timestamp=raw_dt,
                content=clean_html(row.get("description")) if full_content else "",
                date_source="clearcompany_api",
                salary_min=sal_min,
                salary_max=sal_max,
                salary_currency="USD" if (cc == "US" and (sal_min or sal_max)) else "",
                salary_period=per,
                extracted_at=ts_now,
            ))
        total = data.get("totalCount")
        if isinstance(total, int) and (page_idx + 1) * 100 >= total:
            break
    return 200, extracted


# ---------------------------------------------------------------------------
# 7. Comeet (1-call COMPANY_DATA + COMPANY_POSITIONS_DATA inline JSON)
# ---------------------------------------------------------------------------
_COMEET_DATA_RE = re.compile(r"\b(COMPANY_DATA|COMPANY_POSITIONS_DATA)\s*=\s*")


async def extract_comeet(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip().rstrip("/")
    if raw.startswith(("http://", "https://")):
        segs = [s for s in urlparse(raw).path.split("/") if s]
        if len(segs) >= 3 and segs[0] == "jobs":
            company_slug, uid = segs[1].lower(), segs[2].upper()
        else:
            return 0, []
    elif "/" in raw:
        company_slug, _, uid = raw.partition("/")
        company_slug, uid = company_slug.lower().strip(), uid.upper().strip("/")
    else:
        return 0, []
    if not company_slug or not uid:
        return 0, []
    page_url = f"https://www.comeet.com/jobs/{company_slug}/{uid}"
    st, html_text, _ = await http.request_raw("GET", page_url, headers={"Accept": "text/html"}, follow_redirects=False)
    if st in (301, 302, 303, 307, 308):
        return 404, []
    if st != 200 or not html_text:
        return st, []
    found: Dict[str, Any] = {}
    dec = json.JSONDecoder()
    for m in _COMEET_DATA_RE.finditer(html_text):
        try:
            found[m.group(1)], _ = dec.raw_decode(html_text, m.end())
        except json.JSONDecodeError:
            continue
    positions = found.get("COMPANY_POSITIONS_DATA")
    comp_data = found.get("COMPANY_DATA") if isinstance(found.get("COMPANY_DATA"), dict) else {}
    if not isinstance(positions, list):
        return 0, []
    company = collapse(comp_data.get("name")) or company_slug.replace("-", " ").title()
    ts_now = now_iso()
    extracted: List[Dict[str, Any]] = []
    seen = set()
    for pos in positions:
        if not isinstance(pos, dict) or pos.get("is_internal") is True:
            continue
        p_uid = collapse(pos.get("uid"))
        title = collapse(pos.get("name"))
        url = collapse(pos.get("url_active_page") or pos.get("url_comeet_hosted_page"))
        if not p_uid or not title or not url.startswith("https://") or p_uid in seen:
            continue
        seen.add(p_uid)
        place = pos.get("location") if isinstance(pos.get("location"), dict) else {}
        loc = collapse(place.get("name")) or ", ".join(p for p in (collapse(place.get("city")), collapse(place.get("state")), collapse(place.get("country"))) if p)
        cc = collapse(place.get("country")).upper()
        cc = cc if len(cc) == 2 else ""
        wm = norm_work_mode(pos.get("workplace_type")) or ("Remote" if place.get("is_remote") is True else "")
        desc = ""
        if full_content:
            cf = pos.get("custom_fields") if isinstance(pos.get("custom_fields"), dict) else {}
            details = cf.get("details") if isinstance(cf.get("details"), list) else []
            parts: List[str] = []
            for d in sorted((x for x in details if isinstance(x, dict)), key=lambda x: x.get("order") if isinstance(x.get("order"), int) else 0):
                b = clean_html(d.get("value"))
                if b:
                    n = collapse(d.get("name"))
                    parts.append(f"{n}\n{b}" if n else b)
            desc = "\n\n".join(parts)[:25_000]
        raw_dt = collapse(pos.get("time_updated"))
        extracted.append(make_job_record(
            job_id=f"comeet:{uid}:{p_uid}",
            platform="comeet",
            company_name=company,
            company_slug=f"{company_slug}/{uid}",
            title=title,
            location=loc,
            country_code=cc,
            apply_url=url,
            department=collapse(pos.get("department")),
            employment_type=norm_employment_type(pos.get("employment_type")),
            work_mode=wm,
            posted_at=parse_to_iso(raw_dt),
            updated_at=parse_to_iso(raw_dt),
            raw_timestamp=raw_dt,
            content=desc,
            date_source="comeet_page",
            extracted_at=ts_now,
        ))
    return 200, extracted


# ---------------------------------------------------------------------------
# 8. Recruiterflow (jobsList embedded JSON + capped JSON-LD detail)
# ---------------------------------------------------------------------------
_RF_LIST_RE = re.compile(r"\bjobsList\s*=\s*")


async def extract_recruiterflow(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip().rstrip("/")
    if raw.startswith(("http://", "https://")):
        segs = [s for s in urlparse(raw).path.split("/") if s]
        slug = segs[0].lower() if segs else ""
    else:
        slug = raw.lower().strip("/")
    if not slug:
        return 0, []
    board_url = f"https://recruiterflow.com/{slug}/jobs"
    st, html_text, _ = await http.request_raw("GET", board_url, headers={"Accept": "text/html"})
    if st != 200 or not html_text:
        return st, []
    ml = _RF_LIST_RE.search(html_text)
    if not ml:
        return 0, []
    try:
        groups, _ = json.JSONDecoder().raw_decode(html_text, ml.end())
    except (ValueError, RecursionError):
        return 0, []
    if not isinstance(groups, dict):
        return 0, []

    company = slug.replace("-", " ").title()
    mc = re.search(r'<meta[^>]+(?:name|property)=["\']twitter:data2["\'][^>]+content=["\']([^"\']+)["\']', html_text, re.I)
    if mc and collapse(mc.group(1)):
        company = collapse(html_lib.unescape(mc.group(1)))

    by_id: Dict[str, Dict[str, Any]] = {}
    ts_now = now_iso()
    for name, buckets in groups.items():
        if not isinstance(buckets, list):
            continue
        for bucket in buckets:
            if not isinstance(bucket, list) or len(bucket) != 2 or not isinstance(bucket[1], list):
                continue
            label, items = bucket
            dept = collapse(label) if name == "department" else ""
            for it in items:
                if not isinstance(it, dict):
                    continue
                jid = collapse(it.get("job_id"))
                if not re.fullmatch(r"\d+", jid):
                    continue
                if jid not in by_id:
                    title = collapse(it.get("job_name"))
                    if not title:
                        continue
                    loc = collapse(it.get("details"))
                    is_rem = loc.casefold() == "remote"
                    wm = norm_work_mode(it.get("remote_type")) or ("Remote" if is_rem else "")
                    raw_dt = collapse(it.get("last_opened"))
                    by_id[jid] = make_job_record(
                        job_id=f"recruiterflow:{slug}:{jid}",
                        platform="recruiterflow",
                        company_name=company,
                        company_slug=slug,
                        title=title,
                        location="" if is_rem else loc,
                        apply_url=f"{board_url}/{jid}",
                        department=dept,
                        employment_type=norm_employment_type(it.get("employment_type")),
                        work_mode=wm,
                        posted_at=parse_to_iso(raw_dt),
                        raw_timestamp=raw_dt,
                        date_source="recruiterflow_page",
                        extracted_at=ts_now,
                    )
                elif dept and not by_id[jid]["department"]:
                    by_id[jid]["department"] = dept

    extracted = list(by_id.values())
    if full_content and extracted:
        deadline = time.monotonic() + 12.0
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
# 9. Jibe (iCIMS Career Sites: GET https://{host}/api/jobs?page=N&limit=100)
# ---------------------------------------------------------------------------
async def extract_jibe(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip()
    if raw.startswith(("http://", "https://")):
        host = (urlparse(raw).hostname or "").lower()
    else:
        host = raw.split("/", 1)[0].lower()
    if not host:
        return 0, []
    base_url = f"https://{host}"
    api_base = f"{base_url}/api/jobs"
    company_fallback = host.split(".")[0].replace("-", " ").title()
    ts_now = now_iso()
    deadline = time.monotonic() + 12.0
    jobs: Dict[str, Dict[str, Any]] = {}
    first_st = 0

    def _absorb(entries: List[Any]) -> int:
        added = 0
        for entry in entries:
            data = entry.get("data") if isinstance(entry, dict) else None
            if not isinstance(data, dict):
                continue
            slug_id = collapse(data.get("slug") or data.get("req_id"))
            title = collapse(data.get("title"))
            if not slug_id or not title:
                continue
            if ";" in title:
                parts = [p.strip() for p in title.split(";")]
                if parts[0] and all(p == parts[0] for p in parts[1:]):
                    title = parts[0]
            if slug_id in jobs:
                continue
            lang = collapse(data.get("language"))
            u = f"{base_url}/jobs/{quote(slug_id, safe='')}" + (f"?lang={quote(lang, safe='-')}" if lang else "")
            cc = collapse(data.get("country_code") or data.get("country")).upper()
            if cc in ("UNITED STATES", "USA"):
                cc = "US"
            elif len(cc) != 2:
                cc = ""
            loc = ", ".join(p for p in (collapse(data.get("city")), collapse(data.get("state")), cc) if p) or collapse(data.get("full_location") or data.get("location_name"))
            cats = [collapse(c.get("name")) for c in (data.get("categories") or []) if isinstance(c, dict) and collapse(c.get("name"))]
            raw_dt = collapse(data.get("posted_date"))
            jobs[slug_id] = make_job_record(
                job_id=f"jibe:{host}:{slug_id}",
                platform="jibe",
                company_name=collapse(data.get("hiring_organization")) or company_fallback,
                company_slug=host,
                title=title,
                location=loc,
                country_code=cc,
                apply_url=u,
                department=cats[0] if cats else "",
                employment_type=norm_employment_type(data.get("employment_type")),
                work_mode="Remote" if "remote" in loc.lower() else "",
                posted_at=parse_to_iso(raw_dt),
                raw_timestamp=raw_dt,
                content=clean_html(data.get("description")) if full_content else "",
                date_source="jibe_api",
                extracted_at=ts_now,
            )
            added += 1
        return added

    async def _walk(extra_params: Dict[str, str], max_pages: int = 12) -> Tuple[int, int, bool]:
        nonlocal first_st
        total = 0
        hit_cap = False
        for page in range(1, max_pages + 1):
            if time.monotonic() >= deadline:
                break
            q = {"page": page, "limit": 100, "internal": "false", **extra_params}
            st, payload = await http.get_json(f"{api_base}?{urlencode(q)}", max_retries=1)
            if not extra_params and page == 1:
                first_st = st
            if st != 200 or not isinstance(payload, dict):
                return st, total, hit_cap
            total = int(payload.get("totalCount") or total or 0)
            batch = payload.get("jobs") or []
            if not batch:
                break
            added = _absorb(batch)
            # Some Jibe sites repeat the last page once past their paging cap.
            if added * 2 < len(batch) and page > 1:
                hit_cap = True
                break
            if len(jobs) >= total or len(batch) < 100:
                break
        return 200, total, hit_cap

    st0, total, hit_cap = await _walk({})
    if first_st != 200 and not jobs:
        return first_st, []
    # Retry descending title order if site capped pagination before totalCount.
    if hit_cap and len(jobs) < total and time.monotonic() < deadline:
        await _walk({"sortBy": "title", "descending": "true"}, max_pages=10)
    return 200, list(jobs.values())


# ---------------------------------------------------------------------------
# 10. JobScore (1-call JSON feed; compensation in minor currency units / cents)
# ---------------------------------------------------------------------------
def _minor_to_major(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool) or val == "":
        return None
    try:
        n = float(val)
        return round(n / 100.0, 2) if n > 0 else None
    except (TypeError, ValueError):
        return None


async def extract_jobscore(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip().rstrip("/")
    if raw.startswith(("http://", "https://")):
        m = re.search(r"/(?:careers|jobs)/([^/?#]+)", urlparse(raw).path)
        slug = m.group(1) if m else ""
    else:
        slug = raw.strip("/")
    if not slug:
        return 0, []
    feed_url = f"https://careers.jobscore.com/jobs/{quote(slug, safe='')}/feed.json"
    st, payload = await http.get_json(feed_url)
    if st != 200 or not isinstance(payload, dict):
        return st, []
    feed_co = collapse(payload.get("name") or payload.get("company_name")) or slug.replace("-", " ").title()
    items = payload.get("jobs") or []
    ts_now = now_iso()
    extracted: List[Dict[str, Any]] = []
    seen = set()
    for it in items:
        if not isinstance(it, dict):
            continue
        jid = collapse(it.get("id"))
        title = collapse(it.get("title"))
        if not jid or not title or jid in seen:
            continue
        seen.add(jid)
        loc = collapse(it.get("location")) or ", ".join(p for p in (collapse(it.get("city")), collapse(it.get("state")), collapse(it.get("country"))) if p)
        cc_raw = collapse(it.get("country")).upper()
        cc = cc_raw if (len(cc_raw) == 2 and cc_raw.isalpha()) else ("US" if cc_raw in ("UNITED STATES", "USA") else "")
        sal_min = _minor_to_major(it.get("public_salary_minimum"))
        sal_max = _minor_to_major(it.get("public_salary_maximum"))
        curr = collapse(it.get("currency_code")).upper()
        per = norm_period(it.get("public_compensation_interval"))
        raw_dt = collapse(it.get("opened_date") or it.get("created_on"))
        rem_raw = collapse(it.get("remote"))
        wm = norm_work_mode(rem_raw)
        if not wm and it.get("remote") is True:
            wm = "Remote"
        extracted.append(make_job_record(
            job_id=f"jobscore:{slug}:{jid}",
            platform="jobscore",
            company_name=collapse(it.get("company_name")) or feed_co,
            company_slug=slug,
            title=title,
            location=loc,
            country_code=cc,
            apply_url=collapse(it.get("detail_url")) or f"https://careers.jobscore.com/careers/{slug}/jobs/{jid}",
            department=collapse(it.get("department")),
            employment_type=norm_employment_type(it.get("job_type")),
            work_mode=wm,
            posted_at=parse_to_iso(raw_dt),
            updated_at=parse_to_iso(it.get("last_updated_date")),
            raw_timestamp=raw_dt,
            content=clean_html(it.get("description")) if full_content else "",
            date_source="jobscore_json",
            salary=collapse(it.get("formatted_public_compensation")),
            salary_min=sal_min,
            salary_max=sal_max,
            salary_currency=curr if (len(curr) == 3 and (sal_min or sal_max)) else "",
            salary_period=per if (sal_min or sal_max) else "",
            extracted_at=ts_now,
        ))
    return 200, extracted


# ---------------------------------------------------------------------------
# 11. Crelate (1-call RSS 2.0 feed with crelate: extensions)
# ---------------------------------------------------------------------------
_CRELATE_CODE_RE = re.compile(r"/job/([^/?#]+)")


async def extract_crelate(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip().rstrip("/")
    if raw.startswith(("http://", "https://")):
        m = re.search(r"/portal/([^/?#]+)", urlparse(raw).path)
        org = m.group(1) if m else ""
    else:
        org = raw.strip("/")
    if not org:
        return 0, []
    feed_url = f"https://jobs.crelate.com/portal/{quote(org, safe='')}/rss"
    st, xml_text, _ = await http.request_raw("GET", feed_url, headers={"Accept": "application/rss+xml, application/xml, text/xml"})
    if st != 200 or not xml_text:
        return st, []
    root = parse_xml_safe(xml_text)
    if root is None or root.tag.split("}", 1)[-1] != "rss":
        return 0, []
    channel = root.find("channel")
    if channel is None:
        return 404, []
    ch_title = re.sub(r"\s+Jobs\s+Feed\s*$", "", collapse(html_lib.unescape(channel.findtext("title") or "")), flags=re.I)
    company = ch_title or org.replace("-", " ").title()
    ts_now = now_iso()
    extracted: List[Dict[str, Any]] = []
    seen = set()
    for item in channel.findall("item"):
        fields: Dict[str, str] = {}
        for child in item:
            local = child.tag.split("}", 1)[-1]
            val = (child.text or "").strip()
            if val and local not in fields:
                fields[local] = val
        link = fields.get("link") or fields.get("guid") or ""
        mc = _CRELATE_CODE_RE.search(link)
        jid = mc.group(1) if mc else fields.get("jobNumber", "")
        title = collapse(html_lib.unescape(fields.get("title") or ""))
        if not jid or not title or jid in seen:
            continue
        seen.add(jid)
        loc = collapse(html_lib.unescape(fields.get("location") or ""))
        raw_dt = fields.get("pubDate") or fields.get("updated") or ""
        extracted.append(make_job_record(
            job_id=f"crelate:{org}:{jid}",
            platform="crelate",
            company_name=company,
            company_slug=org,
            title=title,
            location=loc,
            apply_url=link if link.startswith(("http://", "https://")) else f"https://jobs.crelate.com/portal/{org}/job/{jid}",
            department=collapse(html_lib.unescape(fields.get("category") or "")),
            work_mode="Remote" if "remote" in loc.lower() else "",
            posted_at=parse_to_iso(raw_dt),
            raw_timestamp=raw_dt,
            content=clean_html(fields.get("description") or "") if full_content else "",
            date_source="crelate_rss",
            extracted_at=ts_now,
        ))
    return 200, extracted
