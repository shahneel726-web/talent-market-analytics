#!/usr/bin/env python3
"""
Universal Multi-Platform ATS Live Job Extractor.

Extracts live job postings and precise posting timestamps across all major ATS platforms:
- Greenhouse
- Lever
- Ashby
- Workable
- SmartRecruiters
- Recruitee
- Breezy HR
- Rippling
- BambooHR
- Pinpoint

Features:
- High-concurrency async fetching with per-host rate limiting (prevents 429s).
- Direct extraction of exact job publication & update timestamps.
- Normalized ISO 8601 UTC timestamps + raw timestamp preservation.
- Resilient SQLite storage + automated CSV export.
- Can ingest single slug, platform-specific CSVs, or master multi-ATS CSVs.
"""

import sys
import os
import csv
import json
import asyncio
import argparse
import sqlite3
import html
import html as html_lib  # for functions whose parameter is named `html`
import re
import time
import random
import email.utils
import glob
from datetime import datetime, timezone, timedelta
from urllib.parse import urlparse, urlunparse, urljoin, parse_qs, urlencode, quote, unquote
from xml.etree import ElementTree as ET
from typing import List, Dict, Any, Optional, Tuple
from collections import defaultdict

try:
    import aiohttp
    HAS_AIOHTTP = True
except ImportError:
    HAS_AIOHTTP = False

try:
    from bs4 import BeautifulSoup
    HAS_BS4 = True
except ImportError:
    HAS_BS4 = False

# Ensure local packages (scrapers, matching) are importable
_CURR_DIR = os.path.dirname(os.path.abspath(__file__))
if _CURR_DIR not in sys.path:
    sys.path.insert(0, _CURR_DIR)

try:
    from scrapers.job_extraction.engine import extract_job
    from scrapers.job_extraction.jd_enricher import parse_salary, detect_work_mode
    from matching.jd_facts import extract_jd_facts
    HAS_ENRICHMENT = True
except Exception as e:
    HAS_ENRICHMENT = False
    print(f"Notice: JD Enrichment engine disabled: {e}", file=sys.stderr)


# US State identification regex & sets
US_STATES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California",
    "CO": "Colorado", "CT": "Connecticut", "DE": "Delaware", "FL": "Florida", "GA": "Georgia",
    "HI": "Hawaii", "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "IA": "Iowa",
    "KS": "Kansas", "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine", "MD": "Maryland",
    "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota", "MS": "Mississippi", "MO": "Missouri",
    "MT": "Montana", "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire", "NJ": "New Jersey",
    "NM": "New Mexico", "NY": "New York", "NC": "North Carolina", "ND": "North Dakota", "OH": "Ohio",
    "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania", "RI": "Rhode Island", "SC": "South Carolina",
    "SD": "South Dakota", "TN": "Tennessee", "TX": "Texas", "UT": "Utah", "VT": "Vermont",
    "VA": "Virginia", "WA": "Washington", "WV": "West Virginia", "WI": "Wisconsin", "WY": "Wyoming",
    "DC": "District of Columbia", "PR": "Puerto Rico",
}
US_STATE_CODES = set(US_STATES.keys())
US_STATE_NAMES = {name.lower(): code for code, name in US_STATES.items()}

US_CITIES_SAMPLE = {
    "new york", "san francisco", "los angeles", "chicago", "austin", "seattle", "boston",
    "denver", "atlanta", "dallas", "houston", "san diego", "san jose", "miami", "philadelphia",
    "phoenix", "portland", "salt lake city", "raleigh", "charlotte", "minneapolis", "nashville"
}

NON_US_COUNTRIES = {
    "united kingdom", "london", "canada", "germany", "berlin", "france", "paris",
    "spain", "madrid", "barcelona", "italy", "milan", "rome", "india", "bangalore",
    "hyderabad", "pune", "mumbai", "delhi", "australia", "sydney", "melbourne",
    "netherlands", "amsterdam", "brazil", "poland", "warsaw", "ukraine", "kyiv",
    "denmark", "copenhagen", "sweden", "stockholm", "finland", "helsinki",
    "ireland", "dublin", "japan", "tokyo", "singapore", "mexico", "austria", "vienna",
    "belgium", "antwerp", "brussels", "greece", "athens", "portugal", "lisbon",
    "switzerland", "zurich", "norway", "oslo", "czech", "prague", "philippines",
    "manila", "argentina", "buenos aires", "colombia", "bogota", "chile", "santiago",
    "israel", "tel aviv", "new zealand", "auckland", "south africa", "emea", "apac", "latam"
}


def is_us_location(loc_input: Any, extra_text: str = "") -> bool:
    """
    Robust heuristic to determine if a job is US-based or US-Remote.
    Checks location string, job title, and office names.
    """
    if isinstance(loc_input, dict):
        loc_str = " ".join(str(v) for v in loc_input.values() if v)
    else:
        loc_str = str(loc_input or "")

    clean = loc_str.lower().strip()
    combined = f"{loc_str} {extra_text}".lower().strip()

    # If explicitly foreign and doesn't mention US
    has_foreign = any(re.search(r"\b" + re.escape(fc) + r"\b", combined) for fc in NON_US_COUNTRIES)
    has_explicit_us = any(u in combined for u in ["united states", ", us", "usa", "(us)", "- us", "us -"])

    if has_foreign and not has_explicit_us:
        return False

    # Direct US indicators
    if clean in ("us", "usa", "united states", "united states of america") or clean.startswith("us-"):
        return True
    if has_explicit_us or re.search(r"\bus-[a-z]{2}\b", combined):
        return True
    if any(tag in combined for tag in ["us remote", "remote - us", "remote, us", "remote (us)", "remote us"]):
        return True

    # Generic remote for US companies (without non-US tags)
    if clean in ("remote", "work from home", "anywhere"):
        return True

    # State code pattern e.g. "San Francisco, CA" or "Austin, TX"
    match = re.search(r",\s*([a-zA-Z]{2})(?:\s+|$|\b)", combined)
    if match:
        code = match.group(1).upper()
        if code in US_STATE_CODES:
            return True

    # State name match
    for st_name in US_STATE_NAMES:
        if re.search(r"\b" + re.escape(st_name) + r"\b", combined):
            return True

    # Major US tech cities
    for city in US_CITIES_SAMPLE:
        if re.search(r"\b" + re.escape(city) + r"\b", combined):
            return True

    return False


_EXPLICIT_ISO_US = {"US", "USA", "UNITED STATES", "UNITED STATES OF AMERICA"}


def _is_us_job(loc_input: Any, extra_text: str = "", country_code: str = "") -> bool:
    """Strict US check that avoids marking non-US remote jobs (e.g. 'Remote, Germany') as US."""
    cc = str(country_code or "").strip().upper()
    if cc:
        if cc in _EXPLICIT_ISO_US:
            return True
        if len(cc) in (2, 3) and cc.isalpha():
            # Non-US country code wins unless the location/title explicitly mentions US.
            combined = f"{loc_input or ''} {extra_text or ''}".lower()
            return any(u in combined for u in ("united states", ", us", "usa", "(us)", "- us", "us -"))
    return is_us_location(loc_input, extra_text=extra_text)


INDIA_CITIES_SAMPLE = {
    "bengaluru", "bangalore", "hyderabad", "pune", "mumbai", "delhi", "new delhi",
    "gurgaon", "gurugram", "noida", "greater noida", "chennai", "kolkata", "ahmedabad",
    "jaipur", "kochi", "coimbatore", "chandigarh", "indore", "surat", "vadodara",
    "nagpur", "visakhapatnam", "vizag", "thiruvananthapuram", "trivandrum", "bhopal",
    "patna", "lucknow", "bhubaneswar", "mysore", "mysuru", "faridabad", "ghaziabad",
    "navi mumbai", "secunderabad", "mohali"
}

INDIA_STATES = {
    "karnataka", "telangana", "maharashtra", "tamil nadu", "delhi", "haryana",
    "uttar pradesh", "gujarat", "west bengal", "kerala", "rajasthan",
    "madhya pradesh", "punjab", "andhra pradesh", "odisha", "bihar", "assam", "goa",
    "in-ka", "in-mh", "in-ts", "in-tn", "in-dl", "in-hr", "in-up", "in-gj", "in-wb", "in-kl"
}


def is_india_location(loc_input: Any, extra_text: str = "") -> bool:
    """
    Robust heuristic to determine if a job is India-based or India-Remote.
    Checks location string, job title, and office names.
    """
    if isinstance(loc_input, dict):
        loc_str = " ".join(str(v) for v in loc_input.values() if v)
    else:
        loc_str = str(loc_input or "")

    clean = loc_str.lower().strip()
    combined = f"{loc_str} {extra_text}".lower().strip()

    # Direct India indicators
    if clean in ("in", "ind", "india") or clean.startswith("in-") or clean.endswith("-in"):
        return True
    if any(tag in combined for tag in [
        "india", ", in", "(in)", "- in", "in -", "in, ", "/ in", "remote - india",
        "india remote", "remote, india", "remote (india)", "anywhere in india"
    ]):
        return True

    # Major Indian tech cities
    for city in INDIA_CITIES_SAMPLE:
        if re.search(r"\b" + re.escape(city) + r"\b", combined):
            return True

    # Major Indian states
    for st in INDIA_STATES:
        if re.search(r"\b" + re.escape(st) + r"\b", combined):
            return True

    return False


def parse_to_iso(val: Any) -> str:
    """Standardizes various ATS timestamp formats into an ISO 8601 UTC string."""
    if not val:
        return ""
    # Epoch timestamps: seconds (~1e9..1e10, e.g. Eightfold/Gem) vs ms (>=1e11, e.g. Lever)
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        if val <= 0:
            return ""
        try:
            sec = val / 1000.0 if val >= 1e11 else float(val)
            return datetime.fromtimestamp(sec, tz=timezone.utc).isoformat()
        except Exception:
            return ""

    s = str(val).strip()
    if not s:
        return ""

    # Recruitee format: "2026-09-23 19:02:33 UTC"
    if s.endswith(" UTC"):
        s = s[:-4].replace(" ", "T") + "Z"

    # Try ISO parser
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except Exception:
        # Match YYYY-MM-DD
        m = re.match(r"^(\d{4}-\d{2}-\d{2})", s)
        if m:
            try:
                dt = datetime.fromisoformat(m.group(1)).replace(tzinfo=timezone.utc)
                return dt.isoformat()
            except Exception:
                pass

        # RFC 2822 / HTTP-date / RSS pubDate (e.g. "Tue, 13 Oct 2026 10:00:00 +0000")
        if "," in s or re.search(r"\b[A-Za-z]{3}\s+\d{4}\b", s):
            try:
                dt = email.utils.parsedate_to_datetime(s)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt.astimezone(timezone.utc).isoformat()
            except Exception:
                pass

        # Common English human dates (e.g. ApplicantPro / isolved Hire "Aug 04, 2026" or "04-Aug-2026")
        if re.fullmatch(r"[A-Za-z]{3,9}\.?\s+\d{1,2},?\s+\d{4}", s):
            s_norm = s.replace(".", "").replace(",", "")
            for fmt in ("%b %d %Y", "%B %d %Y"):
                try:
                    dt = datetime.strptime(s_norm, fmt).replace(tzinfo=timezone.utc)
                    return dt.isoformat()
                except ValueError:
                    continue
        if re.fullmatch(r"\d{1,2}[-\s][A-Za-z]{3,9}\.?[-\s]\d{4}", s):
            s_norm = re.sub(r"[-\s]+", " ", s.replace(".", "")).strip()
            for fmt in ("%d %b %Y", "%d %B %Y"):
                try:
                    dt = datetime.strptime(s_norm, fmt).replace(tzinfo=timezone.utc)
                    return dt.isoformat()
                except ValueError:
                    continue

        # Relative dates (e.g. Workday "Posted Today", "Posted Yesterday", "Posted 3 Days Ago")
        # Open-ended buckets like "Posted 30+ Days Ago" carry no exact date — return "".
        low = s.lower()
        today_utc = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        if re.fullmatch(r"(?:posted\s+)?(?:today|just\s+now)", low):
            return today_utc.isoformat()
        if re.fullmatch(r"(?:posted\s+)?yesterday", low):
            return (today_utc - timedelta(days=1)).isoformat()
        if re.match(r"^(?:posted\s+)?\d+\+\s+days?\s+ago$", low):
            return ""
        m_days = re.match(r"^(?:posted\s+)?(\d+)\s+days?\s+ago$", low)
        if m_days:
            return (today_utc - timedelta(days=int(m_days.group(1)))).isoformat()
        m_hours = re.match(r"^(?:posted\s+)?(\d+)\s+hours?\s+ago$", low)
        if m_hours:
            return (datetime.now(timezone.utc) - timedelta(hours=int(m_hours.group(1)))).isoformat()

        return s


def clean_html(raw_html: str) -> str:
    """Unescapes HTML entities and strips basic tags for plaintext storage."""
    if not raw_html:
        return ""
    unescaped = html.unescape(raw_html)
    # Strip scripts & styles
    clean = re.sub(r"<(script|style)[^>]*>.*?</\1>", "", unescaped, flags=re.DOTALL | re.IGNORECASE)
    # Convert <br>, <p>, <li> to newlines
    clean = re.sub(r"<(?:br|p|li|tr)[^>]*>", "\n", clean, flags=re.IGNORECASE)
    # Strip remaining HTML tags
    clean = re.sub(r"<[^>]+>", "", clean)
    # Collapse multiple whitespaces
    clean = re.sub(r"[ \t]+", " ", clean)
    clean = re.sub(r"\n\s*\n+", "\n\n", clean)
    return clean.strip()


class AsyncHTTPClient:
    """Asynchronous HTTP client with per-host token pacing, circuit-breaker backoff on 429, and exponential jitter."""
    def __init__(
        self,
        concurrency: int = 80,
        per_host_concurrency: int = 15,
        min_host_interval: float = 0.03,  # Up to 33 req/sec per host
        timeout: float = 12.0,
    ):
        self.semaphore = asyncio.Semaphore(concurrency)
        self.per_host_concurrency = per_host_concurrency
        self.min_host_interval = min_host_interval
        self.timeout = timeout
        self._host_semaphores: Dict[str, asyncio.Semaphore] = {}
        self._host_locks: Dict[str, asyncio.Lock] = {}
        self._host_last_request_time: Dict[str, float] = {}
        self._host_cooldown_until: Dict[str, float] = {}
        self._session = None

    def _get_host(self, url: str) -> str:
        try:
            return (urlparse(url).hostname or "default").lower()
        except Exception:
            return "default"

    def _get_host_sem(self, host: str) -> asyncio.Semaphore:
        if host not in self._host_semaphores:
            self._host_semaphores[host] = asyncio.Semaphore(self.per_host_concurrency)
        return self._host_semaphores[host]

    def _get_host_lock(self, host: str) -> asyncio.Lock:
        if host not in self._host_locks:
            self._host_locks[host] = asyncio.Lock()
        return self._host_locks[host]

    async def _wait_for_host(self, host: str):
        """Enforces host-wide cooldowns on 429 and paces inter-request intervals."""
        # 1. Cooldown check: if host encountered a 429/503, wait until cooldown expires (outside lock)
        now = time.monotonic()
        cooldown = self._host_cooldown_until.get(host, 0.0)
        if now < cooldown:
            wait_s = cooldown - now + random.uniform(0.1, 0.3)
            await asyncio.sleep(wait_s)

        # 2. Minimum inter-request pacing
        lock = self._get_host_lock(host)
        async with lock:
            now = time.monotonic()
            last_time = self._host_last_request_time.get(host, 0.0)
            elapsed = now - last_time
            if elapsed < self.min_host_interval:
                await asyncio.sleep(self.min_host_interval - elapsed)
            self._host_last_request_time[host] = time.monotonic()

    def _parse_retry_after(self, retry_after_val: Optional[str]) -> Optional[float]:
        if not retry_after_val:
            return None
        val_str = str(retry_after_val).strip()
        # Check integer seconds
        try:
            return max(1.0, float(val_str))
        except ValueError:
            pass
        # Check HTTP-date format
        try:
            dt = email.utils.parsedate_to_datetime(val_str)
            now_dt = datetime.now(timezone.utc)
            diff = (dt - now_dt).total_seconds()
            return max(1.0, diff)
        except Exception:
            return None

    async def __aenter__(self):
        if HAS_AIOHTTP:
            timeout_cfg = aiohttp.ClientTimeout(total=self.timeout)
            connector = aiohttp.TCPConnector(
                limit=self.semaphore._value,
                limit_per_host=self.per_host_concurrency,
                ssl=False,
                ttl_dns_cache=300,
            )
            self._session = aiohttp.ClientSession(
                timeout=timeout_cfg,
                connector=connector,
                headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"},
            )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._session:
            await self._session.close()

    async def get_json(self, url: str, headers: Optional[Dict[str, str]] = None, max_retries: int = 2) -> Tuple[int, Any]:
        """Performs async GET and parses JSON with host-wide circuit breaker and exponential jitter on 429/503."""
        host = self._get_host(url)
        host_sem = self._get_host_sem(host)

        req_headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}
        if headers:
            req_headers.update(headers)

        for attempt in range(max_retries + 1):
            async with self.semaphore:
                async with host_sem:
                    await self._wait_for_host(host)

                    if not HAS_AIOHTTP or not self._session:
                        import urllib.request
                        try:
                            req = urllib.request.Request(url, headers=req_headers)
                            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                                status = resp.status
                                data = json.loads(resp.read().decode("utf-8", errors="ignore"))
                                return status, data
                        except urllib.error.HTTPError as e:
                            if e.code in (429, 503) and attempt < max_retries:
                                retry_after = self._parse_retry_after(e.headers.get("Retry-After"))
                                backoff = retry_after or (1.5 * (2 ** attempt) + random.uniform(0.3, 1.0))
                                backoff = min(6.0, max(1.5, backoff))
                                self._host_cooldown_until[host] = time.monotonic() + backoff
                                await asyncio.sleep(backoff)
                                continue
                            return e.code, None
                        except Exception:
                            return 0, None

                    try:
                        async with self._session.get(url, headers=headers) as resp:
                            if resp.status == 200:
                                try:
                                    data = await resp.json(content_type=None)
                                    return 200, data
                                except Exception:
                                    text = await resp.text()
                                    return 200, json.loads(text)
                            elif resp.status in (429, 503) and attempt < max_retries:
                                retry_after = self._parse_retry_after(resp.headers.get("Retry-After"))
                                backoff = retry_after or (1.5 * (2 ** attempt) + random.uniform(0.3, 1.0))
                                backoff = min(6.0, max(1.5, backoff))
                                self._host_cooldown_until[host] = time.monotonic() + backoff
                                await asyncio.sleep(backoff)
                                continue
                            else:
                                return resp.status, None
                    except (asyncio.TimeoutError, aiohttp.ClientError):
                        # Fail-fast on dead/unresponsive hosts: do not retry dead domains!
                        return 0, None
                    except Exception:
                        return 0, None
        return 0, None

    async def get_text(self, url: str, headers: Optional[Dict[str, str]] = None, max_retries: int = 2) -> Tuple[int, Optional[str]]:
        """Performs async GET and returns raw text / HTML with host pacing and circuit breaker."""
        host = self._get_host(url)
        host_sem = self._get_host_sem(host)

        req_headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}
        if headers:
            req_headers.update(headers)

        for attempt in range(max_retries + 1):
            async with self.semaphore:
                async with host_sem:
                    await self._wait_for_host(host)

                    if not HAS_AIOHTTP or not self._session:
                        import urllib.request
                        try:
                            req = urllib.request.Request(url, headers=req_headers)
                            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                                return resp.status, resp.read().decode("utf-8", errors="ignore")
                        except urllib.error.HTTPError as e:
                            if e.code in (429, 503) and attempt < max_retries:
                                retry_after = self._parse_retry_after(e.headers.get("Retry-After"))
                                backoff = retry_after or (1.5 * (2 ** attempt) + random.uniform(0.3, 1.0))
                                backoff = min(6.0, max(1.5, backoff))
                                self._host_cooldown_until[host] = time.monotonic() + backoff
                                await asyncio.sleep(backoff)
                                continue
                            return e.code, None
                        except Exception:
                            return 0, None

                    try:
                        async with self._session.get(url, headers=headers) as resp:
                            if resp.status == 200:
                                text = await resp.text()
                                return 200, text
                            elif resp.status in (429, 503) and attempt < max_retries:
                                retry_after = self._parse_retry_after(resp.headers.get("Retry-After"))
                                backoff = retry_after or (1.5 * (2 ** attempt) + random.uniform(0.3, 1.0))
                                backoff = min(6.0, max(1.5, backoff))
                                self._host_cooldown_until[host] = time.monotonic() + backoff
                                await asyncio.sleep(backoff)
                                continue
                            else:
                                return resp.status, None
                    except (asyncio.TimeoutError, aiohttp.ClientError):
                        return 0, None
                    except Exception:
                        return 0, None
        return 0, None

    async def post_json(self, url: str, json_data: Any, headers: Optional[Dict[str, str]] = None, max_retries: int = 2) -> Tuple[int, Any]:
        """Performs async POST and parses JSON with host pacing and circuit breaker."""
        host = self._get_host(url)
        host_sem = self._get_host_sem(host)

        req_headers = {
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        }
        if headers:
            req_headers.update(headers)

        for attempt in range(max_retries + 1):
            async with self.semaphore:
                async with host_sem:
                    await self._wait_for_host(host)

                    if not HAS_AIOHTTP or not self._session:
                        import urllib.request
                        try:
                            payload = json.dumps(json_data).encode("utf-8")
                            req = urllib.request.Request(
                                url,
                                data=payload,
                                headers=req_headers,
                            )
                            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                                return resp.status, json.loads(resp.read().decode("utf-8", errors="ignore"))
                        except urllib.error.HTTPError as e:
                            if e.code in (429, 503) and attempt < max_retries:
                                retry_after = self._parse_retry_after(e.headers.get("Retry-After"))
                                backoff = retry_after or (1.5 * (2 ** attempt) + random.uniform(0.3, 1.0))
                                backoff = min(6.0, max(1.5, backoff))
                                self._host_cooldown_until[host] = time.monotonic() + backoff
                                await asyncio.sleep(backoff)
                                continue
                            return e.code, None
                        except Exception:
                            return 0, None

                    try:
                        async with self._session.post(url, json=json_data, headers=headers) as resp:
                            if resp.status == 200:
                                try:
                                    data = await resp.json(content_type=None)
                                    return 200, data
                                except Exception:
                                    text = await resp.text()
                                    return 200, json.loads(text)
                            elif resp.status in (429, 503) and attempt < max_retries:
                                retry_after = self._parse_retry_after(resp.headers.get("Retry-After"))
                                backoff = retry_after or (1.5 * (2 ** attempt) + random.uniform(0.3, 1.0))
                                backoff = min(6.0, max(1.5, backoff))
                                self._host_cooldown_until[host] = time.monotonic() + backoff
                                await asyncio.sleep(backoff)
                                continue
                            else:
                                return resp.status, None
                    except (asyncio.TimeoutError, aiohttp.ClientError):
                        return 0, None
                    except Exception:
                        return 0, None
        return 0, None

    async def post_text(
        self,
        url: str,
        params: Optional[Dict[str, str]] = None,
        data: Any = None,
        headers: Optional[Dict[str, str]] = None,
        max_retries: int = 2,
    ) -> Tuple[int, Optional[str]]:
        """Performs async POST and returns raw text with host pacing and circuit breaker."""
        full_url = f"{url}{'&' if '?' in url else '?'}{urlencode(params)}" if params else url
        host = self._get_host(full_url)
        host_sem = self._get_host_sem(host)

        req_headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}
        if headers:
            req_headers.update(headers)

        for attempt in range(max_retries + 1):
            async with self.semaphore:
                async with host_sem:
                    await self._wait_for_host(host)
                    if not HAS_AIOHTTP or not self._session:
                        import urllib.request
                        try:
                            payload = urlencode(data).encode("utf-8") if isinstance(data, dict) else (data if isinstance(data, (bytes, type(None))) else str(data).encode("utf-8"))
                            req = urllib.request.Request(full_url, data=payload or b"", headers=req_headers, method="POST")
                            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                                return resp.status, resp.read().decode("utf-8", errors="replace")
                        except urllib.error.HTTPError as e:
                            if e.code in (429, 503) and attempt < max_retries:
                                retry_after = self._parse_retry_after(e.headers.get("Retry-After"))
                                backoff = min(6.0, max(1.5, retry_after or (1.5 * (2 ** attempt) + random.uniform(0.3, 1.0))))
                                self._host_cooldown_until[host] = time.monotonic() + backoff
                                await asyncio.sleep(backoff)
                                continue
                            return e.code, None
                        except Exception:
                            return 0, None
                    try:
                        async with self._session.post(full_url, data=data, headers=headers) as resp:
                            if resp.status == 200:
                                return 200, await resp.text(errors="replace")
                            elif resp.status in (429, 503) and attempt < max_retries:
                                retry_after = self._parse_retry_after(resp.headers.get("Retry-After"))
                                backoff = min(6.0, max(1.5, retry_after or (1.5 * (2 ** attempt) + random.uniform(0.3, 1.0))))
                                self._host_cooldown_until[host] = time.monotonic() + backoff
                                await asyncio.sleep(backoff)
                                continue
                            return resp.status, None
                    except (asyncio.TimeoutError, aiohttp.ClientError):
                        return 0, None
                    except Exception:
                        return 0, None
        return 0, None

    async def get_text_capped(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        max_bytes: int = 4_000_000,
        follow_redirects: bool = False,
        read_deadline: float = 8.0,
    ) -> Tuple[int, Optional[str], Dict[str, str]]:
        """GET with bounded streaming read (prevents OOM/timeouts on 100MB+ XML feeds) and optional manual redirect handling."""
        host = self._get_host(url)
        host_sem = self._get_host_sem(host)
        req_headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}
        if headers:
            req_headers.update(headers)
        async with self.semaphore:
            async with host_sem:
                await self._wait_for_host(host)
                if not HAS_AIOHTTP or not self._session:
                    import urllib.request
                    class _NoRedir(urllib.request.HTTPRedirectHandler):
                        def redirect_request(self, req, fp, code, msg, hdrs, newurl):
                            return None
                    try:
                        opener = urllib.request.build_opener() if follow_redirects else urllib.request.build_opener(_NoRedir)
                        req = urllib.request.Request(url, headers=req_headers)
                        with opener.open(req, timeout=self.timeout) as resp:
                            rh = {k.lower(): v for k, v in resp.headers.items()}
                            return resp.status, resp.read(max_bytes).decode("utf-8", errors="replace"), rh
                    except urllib.error.HTTPError as e:
                        rh = {k.lower(): v for k, v in (e.headers.items() if e.headers else [])}
                        return e.code, None, rh
                    except Exception:
                        return 0, None, {}
                chunks: List[bytes] = []
                rh: Dict[str, str] = {}
                try:
                    t0 = time.monotonic()
                    async with self._session.get(url, headers=headers, allow_redirects=follow_redirects) as resp:
                        rh = {k.lower(): v for k, v in resp.headers.items()}
                        if resp.status != 200:
                            return resp.status, None, rh
                        total = 0
                        async for chunk in resp.content.iter_chunked(65536):
                            chunks.append(chunk)
                            total += len(chunk)
                            if total >= max_bytes or (time.monotonic() - t0) >= read_deadline:
                                break
                        return 200, b"".join(chunks).decode("utf-8", errors="replace"), rh
                except (asyncio.TimeoutError, aiohttp.ClientError):
                    if chunks:
                        return 200, b"".join(chunks).decode("utf-8", errors="replace"), rh
                    return 0, None, {}
                except Exception:
                    return 0, None, {}

    async def request_raw(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        json_data: Any = None,
        follow_redirects: bool = True,
        max_bytes: int = 4_000_000,
    ) -> Tuple[int, str, Dict[str, str]]:
        """Performs GET/POST/HEAD and returns (status, text, lowercased_headers) even on 3xx/4xx/5xx."""
        host = self._get_host(url)
        host_sem = self._get_host_sem(host)
        req_headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}
        if headers:
            req_headers.update(headers)
        async with self.semaphore:
            async with host_sem:
                await self._wait_for_host(host)
                if not HAS_AIOHTTP or not self._session:
                    import urllib.request
                    class _NoRedir(urllib.request.HTTPRedirectHandler):
                        def redirect_request(self, req, fp, code, msg, hdrs, newurl):
                            return None
                    try:
                        opener = urllib.request.build_opener() if follow_redirects else urllib.request.build_opener(_NoRedir)
                        data_b = None
                        if json_data is not None:
                            data_b = json.dumps(json_data).encode("utf-8")
                            req_headers.setdefault("Content-Type", "application/json")
                        req = urllib.request.Request(url, data=data_b, headers=req_headers, method=method.upper())
                        with opener.open(req, timeout=self.timeout) as resp:
                            rh = {k.lower(): v for k, v in resp.headers.items()}
                            body = "" if method.upper() == "HEAD" else resp.read(max_bytes).decode("utf-8", errors="replace")
                            return resp.status, body, rh
                    except urllib.error.HTTPError as e:
                        rh = {k.lower(): v for k, v in (e.headers.items() if e.headers else [])}
                        body = ""
                        try:
                            body = e.read(max_bytes).decode("utf-8", errors="replace")
                        except Exception:
                            pass
                        return e.code, body, rh
                    except Exception:
                        return 0, "", {}
                try:
                    kwargs: Dict[str, Any] = {"headers": headers, "allow_redirects": follow_redirects}
                    if json_data is not None:
                        kwargs["json"] = json_data
                    async with self._session.request(method.upper(), url, **kwargs) as resp:
                        rh = {k.lower(): v for k, v in resp.headers.items()}
                        if method.upper() == "HEAD":
                            return resp.status, "", rh
                        chunks: List[bytes] = []
                        total = 0
                        async for chunk in resp.content.iter_chunked(65536):
                            if not chunk:
                                break
                            chunks.append(chunk)
                            total += len(chunk)
                            if total >= max_bytes:
                                break
                        return resp.status, b"".join(chunks)[:max_bytes].decode("utf-8", errors="replace"), rh
                except (asyncio.TimeoutError, aiohttp.ClientError):
                    return 0, "", {}
                except Exception:
                    return 0, "", {}

    async def get_with_cookies(
        self, url: str, headers: Optional[Dict[str, str]] = None
    ) -> Tuple[int, str, Dict[str, str], Dict[str, str]]:
        """GET returning (status, body, response_headers, cookie_dict) for CSRF-bootstrapped sites like Phenom."""
        st, body, rh = await self.request_raw("GET", url, headers=headers, follow_redirects=True)
        cookies: Dict[str, str] = {}
        # Parse Set-Cookie from response headers or session cookie jar if available
        if HAS_AIOHTTP and self._session is not None:
            try:
                for c in self._session.cookie_jar.filter_cookies(url).values():
                    cookies[c.key] = c.value
            except Exception:
                pass
        raw_sc = rh.get("set-cookie", "")
        if raw_sc:
            for part in re.split(r",\s*(?=[^;=\s]+=)", raw_sc):
                kv = part.split(";", 1)[0]
                if "=" in kv:
                    k, v = kv.split("=", 1)
                    cookies.setdefault(k.strip(), v.strip())
        return st, body, rh, cookies


_GARBAGE_COMPANY_RE = re.compile(
    r"^(?:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
    r"|[0-9a-f]{6,}"
    r"|[a-z]{2,4}\d{3,}[a-z0-9]*"
    r"|\d{5,})$",
    re.I,
)
_ORG_SENTENCE_RE = re.compile(
    r"(?:^|[.!?]\s+)(?:At\s+|Join\s+)?([A-Z][A-Za-z0-9&'.,\- ]{1,55}?)\s+"
    r"(?:is\s+(?:a|an|the|one|proud|committed|looking|seeking|hiring)|provides|offers|delivers|builds|helps|serves|has\s+been|was\s+founded|strives)\b"
)
_GENERIC_ORG_PREFIXES = {
    "we", "our", "this", "the", "this position", "the position", "the role",
    "this role", "the company", "our company", "our team", "you", "candidates",
    "job description", "position summary", "overview", "about us", "summary",
}


def _is_garbage_company_name(name: str) -> bool:
    s = (name or "").strip()
    return not s or bool(_GARBAGE_COMPANY_RE.match(s))


def _extract_org_from_text(raw_html: str) -> str:
    if not raw_html:
        return ""
    txt = html.unescape(re.sub(r"<[^>]+>", " ", raw_html))
    txt = re.sub(r"\s+", " ", txt).strip()
    for m in _ORG_SENTENCE_RE.finditer(txt[:1500]):
        cand = m.group(1).strip(" ,.-:")
        low = cand.lower()
        if low in _GENERIC_ORG_PREFIXES or len(cand) < 2 or len(cand) > 60:
            continue
        if any(low.startswith(p + " ") for p in ("this ", "the ", "our ", "your ", "a ", "an ")):
            continue
        return cand
    return ""


def _paylocity_company_name(html_text: str, fallback: str) -> str:
    m = re.search(r"<title>(.*?)</title>", html_text or "", re.I | re.S)
    if m:
        title = html.unescape(re.sub(r"\s+", " ", m.group(1))).strip()
        title = re.sub(
            r"\s*[-|–—]\s*(?:Job Opportunities|Current Openings|Careers|Open Positions|Jobs|Paylocity).*$",
            "",
            title,
            flags=re.I,
        ).strip()
        if title and title.lower() not in {"job not found", "jobs", "careers", "job opportunities", "paylocity"} and not _is_garbage_company_name(title):
            return title
    return fallback


async def _resolve_paycom_company_name(http: AsyncHTTPClient, job_url: str, fallback: str) -> str:
    if not job_url:
        return fallback
    st, page = await http.get_text(job_url)
    if st == 200 and page:
        for jld in extract_jsonld_job_postings(page):
            org = jld.get("hiringOrganization")
            if isinstance(org, dict) and org.get("name"):
                name = html.unescape(str(org["name"])).strip()
                if name and not _is_garbage_company_name(name):
                    return name
    return fallback


async def _resolve_adp_company_name(
    http: AsyncHTTPClient, cid: str, ccid: Optional[str], first_item_id: str, first_desc: str = ""
) -> str:
    cl_url = f"https://workforcenow.adp.com/mascsr/default/careercenter/public/events/staffing/v1/content-links/career-center?cid={cid}&lang=en_US"
    if ccid:
        cl_url += f"&ccId={ccid}"
    logo_guess = ""
    st, cl_data = await http.get_json(cl_url)
    if st == 200 and isinstance(cl_data, dict):
        for link in cl_data.get("contentLinks") or []:
            if not isinstance(link, dict):
                continue
            code = ((link.get("linkTypeCode") or {}).get("codeValue") or "").upper()
            long_name = (link.get("linkTypeCode") or {}).get("longName") or ""
            if code in ("WELCOME-TXT", "ABOUT", "HEADER-TXT") and long_name:
                org = _extract_org_from_text(long_name)
                if org:
                    return org
            if code == "IMG_LOGO" and not logo_guess:
                sn = ((link.get("linkTypeCode") or {}).get("shortName") or "").strip()
                stem = re.sub(r"\.[a-z0-9]{2,5}$", "", sn, flags=re.I)
                stem = re.sub(r"(?:logo|image|banner|header|icon|img)\d*$", "", stem, flags=re.I).strip("_- ")
                if stem and len(stem) >= 3 and not _is_garbage_company_name(stem):
                    logo_guess = stem.replace("_", " ").replace("-", " ").title()

    if first_desc:
        org = _extract_org_from_text(first_desc)
        if org:
            return org

    if first_item_id:
        d_url = f"https://workforcenow.adp.com/mascsr/default/careercenter/public/events/staffing/v1/job-requisitions/{first_item_id}?cid={cid}&lang=en_US"
        d_st, d_data = await http.get_json(d_url)
        if d_st == 200 and isinstance(d_data, dict):
            org = _extract_org_from_text(d_data.get("requisitionDescription") or "")
            if org:
                return org

    return logo_guess or "ADP Employer"


# Platform Extractors
async def extract_greenhouse(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"
    if full_content:
        url += "?content=true"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, dict):
        return status, []

    board_company_name = (data.get("name") or "").strip()
    jobs = data.get("jobs") or []
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in jobs:
        if not isinstance(j, dict):
            continue
        loc_obj = j.get("location") or {}
        loc_str = loc_obj.get("name", "") if isinstance(loc_obj, dict) else str(loc_obj)
        depts = [d.get("name") for d in (j.get("departments") or []) if isinstance(d, dict) and d.get("name")]
        offices = [o.get("name") for o in (j.get("offices") or []) if isinstance(o, dict) and o.get("name")]
        comp_name = board_company_name or str(j.get("company_name") or "").strip() or slug.title()

        first_pub = j.get("first_published") or ""
        updated = j.get("updated_at") or ""
        raw_ts = first_pub or updated

        # Greenhouse double-encodes HTML entities in content
        content_raw = html.unescape(j.get("content") or "") if full_content else ""
        extracted.append({
            "job_id": f"greenhouse_{slug}_{j.get('id')}",
            "platform": "greenhouse",
            "company_name": comp_name,
            "company_slug": slug,
            "title": (j.get("title") or "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if _is_us_job(loc_str, extra_text=f"{j.get('title', '')} {' '.join(offices)}") else 0,
            "apply_url": j.get("absolute_url", ""),
            "department": ", ".join(filter(None, depts)),
            "office": ", ".join(filter(None, offices)),
            "employment_type": "",
            "posted_at": parse_to_iso(first_pub) or parse_to_iso(updated),
            "updated_at": parse_to_iso(updated),
            "raw_timestamp": str(raw_ts),
            "content": clean_html(content_raw) if full_content else "",
            "extracted_at": now_iso,
        })
    return status, extracted


_LEVER_INTERVAL_MAP = {
    "1-YEAR": "year", "PER-YEAR-SALARY": "year", "YEAR": "year", "YEARLY": "year", "ANNUAL": "year", "ANNUALLY": "year",
    "1-MONTH": "month", "MONTH": "month", "MONTHLY": "month",
    "1-WEEK": "week", "WEEK": "week", "WEEKLY": "week",
    "1-DAY": "day", "DAY": "day", "DAILY": "day",
    "1-HOUR": "hour", "PER-HOUR-WAGE": "hour", "HOUR": "hour", "HOURLY": "hour",
}


def _lever_assemble_description(j: Dict[str, Any]) -> str:
    """Assemble full Lever body from HTML description + lists[] (descriptionPlain drops lists[])."""
    parts: List[str] = []
    intro = j.get("description") or ""
    if isinstance(intro, str) and intro.strip():
        parts.append(intro.strip())
    for sec in j.get("lists") or []:
        if not isinstance(sec, dict):
            continue
        heading = (sec.get("text") or "").strip()
        content = (sec.get("content") or "").strip()
        if not content:
            continue
        parts.append(f"<h3>{heading}</h3>\n{content}" if heading else content)
    if parts:
        return "\n\n".join(parts)[:25_000]
    plain = j.get("descriptionPlain") or ""
    return plain.strip()[:25_000] if isinstance(plain, str) else ""


async def extract_lever(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw_slug = (slug or "").strip().rstrip("/")
    api_host = "api.lever.co"
    board_host = "jobs.lever.co"
    tenant = raw_slug
    if raw_slug.startswith(("http://", "https://")):
        parsed = urlparse(raw_slug)
        h = (parsed.hostname or "").lower()
        if h == "jobs.eu.lever.co":
            api_host = "api.eu.lever.co"
            board_host = "jobs.eu.lever.co"
        segs = [s for s in parsed.path.split("/") if s]
        tenant = unquote(segs[0]) if segs else raw_slug
    if not tenant:
        return 400, []

    url = f"https://{api_host}/v0/postings/{quote(tenant, safe='')}?mode=json"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, list):
        return status, []

    # Lever API continues serving postings after the public board page is taken down (404).
    if data:
        b_st, _, _ = await http.request_raw("HEAD", f"https://{board_host}/{quote(tenant, safe='')}", follow_redirects=True)
        if b_st == 404:
            return 404, []

    company_name = tenant.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in data:
        if not isinstance(j, dict):
            continue
        cats = j.get("categories") or {}
        primary_loc = str(cats.get("location") or "").strip()
        all_locs = [str(x).strip() for x in (cats.get("allLocations") or []) if isinstance(x, str) and x.strip()]
        if primary_loc and primary_loc not in all_locs:
            all_locs.insert(0, primary_loc)
        loc_str = "; ".join(dict.fromkeys(all_locs)) if all_locs else primary_loc
        country = str(j.get("country") or "").strip().upper()
        if country == "US" and loc_str and "us" not in loc_str.lower() and "united states" not in loc_str.lower():
            loc_str = f"{loc_str}, US"
        elif country == "US" and not loc_str:
            loc_str = "United States"

        dept_val = cats.get("team") or cats.get("department", "")
        dept = dept_val.get("name", "") if isinstance(dept_val, dict) else str(dept_val or "")
        emp_val = cats.get("commitment", "")
        emp_type = emp_val.get("name", "") if isinstance(emp_val, dict) else str(emp_val or "")
        workplace_val = j.get("workplaceType", "")
        workplace = workplace_val.get("name", "") if isinstance(workplace_val, dict) else str(workplace_val or "")

        created_ms = j.get("createdAt")
        posted_iso = parse_to_iso(created_ms)
        content_raw = _lever_assemble_description(j) if full_content else ""

        sal_range = j.get("salaryRange") if isinstance(j.get("salaryRange"), dict) else {}
        sal_min = sal_range.get("min")
        sal_max = sal_range.get("max")
        sal_curr = str(sal_range.get("currency") or "").strip().upper()
        sal_per = _LEVER_INTERVAL_MAP.get(str(sal_range.get("interval") or "").strip().upper(), "")

        rec: Dict[str, Any] = {
            "job_id": f"lever_{tenant}_{j.get('id')}",
            "platform": "lever",
            "company_name": company_name,
            "company_slug": tenant,
            "title": (j.get("text") or "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if _is_us_job(loc_str, extra_text=j.get("text", ""), country_code=country) else 0,
            "apply_url": j.get("applyUrl") or j.get("hostedUrl", ""),
            "department": str(dept),
            "office": str(workplace),
            "work_mode": str(workplace),
            "employment_type": str(emp_type),
            "posted_at": posted_iso,
            "updated_at": posted_iso,
            "raw_timestamp": str(created_ms or ""),
            "content": clean_html(content_raw) if full_content else "",
            "extracted_at": now_iso,
        }
        if sal_min is not None or sal_max is not None:
            rec["salary_min"] = sal_min
            rec["salary_max"] = sal_max
            if sal_curr:
                rec["salary_currency"] = sal_curr
            if sal_per:
                rec["salary_period"] = sal_per
        extracted.append(rec)
    return status, extracted


_ASHBY_INTERVAL_MAP = {
    "HOURLY": "hour", "1 HOUR": "hour",
    "DAILY": "day", "1 DAY": "day",
    "WEEKLY": "week", "1 WEEK": "week",
    "MONTHLY": "month", "1 MONTH": "month",
    "ANNUALLY": "year", "YEARLY": "year", "1 YEAR": "year",
}


def _ashby_app_data(page_html: str) -> Optional[Dict[str, Any]]:
    marker = page_html.find("window.__appData")
    start = page_html.find("{", marker) if marker >= 0 else -1
    if start < 0:
        return None
    try:
        data, _ = json.JSONDecoder().raw_decode(page_html, start)
        return data if isinstance(data, dict) else None
    except ValueError:
        return None


def _ashby_parse_comp(comp: Any) -> Tuple[Optional[float], Optional[float], str, str, str]:
    if not isinstance(comp, dict):
        return None, None, "", "", ""
    summary = str(comp.get("compensationTierSummary") or comp.get("scrapeableCompensationSalarySummary") or "").strip()
    tiers = comp.get("compensationTiers")
    if isinstance(tiers, list):
        for tier in tiers:
            if not isinstance(tier, dict):
                continue
            for c in tier.get("components") or []:
                if isinstance(c, dict) and c.get("compensationType") == "Salary":
                    per = _ASHBY_INTERVAL_MAP.get(str(c.get("interval") or "").strip().upper(), "year")
                    curr = str(c.get("currencyCode") or "").strip().upper()
                    return c.get("minValue"), c.get("maxValue"), curr, per, summary
    for c in comp.get("summaryComponents") or []:
        if isinstance(c, dict) and c.get("compensationType") == "Salary":
            per = _ASHBY_INTERVAL_MAP.get(str(c.get("interval") or "").strip().upper(), "year")
            curr = str(c.get("currencyCode") or "").strip().upper()
            return c.get("minValue"), c.get("maxValue"), curr, per, summary
    return None, None, "", "", summary


async def extract_ashby(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://api.ashbyhq.com/posting-api/job-board/{quote(slug, safe='%')}?includeCompensation=true"
    board_url = f"https://jobs.ashbyhq.com/{quote(slug, safe='%')}"
    status, data = await http.get_json(url)
    hosted_fallback = False
    jobs: List[Dict[str, Any]] = []
    company_name = slug.replace("-", " ").title()

    if status == 404:
        # API disabled: fall back to embed view window.__appData (e.g. Whatnot).
        e_st, e_html = await http.get_text(f"{board_url}?embed=js")
        if e_st != 200 or not e_html:
            return status, []
        app_data = _ashby_app_data(e_html)
        board = (app_data or {}).get("jobBoard") if isinstance(app_data, dict) else None
        if not isinstance(board, dict):
            return 404, []
        org = (app_data or {}).get("organization") or {}
        if isinstance(org, dict) and org.get("name"):
            company_name = str(org["name"]).strip()
        teams = {t["id"]: t for t in (board.get("teams") or []) if isinstance(t, dict) and t.get("id")}
        for p in board.get("jobPostings") or []:
            if not isinstance(p, dict) or not p.get("id") or not p.get("title"):
                continue
            t_info = teams.get(p.get("teamId"), {})
            j_url = f"{board_url}/{quote(str(p['id']), safe='')}?embed=js"
            jobs.append({
                "id": p["id"],
                "title": p["title"],
                "location": p.get("locationName") or "",
                "secondaryLocations": [{"location": sl.get("locationName")} for sl in (p.get("secondaryLocations") or []) if isinstance(sl, dict) and sl.get("locationName")],
                "employmentType": p.get("employmentType") or "",
                "workplaceType": p.get("workplaceType") or "",
                "department": t_info.get("name") or "",
                "jobUrl": j_url,
                "applyUrl": j_url,
                "compensation": {
                    "compensationTierSummary": p.get("compensationTierSummary"),
                    "compensationTiers": p.get("compensationTiers"),
                },
            })
        hosted_fallback = True
        status = 200
    elif status == 200 and isinstance(data, dict):
        raw_cn = data.get("organizationName")
        if isinstance(raw_cn, dict):
            company_name = str(raw_cn.get("name") or company_name)
        elif isinstance(raw_cn, str) and raw_cn.strip():
            company_name = raw_cn.strip()
        jobs = data.get("jobs") or data.get("jobPostings") or []
    else:
        return status, []

    # Check if hosted job pages are closed (e.g. Cursor, Supercell, PostHog); if 404, point links to ?embed=js.
    use_embed_links = hosted_fallback
    if jobs and not hosted_fallback:
        h_st, _, _ = await http.request_raw("HEAD", board_url, follow_redirects=True)
        if h_st == 404:
            use_embed_links = True

    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in jobs:
        if not isinstance(j, dict):
            continue
        loc_val = j.get("location") or j.get("locationName") or ""
        primary_loc = loc_val.get("name", "") if isinstance(loc_val, dict) else str(loc_val or "")
        sec_locs = [
            str(s.get("location") or "").strip()
            for s in (j.get("secondaryLocations") or [])
            if isinstance(s, dict) and s.get("location")
        ]
        all_locs = [x for x in [primary_loc.strip(), *sec_locs] if x]
        loc_str = "; ".join(dict.fromkeys(all_locs))

        addr_obj = j.get("address") or {}
        postal = addr_obj.get("postalAddress", addr_obj) if isinstance(addr_obj, dict) else {}
        if not isinstance(postal, dict):
            postal = {}
        addr_country = str(postal.get("addressCountry") or "").strip()
        addr_city = str(postal.get("addressLocality") or "").strip()

        is_remote = bool(j.get("isRemote"))
        workplace = "Remote" if is_remote else str(j.get("workplaceType") or "")

        dept_val = j.get("department") or j.get("team") or ""
        dept_str = dept_val.get("name", "") if isinstance(dept_val, dict) else str(dept_val or "")
        emp_val = j.get("employmentType", "")
        emp_str = emp_val.get("name", "") if isinstance(emp_val, dict) else str(emp_val or "")

        pub_at = j.get("publishedAt") or ""
        # Prefer descriptionHtml over descriptionPlain to preserve headings & bullet structure
        content_raw = (j.get("descriptionHtml") or j.get("descriptionPlain") or "") if full_content else ""
        apply_u = j.get("applyUrl") or j.get("jobUrl") or ""
        if use_embed_links and apply_u and "?" not in apply_u:
            apply_u += "?embed=js"

        sal_min, sal_max, sal_curr, sal_per, sal_sum = _ashby_parse_comp(j.get("compensation"))
        rec: Dict[str, Any] = {
            "job_id": f"ashby_{slug}_{j.get('id')}",
            "platform": "ashby",
            "company_name": company_name,
            "company_slug": slug,
            "title": (j.get("title") or "").strip(),
            "location": loc_str,
            "is_us": 1 if _is_us_job(loc_str, extra_text=f"{j.get('title', '')} {addr_city}", country_code=addr_country) else 0,
            "apply_url": apply_u,
            "department": dept_str,
            "office": workplace,
            "work_mode": workplace,
            "employment_type": emp_str,
            "compensation": j.get("compensation"),
            "posted_at": parse_to_iso(pub_at),
            "updated_at": parse_to_iso(pub_at),
            "raw_timestamp": str(pub_at),
            "content": clean_html(content_raw) if full_content else "",
            "extracted_at": now_iso,
        }
        if sal_min is not None or sal_max is not None:
            rec["salary_min"] = sal_min
            rec["salary_max"] = sal_max
            if sal_curr:
                rec["salary_currency"] = sal_curr
            if sal_per:
                rec["salary_period"] = sal_per
        if sal_sum:
            rec["salary"] = sal_sum
        extracted.append(rec)
    return status, extracted


async def extract_smartrecruiters(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    base_url = f"https://api.smartrecruiters.com/v1/companies/{quote(slug, safe='')}/postings"
    extracted: List[Dict[str, Any]] = []
    seen_ids: set = set()
    now_iso = datetime.now(timezone.utc).isoformat()
    offset = 0
    page_limit = 100
    max_pages = 20  # up to 2,000 postings per board
    first_status = 0

    for page_idx in range(max_pages):
        status, data = await http.get_json(f"{base_url}?limit={page_limit}&offset={offset}")
        if page_idx == 0:
            first_status = status
        if status != 200 or not isinstance(data, dict):
            break
        jobs = data.get("content") or []
        if not jobs:
            break
        for j in jobs:
            if not isinstance(j, dict):
                continue
            job_id = str(j.get("id") or j.get("uuid") or "")
            if not job_id or job_id in seen_ids:
                continue
            seen_ids.add(job_id)
            loc_obj = j.get("location") or {}
            c_code = str(loc_obj.get("country") or "").upper()
            if c_code == "REMOTE":
                c_code = ""
            loc_str = ", ".join(filter(None, [loc_obj.get("city"), loc_obj.get("region"), c_code]))
            is_rem = loc_obj.get("remote") is True or str(loc_obj.get("country") or "").lower() == "remote"
            is_hyb = loc_obj.get("hybrid") is True
            work_mode = "Hybrid" if (is_hyb and not is_rem) else ("Remote" if (is_rem and not is_hyb) else ("Onsite" if loc_obj.get("remote") is False and loc_obj.get("hybrid") is False else ""))

            comp_name = (j.get("company") or {}).get("name") or slug.replace("-", " ").title()
            dept = (j.get("department") or {}).get("label") or (j.get("function") or {}).get("label") or ""
            rel_date = j.get("releasedDate") or ""
            extracted.append({
                "job_id": f"smartrecruiters_{slug}_{job_id}",
                "platform": "smartrecruiters",
                "company_name": comp_name,
                "company_slug": slug,
                "title": (j.get("name") or "").strip(),
                "location": loc_str.strip(),
                "is_us": 1 if _is_us_job(loc_str, extra_text=j.get("name", ""), country_code=c_code) else 0,
                "apply_url": f"https://jobs.smartrecruiters.com/{slug}/{job_id}",
                "department": dept,
                "office": work_mode,
                "work_mode": work_mode,
                "employment_type": (j.get("typeOfEmployment") or {}).get("label", ""),
                "posted_at": parse_to_iso(rel_date),
                "updated_at": parse_to_iso(rel_date),
                "raw_timestamp": str(rel_date),
                "content": "",
                "extracted_at": now_iso,
            })
        if len(jobs) < page_limit:
            break
        offset += page_limit
    return (200 if extracted or first_status == 200 else first_status), extracted


async def extract_workable(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://apply.workable.com/api/v1/widget/accounts/{quote(slug, safe='')}"
    if full_content:
        url += "?details=true"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, dict):
        return status, []

    company_name = data.get("name") or slug.replace("-", " ").title()
    jobs = data.get("jobs") or []
    by_id: Dict[str, Dict[str, Any]] = {}
    conflicting_modes: set = set()
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in jobs:
        if not isinstance(j, dict):
            continue
        shortcode = str(j.get("shortcode") or j.get("code") or j.get("id") or "")
        if not shortcode:
            continue
        # Structured locations[] array (with ?details=true) or fallback flat fields
        loc_parts_list: List[str] = []
        raw_locs = j.get("locations")
        if isinstance(raw_locs, list) and raw_locs:
            for lp in raw_locs:
                if isinstance(lp, dict) and not lp.get("hidden"):
                    s = ", ".join(filter(None, [lp.get("city"), lp.get("region") or lp.get("state"), lp.get("country")]))
                    if s:
                        loc_parts_list.append(s)
        if not loc_parts_list:
            flat = ", ".join(filter(None, [j.get("city"), j.get("state"), j.get("country")]))
            if flat:
                loc_parts_list.append(flat)
        loc_str = " | ".join(dict.fromkeys(loc_parts_list))
        cc = str(j.get("countryCode") or "").strip().upper()
        if not cc and str(j.get("country") or "").strip().lower() in ("united states", "us", "usa"):
            cc = "US"
        is_tele = bool(j.get("telecommuting")) or bool(j.get("remote"))
        wp = str(j.get("workplace") or "").strip()
        work_mode = wp.title() if wp else ("Remote" if is_tele else "")
        pub_on = j.get("published_on") or j.get("created_at") or ""
        desc_parts = [str(j.get(k) or "").strip() for k in ("description", "requirements", "benefits") if j.get(k)]
        content_raw = "\n\n".join(dict.fromkeys(desc_parts)) if (full_content and desc_parts) else ""
        dept_val = j.get("department") or ""
        dept_str = dept_val if isinstance(dept_val, str) else ", ".join(str(x) for x in dept_val if x) if isinstance(dept_val, list) else str(dept_val)

        if shortcode in by_id:
            ex = by_id[shortcode]
            if not ex["content"] and content_raw:
                ex["content"] = clean_html(content_raw)
            if loc_str:
                merged_locs = dict.fromkeys([x for x in (ex["location"] + " | " + loc_str).split(" | ") if x])
                ex["location"] = " | ".join(merged_locs)
                if _is_us_job(loc_str, extra_text=ex["title"], country_code=cc):
                    ex["is_us"] = 1
            if shortcode not in conflicting_modes and work_mode:
                if not ex["work_mode"]:
                    ex["work_mode"] = work_mode
                    ex["office"] = work_mode
                elif ex["work_mode"].lower() != work_mode.lower():
                    ex["work_mode"] = ""
                    ex["office"] = ""
                    conflicting_modes.add(shortcode)
            continue

        by_id[shortcode] = {
            "job_id": f"workable_{slug}_{shortcode}",
            "platform": "workable",
            "company_name": company_name,
            "company_slug": slug,
            "title": (j.get("title") or "").strip(),
            "location": loc_str,
            "is_us": 1 if _is_us_job(loc_str, extra_text=j.get("title", ""), country_code=cc) else 0,
            "apply_url": j.get("application_url") or j.get("url") or f"https://apply.workable.com/{slug}/j/{shortcode}/",
            "department": dept_str,
            "office": work_mode,
            "work_mode": work_mode,
            "employment_type": str(j.get("employment_type") or j.get("type") or ""),
            "posted_at": parse_to_iso(pub_on),
            "updated_at": parse_to_iso(pub_on),
            "raw_timestamp": str(pub_on),
            "content": clean_html(content_raw) if content_raw else "",
            "extracted_at": now_iso,
        }
    return status, list(by_id.values())


async def extract_recruitee(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw_slug = (slug or "").strip().rstrip("/")
    if raw_slug.startswith(("http://", "https://")):
        api_url = raw_slug if raw_slug.endswith("/api/offers") else f"{raw_slug}/api/offers"
        host_label = (urlparse(raw_slug).hostname or raw_slug).lower()
    else:
        api_url = f"https://{raw_slug}.recruitee.com/api/offers"
        host_label = raw_slug

    status, body_text, _ = await http.request_raw("GET", api_url, headers={"Accept": "application/json"})
    if status == 403 and "Public API disabled" in (body_text or ""):
        return 404, []
    if status != 200 or not body_text:
        return status, []
    try:
        data = json.loads(body_text)
    except ValueError:
        return 0, []
    if not isinstance(data, dict):
        return 0, []

    offers = data.get("offers") or []
    # Check closed careers site redirect (careers_not_hosted)
    if offers:
        site_url = api_url.removesuffix("/api/offers") + "/"
        r_st, _, r_hdrs = await http.request_raw("HEAD", site_url, follow_redirects=False)
        if r_st in (301, 302, 303, 307, 308) and "careers_not_hosted" in r_hdrs.get("location", ""):
            return 404, []

    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for o in offers:
        if not isinstance(o, dict):
            continue
        loc_str = o.get("location") if isinstance(o.get("location"), str) and o.get("location").strip() else ", ".join(filter(None, [o.get("city"), o.get("state_code"), o.get("country_code")]))
        cc = str(o.get("country_code") or "").strip().upper()
        if not cc and isinstance(o.get("locations"), list):
            codes = {str(l.get("country_code")).strip().upper() for l in o["locations"] if isinstance(l, dict) and l.get("country_code")}
            if len(codes) == 1:
                cc = next(iter(codes))
        comp_name = o.get("company_name") or host_label.replace("-", " ").title()
        is_remote = bool(o.get("remote"))
        workplace = "Remote" if is_remote else ("Hybrid" if o.get("hybrid") else "")

        pub_at = o.get("published_at") or o.get("created_at") or ""
        updated_at = o.get("updated_at") or ""
        desc_parts = [str(o.get(k) or "").strip() for k in ("description", "requirements") if o.get(k)]
        content_raw = "\n\n".join(desc_parts) if (full_content and desc_parts) else ""
        sal_obj = o.get("salary") if isinstance(o.get("salary"), dict) else {}

        rec: Dict[str, Any] = {
            "job_id": f"recruitee_{host_label}_{o.get('id')}",
            "platform": "recruitee",
            "company_name": comp_name,
            "company_slug": host_label,
            "title": (o.get("title") or "").strip(),
            "location": str(loc_str or "").strip(),
            "is_us": 1 if _is_us_job(loc_str, extra_text=o.get("title", ""), country_code=cc) else 0,
            "apply_url": o.get("careers_apply_url") or o.get("careers_url", ""),
            "department": o.get("department") or o.get("department_name") or "",
            "office": workplace,
            "work_mode": workplace,
            "employment_type": o.get("employment_type_code") or o.get("employment_type") or "",
            "posted_at": parse_to_iso(pub_at),
            "updated_at": parse_to_iso(updated_at),
            "raw_timestamp": str(pub_at),
            "content": clean_html(content_raw) if content_raw else "",
            "extracted_at": now_iso,
        }
        if sal_obj.get("min") is not None or sal_obj.get("max") is not None:
            rec["salary_min"] = sal_obj.get("min")
            rec["salary_max"] = sal_obj.get("max")
            if sal_obj.get("currency"):
                rec["salary_currency"] = str(sal_obj["currency"]).upper()
        extracted.append(rec)
    return status, extracted


async def extract_breezy(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://{slug}.breezy.hr/json"
    status = 0
    body_text = ""
    # Breezy redirects dead tenants (302 -> breezy.hr) and 403-rate-limits bursty traffic.
    for attempt in range(2):
        status, body_text, _ = await http.request_raw("GET", url, headers={"Accept": "application/json"}, follow_redirects=False)
        if status in (301, 302, 303, 307, 308):
            return 404, []
        if status == 403 and attempt == 0:
            await asyncio.sleep(1.5)
            continue
        break
    if status != 200 or not body_text:
        return status, []
    try:
        data = json.loads(body_text)
    except ValueError:
        return 0, []
    if not isinstance(data, list):
        return 0, []

    company_name = slug.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in data:
        if not isinstance(j, dict):
            continue
        # Multi-location array preferred when present
        loc_labels: List[str] = []
        cc = ""
        work_mode = ""
        raw_locs = j.get("locations")
        loc_records = [lp for lp in raw_locs if isinstance(lp, dict)] if isinstance(raw_locs, list) else []
        primary_loc = j.get("location") if isinstance(j.get("location"), dict) else {}
        if not loc_records and primary_loc:
            loc_records = [primary_loc]
        for lp in loc_records:
            nm = str(lp.get("name") or "").strip()
            if not nm:
                st_o = lp.get("state") if isinstance(lp.get("state"), dict) else {}
                co_o = lp.get("country") if isinstance(lp.get("country"), dict) else {}
                nm = ", ".join(filter(None, [lp.get("city"), st_o.get("name") or st_o.get("id"), co_o.get("name")]))
            if nm:
                loc_labels.append(nm)
            if not cc and isinstance(lp.get("country"), dict) and lp["country"].get("id"):
                cc = str(lp["country"]["id"]).strip().upper()
            rd = lp.get("remote_details") if isinstance(lp.get("remote_details"), dict) else (primary_loc.get("remote_details") if isinstance(primary_loc.get("remote_details"), dict) else {})
            rv = str(rd.get("value") or "").strip().lower()
            if rv in ("remote", "remote-location"):
                work_mode = "Remote"
            elif rv == "hybrid" and not work_mode:
                work_mode = "Hybrid"
            elif lp.get("is_remote") is True and not work_mode:
                work_mode = "Remote"
        loc_str = "; ".join(dict.fromkeys(loc_labels))

        type_obj = j.get("type") or {}
        emp_type = type_obj.get("name", "") if isinstance(type_obj, dict) else str(type_obj)
        comp_obj = j.get("company")
        if isinstance(comp_obj, dict):
            comp_name = comp_obj.get("name") or company_name
        elif isinstance(comp_obj, str) and comp_obj.strip():
            comp_name = comp_obj.strip()
        else:
            comp_name = company_name
        dept_obj = j.get("department")
        dept_str = dept_obj.get("name", "") if isinstance(dept_obj, dict) else str(dept_obj or "")

        pub_date = j.get("published_date") or ""
        job_id = j.get("id") or j.get("friendly_id")
        content_raw = j.get("description", "") if full_content else ""
        rec: Dict[str, Any] = {
            "job_id": f"breezy_{slug}_{job_id}",
            "platform": "breezy",
            "company_name": comp_name,
            "company_slug": slug,
            "title": (j.get("name") or "").strip(),
            "location": loc_str,
            "is_us": 1 if _is_us_job(loc_str, extra_text=j.get("name", ""), country_code=cc) else 0,
            "apply_url": j.get("url", ""),
            "department": dept_str,
            "office": work_mode,
            "work_mode": work_mode,
            "employment_type": emp_type,
            "posted_at": parse_to_iso(pub_date),
            "updated_at": parse_to_iso(pub_date),
            "raw_timestamp": str(pub_date),
            "content": clean_html(content_raw) if full_content else "",
            "extracted_at": now_iso,
        }
        if j.get("salary"):
            rec["salary"] = str(j["salary"]).strip()
        extracted.append(rec)
    return status, extracted


_RIPPLING_EMP_MAP = {
    "SALARIED_FT": "FULL_TIME", "HOURLY_FT": "FULL_TIME", "FULL_TIME": "FULL_TIME",
    "SALARIED_PT": "PART_TIME", "HOURLY_PT": "PART_TIME", "PART_TIME": "PART_TIME",
    "CONTRACTOR": "CONTRACT", "CONTRACT": "CONTRACT",
    "TEMPORARY": "TEMPORARY", "INTERN": "INTERN", "INTERNSHIP": "INTERN",
}


async def extract_rippling(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    company_name = slug.replace("-", " ").title()
    extracted: List[Dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat()
    seen_ids = set()

    # Primary: Rippling public ATS v2 API (paginated; ats.rippling.com is Cloudflare-blocked).
    page = 0
    v2_status = 0
    while page < 20:
        url_v2 = f"https://api.rippling.com/platform/api/ats/v2/board/{slug}/jobs?page={page}&pageSize=100"
        st, data = await http.get_json(url_v2)
        if page == 0:
            v2_status = st
        if st != 200 or not isinstance(data, dict):
            break
        items = data.get("items") or []
        if not items:
            break
        for j in items:
            if not isinstance(j, dict):
                continue
            jid = str(j.get("id") or j.get("uuid") or "")
            if not jid or jid in seen_ids:
                continue
            seen_ids.add(jid)
            locs = j.get("locations") or []
            loc_labels = [str(l.get("name") or "").strip() for l in locs if isinstance(l, dict) and l.get("name")]
            loc_str = "; ".join(dict.fromkeys(loc_labels))
            ccs = {str(l.get("countryCode") or "").upper() for l in locs if isinstance(l, dict) and l.get("countryCode")}
            cc = "US" if "US" in ccs else (next(iter(ccs)) if len(ccs) == 1 else "")
            wt_raw = next((str(l.get("workplaceType") or "").upper() for l in locs if isinstance(l, dict) and l.get("workplaceType")), "")
            office = {"REMOTE": "Remote", "HYBRID": "Hybrid", "ON_SITE": "Onsite", "ONSITE": "Onsite"}.get(wt_raw, "")
            dept_obj = j.get("department") or {}
            dept = (dept_obj.get("displayName") or dept_obj.get("name") or dept_obj.get("label") or "") if isinstance(dept_obj, dict) else ""
            emp_obj = j.get("employmentType") or {}
            emp_label = str((emp_obj.get("label") if isinstance(emp_obj, dict) else emp_obj) or "").strip()
            emp_type = _RIPPLING_EMP_MAP.get(emp_label.upper(), emp_label)
            created = j.get("createdOn") or j.get("createdAt") or ""
            title = (j.get("name") or "").strip()
            extracted.append({
                "job_id": f"rippling_{slug}_{jid}",
                "platform": "rippling",
                "company_name": company_name,
                "company_slug": slug,
                "title": title,
                "location": loc_str,
                "is_us": 1 if _is_us_job(loc_str, extra_text=title, country_code=cc) else 0,
                "apply_url": j.get("url") or f"https://ats.rippling.com/{slug}/jobs/{jid}",
                "department": dept,
                "office": office,
                "work_mode": office,
                "employment_type": emp_type,
                "posted_at": parse_to_iso(created),
                "updated_at": "",
                "raw_timestamp": str(created),
                "content": "",
                "extracted_at": now_iso,
            })
        total_pages = int(data.get("totalPages") or 1)
        page += 1
        if page >= total_pages:
            break

    if v2_status == 200:
        return 200, extracted

    # Fallback: Rippling public ATS v1 API (returns full list in one call).
    url = f"https://api.rippling.com/platform/api/ats/v1/board/{slug}/jobs"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, list):
        return status or v2_status, []

    for j in data:
        if not isinstance(j, dict):
            continue
        jid = str(j.get("uuid") or "")
        if not jid or jid in seen_ids:
            continue
        seen_ids.add(jid)
        work_loc = (j.get("workLocation") or {}).get("label", "") if isinstance(j.get("workLocation"), dict) else ""
        dept_obj = j.get("department") or {}
        dept = (dept_obj.get("name") or dept_obj.get("label") or "") if isinstance(dept_obj, dict) else ""
        emp_obj = j.get("employmentType") or {}
        emp_label = str((emp_obj.get("label") if isinstance(emp_obj, dict) else emp_obj) or "").strip()
        emp_type = _RIPPLING_EMP_MAP.get(emp_label.upper(), emp_label)
        created = j.get("createdAt") or j.get("created_at") or ""
        title = (j.get("name") or "").strip()
        extracted.append({
            "job_id": f"rippling_{slug}_{jid}",
            "platform": "rippling",
            "company_name": company_name,
            "company_slug": slug,
            "title": title,
            "location": work_loc.strip(),
            "is_us": 1 if _is_us_job(work_loc, extra_text=title) else 0,
            "apply_url": j.get("url") or f"https://ats.rippling.com/{slug}/jobs/{jid}",
            "department": dept,
            "office": "",
            "employment_type": emp_type,
            "posted_at": parse_to_iso(created),
            "updated_at": "",
            "raw_timestamp": str(created),
            "content": "",
            "extracted_at": now_iso,
        })
    return status, extracted


_BHR_DEPT_BLOCK_RE = re.compile(
    r'<li\s+id="bhrDepartmentID_\d+"[^>]*class="BambooHR-ATS-Department-Item"[^>]*>(?P<body>.*?)(?=<li\s+id="bhrDepartmentID_|\Z)',
    re.DOTALL | re.IGNORECASE,
)
_BHR_DEPT_NAME_RE = re.compile(
    r'<div[^>]*class="BambooHR-ATS-Department-Header"[^>]*>\s*(?P<name>[^<]+?)\s*</div>',
    re.DOTALL | re.IGNORECASE,
)
_BHR_POS_RE = re.compile(
    r'<li\s+id="bhrPositionID_(?P<id>\d+)"[^>]*class="BambooHR-ATS-Jobs-Item"[^>]*>(?P<body>.*?)</li>',
    re.DOTALL | re.IGNORECASE,
)
_BHR_POS_LINK_RE = re.compile(r'<a[^>]+href="(?P<href>[^"]+)"[^>]*>\s*(?P<title>.*?)\s*</a>', re.DOTALL | re.IGNORECASE)
_BHR_POS_LOC_RE = re.compile(r'<span[^>]*class="BambooHR-ATS-Location"[^>]*>\s*(?P<loc>[^<]+?)\s*</span>', re.IGNORECASE)


async def extract_bamboohr(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    company_name = slug.replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []
    seen_ids: set = set()

    # Primary: /jobs/embed2.php (supports both legacy HTML widget and Oct 2026 JSON rollout;
    # old /careers/list endpoint was deprecated in 2024 and 404s on many tenants).
    w_url = f"https://{slug}.bamboohr.com/jobs/embed2.php"
    status, body = await http.get_text(w_url)
    if status == 200 and body:
        stripped = body.lstrip()
        parsed_json = None
        if stripped.startswith("{"):
            try:
                parsed_json = json.loads(stripped)
            except ValueError:
                parsed_json = None
        if isinstance(parsed_json, dict) and isinstance(parsed_json.get("departments"), list):
            for dept in parsed_json["departments"]:
                if not isinstance(dept, dict):
                    continue
                dept_name = re.sub(r"\s+", " ", str(dept.get("label") or "")).strip()
                for pos in dept.get("positions") or []:
                    if not isinstance(pos, dict):
                        continue
                    jid = str(pos.get("id") or "").strip()
                    title = re.sub(r"\s+", " ", str(pos.get("name") or "")).strip()
                    if not jid or not title or jid in seen_ids:
                        continue
                    seen_ids.add(jid)
                    raw_u = str(pos.get("url") or "").strip()
                    apply_u = raw_u if raw_u.startswith(("http://", "https://")) else f"https://{slug}.bamboohr.com/careers/{jid}"
                    loc_str = str(pos.get("location") or "").strip()
                    extracted.append({
                        "job_id": f"bamboohr_{slug}_{jid}",
                        "platform": "bamboohr",
                        "company_name": company_name,
                        "company_slug": slug,
                        "title": title,
                        "location": loc_str,
                        "is_us": 1 if _is_us_job(loc_str, extra_text=title) else 0,
                        "apply_url": apply_u,
                        "department": dept_name,
                        "office": "",
                        "employment_type": "",
                        "posted_at": "",
                        "updated_at": "",
                        "raw_timestamp": "",
                        "content": "",
                        "extracted_at": now_iso,
                    })
        else:
            def _parse_pos(jid: str, pos_body: str, dept_name: str) -> None:
                if jid in seen_ids:
                    return
                lm = _BHR_POS_LINK_RE.search(pos_body)
                if not lm:
                    return
                title = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", lm.group("title")))).strip()
                if not title:
                    return
                seen_ids.add(jid)
                href = html.unescape(lm.group("href")).strip()
                apply_u = href if href.startswith("http") else (f"https:{href}" if href.startswith("//") else f"https://{slug}.bamboohr.com{href}")
                loc_m = _BHR_POS_LOC_RE.search(pos_body)
                loc_str = html.unescape(loc_m.group("loc")).strip() if loc_m else ""
                extracted.append({
                    "job_id": f"bamboohr_{slug}_{jid}",
                    "platform": "bamboohr",
                    "company_name": company_name,
                    "company_slug": slug,
                    "title": title,
                    "location": loc_str,
                    "is_us": 1 if _is_us_job(loc_str, extra_text=title) else 0,
                    "apply_url": apply_u,
                    "department": dept_name,
                    "office": "",
                    "employment_type": "",
                    "posted_at": "",
                    "updated_at": "",
                    "raw_timestamp": "",
                    "content": "",
                    "extracted_at": now_iso,
                })

            consumed = 0
            for dm in _BHR_DEPT_BLOCK_RE.finditer(body):
                consumed = dm.end()
                d_body = dm.group("body")
                dnm = _BHR_DEPT_NAME_RE.search(d_body)
                dept_name = re.sub(r"\s+", " ", html.unescape(dnm.group("name"))).strip() if dnm else ""
                for pm in _BHR_POS_RE.finditer(d_body):
                    _parse_pos(pm.group("id"), pm.group("body"), dept_name)
            for pm in _BHR_POS_RE.finditer(body, pos=consumed):
                _parse_pos(pm.group("id"), pm.group("body"), "")
    else:
        # Fallback: legacy /careers/list JSON
        l_st, data = await http.get_json(f"https://{slug}.bamboohr.com/careers/list")
        if l_st != 200 or not isinstance(data, dict):
            return (l_st or status), []
        status = 200
        for j in data.get("result") or []:
            if not isinstance(j, dict):
                continue
            jid = str(j.get("id") or "")
            if not jid or jid in seen_ids:
                continue
            seen_ids.add(jid)
            loc_obj = j.get("location") or {}
            loc_str = ", ".join(filter(None, [loc_obj.get("city"), loc_obj.get("state")]))
            is_rem = bool(j.get("isRemote"))
            title = (j.get("jobOpeningName") or "").strip()
            extracted.append({
                "job_id": f"bamboohr_{slug}_{jid}",
                "platform": "bamboohr",
                "company_name": company_name,
                "company_slug": slug,
                "title": title,
                "location": loc_str.strip(),
                "is_us": 1 if _is_us_job(loc_str, extra_text=title) else 0,
                "apply_url": f"https://{slug}.bamboohr.com/careers/{jid}",
                "department": j.get("departmentLabel", ""),
                "office": "Remote" if is_rem else "",
                "work_mode": "Remote" if is_rem else "",
                "employment_type": j.get("employmentType", ""),
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            })

    # Optional detail enrichment from /careers/{id}/detail (bounded for worker timeout safety).
    if full_content and extracted:
        sem = asyncio.Semaphore(8)

        async def _bhr_enrich(rec: Dict[str, Any]) -> None:
            jid = rec["job_id"].rsplit("_", 1)[-1]
            d_url = f"https://{slug}.bamboohr.com/careers/{jid}/detail"
            async with sem:
                d_st, d_data = await http.get_json(d_url, headers={"Accept": "application/json", "X-Requested-With": "XMLHttpRequest"}, max_retries=1)
            if d_st != 200 or not isinstance(d_data, dict):
                return
            jo = (d_data.get("result") or {}).get("jobOpening") or {}
            if not isinstance(jo, dict):
                return
            if jo.get("description"):
                rec["content"] = clean_html(str(jo["description"]))[:25_000]
            if jo.get("employmentStatusLabel"):
                rec["employment_type"] = str(jo["employmentStatusLabel"]).strip()
            if jo.get("compensation"):
                rec["salary"] = str(jo["compensation"]).strip()
            if jo.get("datePosted"):
                rec["posted_at"] = parse_to_iso(jo["datePosted"])
                rec["raw_timestamp"] = str(jo["datePosted"])
            if jo.get("departmentLabel") and not rec["department"]:
                rec["department"] = str(jo["departmentLabel"]).strip()
            loc_o = jo.get("location")
            if isinstance(loc_o, dict):
                canon = ", ".join(str(loc_o.get(k) or "").strip() for k in ("city", "state", "addressCountry") if loc_o.get(k))
                if canon:
                    rec["location"] = canon
                    rec["is_us"] = 1 if _is_us_job(canon, extra_text=rec["title"], country_code=str(loc_o.get("addressCountry") or "")) else 0
            lt = str(jo.get("locationType") or "").strip().lower()
            if lt in ("1", "true") or "remote" in lt:
                rec["work_mode"] = "Remote"
                rec["office"] = "Remote"
            elif lt == "2":
                rec["work_mode"] = "Hybrid"
                rec["office"] = "Hybrid"
            elif lt == "0":
                rec["work_mode"] = "Onsite"
                rec["office"] = "Onsite"

        await asyncio.gather(*(_bhr_enrich(r) for r in extracted[:60]), return_exceptions=True)

    return status, extracted


_PINPOINT_PERIOD_MAP = {"yearly": "year", "monthly": "month", "weekly": "week", "daily": "day", "hourly": "hour"}
_PINPOINT_EXTRA_SECTIONS = (
    ("key_responsibilities", "key_responsibilities_header"),
    ("skills_knowledge_expertise", "skills_knowledge_expertise_header"),
    ("benefits", "benefits_header"),
)


async def extract_pinpoint(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://{slug}.pinpointhq.com/postings.json"
    status, body_text, _ = await http.request_raw("GET", url, headers={"Accept": "application/json"}, follow_redirects=False)
    if status in (301, 302, 303, 307, 308):
        return 404, []
    if status != 200 or not body_text:
        return status, []
    try:
        data = json.loads(body_text)
    except ValueError:
        return 0, []
    if not isinstance(data, dict):
        return 0, []

    jobs = data.get("data") or []
    company_name = slug.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()
    seen_ids: set = set()

    for j in jobs:
        if not isinstance(j, dict):
            continue
        jid = str(j.get("id") or "")
        if not jid or jid in seen_ids:
            continue
        seen_ids.add(jid)
        loc_obj = j.get("location") or {}
        loc_str = (loc_obj.get("name") or ", ".join(filter(None, [loc_obj.get("city"), loc_obj.get("province"), loc_obj.get("country")]))) if isinstance(loc_obj, dict) else str(loc_obj)
        dept = ((j.get("job") or {}).get("department") or {}).get("name", "")
        pub_at = j.get("first_published_at") or ""
        wt_raw = str(j.get("workplace_type") or j.get("workplace_type_text") or "").strip()
        work_mode = {"remote": "Remote", "hybrid": "Hybrid", "onsite": "Onsite", "on_site": "Onsite", "office": "Onsite"}.get(wt_raw.lower(), wt_raw)

        desc_parts = [str(j.get("description") or "").strip()] if j.get("description") else []
        if full_content:
            for body_k, hdr_k in _PINPOINT_EXTRA_SECTIONS:
                b = str(j.get(body_k) or "").strip()
                if b:
                    h = str(j.get(hdr_k) or "").strip()
                    desc_parts.append(f"<h3>{h}</h3>\n{b}" if h else b)
        content_raw = "\n\n".join(desc_parts)

        rec: Dict[str, Any] = {
            "job_id": f"pinpoint_{slug}_{jid}",
            "platform": "pinpoint",
            "company_name": company_name,
            "company_slug": slug,
            "title": (j.get("title") or "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if _is_us_job(loc_str, extra_text=j.get("title", ""), country_code=str(loc_obj.get("country") or "") if isinstance(loc_obj, dict) else "") else 0,
            "apply_url": j.get("url", ""),
            "department": dept,
            "office": work_mode,
            "work_mode": work_mode,
            "employment_type": j.get("employment_type_text") or j.get("employment_type") or "",
            "posted_at": parse_to_iso(pub_at),
            "updated_at": "",
            "raw_timestamp": str(pub_at or j.get("deadline_at") or ""),
            "content": clean_html(content_raw) if (full_content and content_raw) else "",
            "extracted_at": now_iso,
        }
        # Only surface compensation when recruiter explicitly marked it public.
        if j.get("compensation_visible"):
            cmin, cmax = j.get("compensation_minimum"), j.get("compensation_maximum")
            if cmin is not None or cmax is not None:
                rec["salary_min"] = cmin
                rec["salary_max"] = cmax
                if j.get("compensation_currency"):
                    rec["salary_currency"] = str(j["compensation_currency"]).upper()
                per = _PINPOINT_PERIOD_MAP.get(str(j.get("compensation_frequency") or "").lower(), "")
                if per:
                    rec["salary_period"] = per
        extracted.append(rec)
    return status, extracted


def format_location_string(loc_val: Any, is_remote: bool = False) -> str:
    """Safely converts any location representation (dict, list, string) into a clean string."""
    if loc_val is None:
        return "Remote" if is_remote else ""
    if isinstance(loc_val, str):
        return loc_val.strip()
    if isinstance(loc_val, dict):
        parts = [
            loc_val.get("city") or loc_val.get("addressLocality") or loc_val.get("name"),
            loc_val.get("state") or loc_val.get("addressRegion") or loc_val.get("region"),
            loc_val.get("country") or loc_val.get("addressCountry"),
        ]
        res = ", ".join(str(p).strip() for p in parts if p)
        return res if res else ", ".join(f"{k}: {v}" for k, v in loc_val.items() if v)
    if isinstance(loc_val, (list, tuple, set)):
        return ", ".join(format_location_string(x) for x in loc_val if x)
    return str(loc_val).strip()


# The type is an attribute value, so its "+" may be written as a character reference (ld&#x2B;json).
_LD_SCRIPT_RE = re.compile(
    r"""<script\b[^>]*\stype\s*=\s*["']application/ld(?:\+|&#x2B;|&#43;|&plus;)json["'][^>]*>(.*?)</script\s*>""",
    re.IGNORECASE | re.DOTALL,
)


def _is_job_posting(item: Any) -> bool:
    kind = item.get("@type") if isinstance(item, dict) else None
    kinds = kind if isinstance(kind, list) else [kind]
    return any(isinstance(k, str) and k.lower() == "jobposting" for k in kinds)


def extract_jsonld_job_postings(html: str) -> List[Dict[str, Any]]:
    """Helper to extract schema.org JobPosting objects from HTML script tags."""
    jobs: List[Dict[str, Any]] = []
    if not html:
        return jobs
    for block in _LD_SCRIPT_RE.findall(html):
        parsed = None
        # strict=False: some templates leave raw line breaks inside strings (Paradox);
        # others entity-encode the JSON quotes (&quot;).
        for text in (block.strip(), html_lib.unescape(block.strip())):
            try:
                parsed = json.loads(text, strict=False)
                break
            except ValueError:
                continue
        if parsed is None:
            continue
        pending = list(parsed) if isinstance(parsed, list) else [parsed]
        while pending:
            item = pending.pop(0)
            if not isinstance(item, dict):
                continue
            if _is_job_posting(item):
                jobs.append(item)
            elif isinstance(item.get("@graph"), list):
                pending.extend(item["@graph"])
    return jobs


def _jsonld_base_salary(bs: Any) -> Optional[Dict[str, Any]]:
    """Pay from a JobPosting baseSalary, or None. Amounts may sit in the nested
    QuantitativeValue or on the salary itself; numbers may arrive as text. The
    currency is the posting's own code, never assumed (no default to USD)."""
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

    def num(v: Any) -> Optional[float]:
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

    low, high = num(holder.get("minValue")), num(holder.get("maxValue"))
    if low is None and high is None:
        low = high = num(holder.get("value"))
    if low is None and high is None:
        return None
    if (low is not None and low <= 0) or (high is not None and high <= 0) or (low is not None and high is not None and low > high):
        return None
    cur = bs.get("currency")
    cur = cur.strip().upper() if isinstance(cur, str) and re.fullmatch(r"\s*[A-Za-z]{3}\s*", cur) else None
    period = None
    ut = str(unit or "").lower()
    for k_u, v_u in (("hour", "hour"), ("year", "year"), ("annual", "year"), ("month", "month"), ("week", "week"), ("day", "day")):
        if k_u in ut:
            period = v_u
            break
    return {"min": low, "max": high, "currency": cur, "period": period}


_GEM_BASE_URL = "https://jobs.gem.com"
_GEM_GRAPHQL_URL = f"{_GEM_BASE_URL}/api/public/graphql/batch"
_GEM_DETAIL_BATCH_SIZE = 20
_GEM_MAX_ENRICH_JOBS = 200
_GEM_LIST_QUERY = """
query JobBoardList($boardId: String!) {
  oatsExternalJobPostings(boardId: $boardId) {
    jobPostings {
      id
      extId
      title
      locations { id name city isoCountry isRemote extId __typename }
      job {
        id
        department { id name extId __typename }
        locationType
        employmentType
        __typename
      }
      __typename
    }
    __typename
  }
}
"""
_GEM_DETAIL_QUERY = """
query ExternalJobPostingQuery($boardId: String!, $extId: String!) {
  oatsExternalJobPosting(boardId: $boardId, extId: $extId) {
    id
    title
    descriptionHtml
    extId
    startDateTs
    firstPublishedTsSec
    companyUrl
    locations { id extId name city isoCountry isRemote __typename }
    job {
      id
      locationType
      employmentType
      requisitionId
      teamDisplayName
      department { id extId name __typename }
      __typename
    }
    compensationHtml
    __typename
  }
}
"""
_GEM_EMP_MAP = {
    "FULL_TIME": "FULL_TIME", "FULLTIME": "FULL_TIME",
    "PART_TIME": "PART_TIME", "PARTTIME": "PART_TIME",
    "CONTRACT": "CONTRACT", "CONTRACTOR": "CONTRACT",
    "TEMPORARY": "TEMPORARY", "TEMP": "TEMPORARY",
    "INTERN": "INTERN", "INTERNSHIP": "INTERN",
}


def _gem_epoch_sec_to_iso(ts: Any) -> str:
    if isinstance(ts, (int, float)) and not isinstance(ts, bool) and ts > 0:
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
        except (OSError, OverflowError, ValueError):
            return ""
    return ""


def _gem_format_locations(locations: Any) -> Tuple[str, str]:
    if not isinstance(locations, list) or not locations:
        return "", ""
    labels: List[str] = []
    ccs: set = set()
    is_rem = False
    for loc in locations:
        if not isinstance(loc, dict):
            continue
        if loc.get("isRemote") is True:
            is_rem = True
        cc = str(loc.get("isoCountry") or "").strip().upper()
        if cc:
            ccs.add(cc)
        parts = [str(loc.get("city") or "").strip(), cc]
        lbl = ", ".join(p for p in parts if p) or str(loc.get("name") or "").strip()
        if lbl:
            labels.append(lbl)
    loc_str = "; ".join(dict.fromkeys(labels))
    if not loc_str and is_rem:
        loc_str = "Remote"
    country_out = "US" if "US" in ccs else (next(iter(ccs)) if len(ccs) == 1 else "")
    return loc_str, country_out


async def extract_gem(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    slug_clean = (slug or "").strip().strip("/")
    if slug_clean.startswith(("http://", "https://")):
        slug_clean = urlparse(slug_clean).path.strip("/").split("/")[0]
    if not slug_clean:
        return 400, []
    company_name = slug_clean.replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    gql_headers = {
        "Origin": _GEM_BASE_URL,
        "Referer": f"{_GEM_BASE_URL}/{quote(slug_clean, safe='')}",
    }
    list_payload = [{
        "operationName": "JobBoardList",
        "variables": {"boardId": slug_clean},
        "query": _GEM_LIST_QUERY,
    }]
    status, batch = await http.post_json(_GEM_GRAPHQL_URL, list_payload, headers=gql_headers, max_retries=1)
    if status == 200 and isinstance(batch, list) and batch:
        first = batch[0] if isinstance(batch[0], dict) else {}
        if first.get("errors"):
            return 404, []
        postings = (((first.get("data") or {}).get("oatsExternalJobPostings") or {}).get("jobPostings")) or []
        if postings:
            b_st, _, _ = await http.request_raw("HEAD", f"{_GEM_BASE_URL}/{quote(slug_clean, safe='')}", follow_redirects=True)
            if b_st == 404:
                return 404, []
        extracted: List[Dict[str, Any]] = []
        id_to_job: Dict[str, Dict[str, Any]] = {}
        for p in postings:
            if not isinstance(p, dict):
                continue
            ext_id = str(p.get("extId") or p.get("id") or "").strip()
            title = str(p.get("title") or "").strip()
            if not ext_id or not title:
                continue
            raw_locs = p.get("locations")
            loc_str, cc = _gem_format_locations(raw_locs)
            is_rem = isinstance(raw_locs, list) and any(isinstance(l, dict) and l.get("isRemote") is True for l in raw_locs)
            job_obj = p.get("job") if isinstance(p.get("job"), dict) else {}
            dept_obj = job_obj.get("department") if isinstance(job_obj.get("department"), dict) else {}
            emp_raw = str(job_obj.get("employmentType") or "").strip()
            emp_type = _GEM_EMP_MAP.get(emp_raw.upper(), emp_raw)
            loc_type = str(job_obj.get("locationType") or "").strip()
            rec = {
                "job_id": f"gem_{slug_clean}_{ext_id}",
                "platform": "gem",
                "company_name": company_name,
                "company_slug": slug_clean,
                "title": title,
                "location": loc_str,
                "is_us": 1 if _is_us_job(loc_str, extra_text=title, country_code=cc) else 0,
                "apply_url": f"{_GEM_BASE_URL}/{quote(slug_clean, safe='')}/{quote(ext_id, safe='')}",
                "department": str(dept_obj.get("name") or "").strip(),
                "office": "Remote" if is_rem else "",
                "employment_type": emp_type,
                "work_mode": loc_type,
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            }
            extracted.append(rec)
            id_to_job[ext_id] = rec

        if full_content and id_to_job:
            ext_ids = list(id_to_job.keys())[:_GEM_MAX_ENRICH_JOBS]
            sem = asyncio.Semaphore(4)

            async def _fetch_batch(batch_ids: List[str]) -> None:
                payload = [{
                    "operationName": "ExternalJobPostingQuery",
                    "variables": {"boardId": slug_clean, "extId": eid},
                    "query": _GEM_DETAIL_QUERY,
                } for eid in batch_ids]
                async with sem:
                    b_st, results = await http.post_json(_GEM_GRAPHQL_URL, payload, headers=gql_headers, max_retries=1)
                if b_st != 200 or not isinstance(results, list):
                    return
                for eid, res in zip(batch_ids, results):
                    if not isinstance(res, dict) or res.get("errors"):
                        continue
                    detail = (res.get("data") or {}).get("oatsExternalJobPosting")
                    if not isinstance(detail, dict):
                        continue
                    rec = id_to_job[eid]
                    desc_html = detail.get("descriptionHtml") or ""
                    if isinstance(desc_html, str) and desc_html.strip():
                        rec["content"] = clean_html(desc_html)
                    for key in ("firstPublishedTsSec", "startDateTs"):
                        iso = _gem_epoch_sec_to_iso(detail.get(key))
                        if iso:
                            rec["posted_at"] = iso
                            rec["raw_timestamp"] = str(detail.get(key))
                            break
                    comp_html = detail.get("compensationHtml") or ""
                    if isinstance(comp_html, str) and comp_html.strip():
                        rec["salary"] = clean_html(comp_html)[:500]
                    d_job = detail.get("job") if isinstance(detail.get("job"), dict) else {}
                    if d_job.get("employmentType") and not rec["employment_type"]:
                        raw_e = str(d_job["employmentType"])
                        rec["employment_type"] = _GEM_EMP_MAP.get(raw_e.upper(), raw_e)
                    if d_job.get("locationType") and not rec.get("work_mode"):
                        rec["work_mode"] = str(d_job["locationType"])

            batches = [ext_ids[i:i + _GEM_DETAIL_BATCH_SIZE] for i in range(0, len(ext_ids), _GEM_DETAIL_BATCH_SIZE)]
            await asyncio.gather(*(_fetch_batch(b) for b in batches), return_exceptions=True)

        return 200, extracted

    # Avoid hammering legacy api.gem.com during active 503 outages on jobs.gem.com.
    if status == 503:
        return 503, []

    # Fallback to legacy REST API if GraphQL endpoint moved/404s.
    url = f"https://api.gem.com/job_board/v0/{slug_clean}/job_posts"
    l_status, data = await http.get_json(url)
    if l_status != 200:
        return (l_status or status), []
    items = data if isinstance(data, list) else ((data or {}).get("job_posts") or [])
    extracted = []
    for j in items:
        if not isinstance(j, dict):
            continue
        job_id = j.get("id") or (j.get("absolute_url") or "").rstrip("/").split("/")[-1] or str(hash(j.get("title", "")))
        loc = format_location_string(j.get("location"), is_remote=bool(j.get("is_remote")))
        pub = j.get("published_at") or j.get("created_at") or ""
        content_raw = j.get("content") or ""
        extracted.append({
            "job_id": f"gem_{slug_clean}_{job_id}",
            "platform": "gem",
            "company_name": company_name,
            "company_slug": slug_clean,
            "title": (j.get("title") or "").strip(),
            "location": loc,
            "is_us": 1 if _is_us_job(loc, extra_text=j.get("title", "")) else 0,
            "apply_url": j.get("absolute_url") or f"{_GEM_BASE_URL}/{slug_clean}/{job_id}",
            "department": j.get("department") or "",
            "office": "Remote" if j.get("is_remote") else "",
            "employment_type": j.get("employment_type") or "",
            "posted_at": parse_to_iso(pub),
            "updated_at": "",
            "raw_timestamp": str(pub),
            "content": clean_html(content_raw) if full_content else "",
            "extracted_at": now_iso,
        })
    return l_status, extracted


async def extract_dover(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    cid = slug
    url = f"https://app.dover.com/api/v1/careers-page/{cid}/jobs?limit=100&offset=0"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, dict):
        res_st, res_data = await http.get_json(f"https://app.dover.com/api/v1/careers-page-slug/{slug}")
        if res_st == 200 and isinstance(res_data, dict) and res_data.get("id"):
            cid = res_data["id"]
            status, data = await http.get_json(f"https://app.dover.com/api/v1/careers-page/{cid}/jobs?limit=100&offset=0")

    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()
    company_name = slug.replace("-", " ").title()
    if status == 200 and isinstance(data, dict):
        jobs = data.get("results") or data.get("jobs") or []
        for j in jobs:
            loc_list = j.get("locations") or []
            loc_str = ""
            if loc_list and isinstance(loc_list, list):
                first_loc = loc_list[0] if isinstance(loc_list[0], dict) else {}
                opt = first_loc.get("location_option") or {} if isinstance(first_loc.get("location_option"), dict) else {}
                loc_str = opt.get("display_name") or f"{opt.get('city', '')}, {opt.get('state', '')}".strip(", ")
            if not loc_str:
                loc_str = format_location_string(j.get("location"))
            is_rem = j.get("workplace_type") == "REMOTE" or bool(j.get("remote")) or "remote" in loc_str.lower()
            created = j.get("created_at") or j.get("date_posted") or ""
            jid = str(j.get("id") or hash(j.get("title", "")))
            extracted.append({
                "job_id": f"dover_{slug}_{jid}",
                "platform": "dover",
                "company_name": company_name,
                "company_slug": slug,
                "title": (j.get("title") or "").strip(),
                "location": loc_str,
                "is_us": 1 if _is_us_job(loc_str, extra_text=j.get("title", "")) else 0,
                "apply_url": f"https://app.dover.com/apply/{slug}/{jid}",
                "department": j.get("department") or "",
                "office": "Remote" if is_rem else "",
                "employment_type": j.get("type") or j.get("employment_type") or "",
                "posted_at": parse_to_iso(created),
                "updated_at": "",
                "raw_timestamp": str(created),
                "content": clean_html(j.get("description", "")) if full_content else "",
                "extracted_at": now_iso,
            })
        if extracted:
            return 200, extracted

    url_html = f"https://app.dover.com/apply/{slug}"
    st, html = await http.get_text(url_html)
    if st == 200 and html:
        ld_jobs = extract_jsonld_job_postings(html)
        for j in ld_jobs:
            title = j.get("title", "").strip()
            loc_obj = j.get("jobLocation", {}).get("address", {}) if isinstance(j.get("jobLocation"), dict) else {}
            loc = f"{loc_obj.get('addressLocality', '')}, {loc_obj.get('addressRegion', '')}".strip(", ")
            date_p = j.get("datePosted") or ""
            extracted.append({
                "job_id": f"dover_{slug}_{hash(title)}",
                "platform": "dover",
                "company_name": company_name,
                "company_slug": slug,
                "title": title,
                "location": loc,
                "is_us": 1 if is_us_location(loc, extra_text=title) else 0,
                "apply_url": j.get("url") or url_html,
                "department": "",
                "office": "",
                "employment_type": j.get("employmentType") or "",
                "posted_at": parse_to_iso(date_p),
                "updated_at": "",
                "raw_timestamp": str(date_p),
                "content": clean_html(j.get("description", "")) if full_content else "",
                "extracted_at": now_iso,
            })
        return 200, extracted
    return status, []


_JV_PAGE_RE = re.compile(r"(\d+)\s*-\s*(\d+)\s+of\s+(\d+)", re.I)
_JV_MAX_PAGES = 25
_JV_GENERIC_LOC_RE = re.compile(r"^\d+\s+Locations?$", re.I)


def _jv_parse_page(html_text: str, slug: str, company_name: str, now_iso: str) -> Tuple[List[Dict[str, Any]], Optional[Tuple[int, int, int]]]:
    page_jobs: List[Dict[str, Any]] = []
    seen_p: set = set()
    matches = re.findall(
        r'<td[^>]*class=[\"\'][^\"\']*jv-job-list-name[^\"\']*[\"\'][^>]*>\s*<a[^>]*href=[\"\'](/[^\"\']+/job/([^\"?#]+))[\"\'][^>]*>(.*?)</a>(?:.*?<td[^>]*class=[\"\'][^\"\']*jv-job-list-location[^\"\']*[\"\'][^>]*>(.*?)</td>)?',
        html_text, re.DOTALL | re.I,
    )
    for path, jid, title_h, loc_h in matches:
        if jid in seen_p:
            continue
        seen_p.add(jid)
        t_clean = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", title_h))).strip()
        if not t_clean:
            continue
        loc_str = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", loc_h or ""))).strip()
        page_jobs.append({
            "job_id": f"jobvite_{slug}_{jid}",
            "platform": "jobvite",
            "company_name": company_name,
            "company_slug": slug,
            "title": t_clean,
            "location": loc_str,
            "is_us": 1 if _is_us_job(loc_str, extra_text=t_clean) else 0,
            "apply_url": f"https://jobs.jobvite.com{path}",
            "department": "",
            "office": "",
            "employment_type": "",
            "posted_at": "",
            "updated_at": "",
            "raw_timestamp": "",
            "content": "",
            "extracted_at": now_iso,
        })
    pm = _JV_PAGE_RE.search(html.unescape(re.sub(r"<[^>]+>", " ", html_text)))
    rng = (int(pm.group(1)), int(pm.group(2)), int(pm.group(3))) if pm else None
    return page_jobs, rng


async def extract_jobvite(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    slug_clean = (slug or "").strip().strip("/")
    base_url = f"https://jobs.jobvite.com/{slug_clean}"
    company_name = slug_clean.rsplit("/", 1)[-1].replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    status, first_html, rh = await http.request_raw("GET", f"{base_url}/search?p=0", follow_redirects=False)
    if status in (301, 302, 303, 307, 308):
        loc = rh.get("location", "")
        if "jobs.jobvite.com" not in loc:
            return 404, []
        status, first_html, _ = await http.request_raw("GET", urljoin(base_url, loc), follow_redirects=True)
    if status != 200 or not first_html:
        return status, []

    jobs_map: Dict[str, Dict[str, Any]] = {}
    seams: List[int] = []
    p0_jobs, p0_rng = _jv_parse_page(first_html, slug_clean, company_name, now_iso)
    for rec in p0_jobs:
        jobs_map[rec["job_id"]] = rec
    if p0_rng:
        _, end, total = p0_rng
        page = 1
        while end < total and page < _JV_MAX_PAGES:
            p_st, p_html = await http.get_text(f"{base_url}/search?p={page}", max_retries=1)
            if p_st != 200 or not p_html:
                break
            pj, pr = _jv_parse_page(p_html, slug_clean, company_name, now_iso)
            if not pj:
                break
            for rec in pj:
                if rec["job_id"] in jobs_map:
                    seams.append(page)
                else:
                    jobs_map[rec["job_id"]] = rec
            if not pr or pr[1] <= end:
                break
            end = pr[1]
            page += 1
        # Seam retry for equal-title boundary duplicates without tie-breaker.
        if len(jobs_map) < total and seams:
            for rp in sorted({p for s in seams for p in (max(0, s - 1), s)}):
                p_st, p_html = await http.get_text(f"{base_url}/search?p={rp}", max_retries=1)
                if p_st == 200 and p_html:
                    pj, _ = _jv_parse_page(p_html, slug_clean, company_name, now_iso)
                    for rec in pj:
                        jobs_map.setdefault(rec["job_id"], rec)
    elif not jobs_map:
        # Fallback: JSON-LD on listing page
        for j in extract_jsonld_job_postings(first_html):
            title = (j.get("title") or "").strip()
            if not title:
                continue
            jloc = j.get("jobLocation")
            locs = jloc if isinstance(jloc, list) else [jloc]
            loc_parts = []
            for lo in locs:
                if isinstance(lo, dict) and isinstance(lo.get("address"), dict):
                    a = lo["address"]
                    s = ", ".join(str(a.get(k) or "").strip() for k in ("addressLocality", "addressRegion", "addressCountry") if a.get(k))
                    if s:
                        loc_parts.append(s)
            loc = "; ".join(dict.fromkeys(loc_parts))
            u = j.get("url") or ""
            jid = u.rstrip("/").split("/")[-1] if u else str(hash(title))
            date_p = j.get("datePosted") or ""
            jobs_map[f"jobvite_{slug_clean}_{jid}"] = {
                "job_id": f"jobvite_{slug_clean}_{jid}",
                "platform": "jobvite",
                "company_name": (j.get("hiringOrganization") or {}).get("name") or company_name if isinstance(j.get("hiringOrganization"), dict) else company_name,
                "company_slug": slug_clean,
                "title": title,
                "location": loc,
                "is_us": 1 if _is_us_job(loc, extra_text=title) else 0,
                "apply_url": u if u.startswith("http") else f"https://jobs.jobvite.com{u}",
                "department": j.get("industry") or "",
                "office": "",
                "employment_type": str(j.get("employmentType") or ""),
                "posted_at": parse_to_iso(date_p),
                "updated_at": "",
                "raw_timestamp": str(date_p),
                "content": clean_html(j.get("description", "")) if full_content else "",
                "extracted_at": now_iso,
            }

    extracted = list(jobs_map.values())
    if full_content and extracted:
        sem = asyncio.Semaphore(6)

        async def _jv_enrich(rec: Dict[str, Any]) -> None:
            url_d = rec["apply_url"]
            async with sem:
                d_st, d_html, d_hdrs = await http.request_raw("GET", url_d, follow_redirects=False)
                if d_st in (301, 302, 303, 307, 308):
                    tgt = urljoin(url_d, d_hdrs.get("location", ""))
                    if "jobs.jobvite.com" not in tgt:
                        # Ask Jobvite directly (nl=1 skips redirect to employer's custom site).
                        nl_url = f"{url_d}{'&' if '?' in url_d else '?'}nl=1"
                        d_st, d_html, _ = await http.request_raw("GET", nl_url, follow_redirects=True)
                    else:
                        d_st, d_html, _ = await http.request_raw("GET", tgt, follow_redirects=True)
            if d_st != 200 or not d_html:
                return
            for ld in extract_jsonld_job_postings(d_html):
                if ld.get("description"):
                    rec["content"] = clean_html(str(ld["description"]))[:25_000]
                if ld.get("datePosted"):
                    rec["posted_at"] = parse_to_iso(ld["datePosted"])
                    rec["raw_timestamp"] = str(ld["datePosted"])
                org = ld.get("hiringOrganization")
                if isinstance(org, dict) and org.get("name"):
                    rec["company_name"] = str(org["name"]).strip()
                if ld.get("industry") and not rec["department"]:
                    rec["department"] = str(ld["industry"]).strip()
                if ld.get("employmentType"):
                    ev = ld["employmentType"]
                    rec["employment_type"] = str(ev[0] if isinstance(ev, list) and ev else ev)
                jlt = ld.get("jobLocationType")
                if (isinstance(jlt, str) and jlt.upper() in ("TELECOMMUTE", "REMOTE")) or (isinstance(jlt, list) and any(str(x).upper() in ("TELECOMMUTE", "REMOTE") for x in jlt)):
                    rec["work_mode"] = "Remote"
                    rec["office"] = "Remote"
                jloc = ld.get("jobLocation")
                cands = jloc if isinstance(jloc, list) else [jloc]
                lp_list = []
                for c in cands:
                    if isinstance(c, dict) and isinstance(c.get("address"), dict):
                        a = c["address"]
                        parts = [str(a.get(k).get("name") if isinstance(a.get(k), dict) else a.get(k) or "").strip() for k in ("addressLocality", "addressRegion", "addressCountry")]
                        s = ", ".join(p for p in parts if p)
                        if s:
                            lp_list.append(s)
                if lp_list and (not rec["location"] or _JV_GENERIC_LOC_RE.match(rec["location"])):
                    rec["location"] = "; ".join(dict.fromkeys(lp_list))
                    rec["is_us"] = 1 if _is_us_job(rec["location"], extra_text=rec["title"]) else 0
                pay = _jsonld_base_salary(ld.get("baseSalary"))
                if pay:
                    rec["salary_min"], rec["salary_max"] = pay["min"], pay["max"]
                    if pay["currency"]:
                        rec["salary_currency"] = pay["currency"]
                    if pay["period"]:
                        rec["salary_period"] = pay["period"]
                break

        await asyncio.gather(*(_jv_enrich(r) for r in extracted[:50]), return_exceptions=True)

    return 200, extracted


_JAZZ_ROW_RE = re.compile(r'<tr\s+id="row_job_[^"]+"[^>]*>(?P<body>.*?)</tr>', re.DOTALL | re.I)
_JAZZ_TITLE_RE = re.compile(r'<a[^>]+class="[^"]*job_title_link[^"]*"[^>]+href="/apply/jobs/details/(?P<id>(?:[A-Za-z0-9_-]|%[a-f0-9]{2})+)/?(?:[?#][^"]*)?"[^>]*>(?P<title>.*?)</a>', re.DOTALL | re.I)
_JAZZ_DEPT_RE = re.compile(r'<span[^>]*class="[^"]*resumator_department[^"]*"[^>]*>(?P<dept>.*?)</span>', re.DOTALL | re.I)


async def extract_jazzhr(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    company_name = slug.replace("-", " ").title()
    extracted: List[Dict[str, Any]] = []
    seen: set = set()
    now_iso = datetime.now(timezone.utc).isoformat()

    # Primary: structured /apply/jobs table (includes department!).
    status, body = await http.get_text(f"https://{slug}.applytojob.com/apply/jobs")
    if status == 200 and body:
        for rm in _JAZZ_ROW_RE.finditer(body):
            rb = rm.group("body")
            tm = _JAZZ_TITLE_RE.search(rb)
            if not tm:
                continue
            jid = tm.group("id")
            if jid in seen:
                continue
            seen.add(jid)
            t_clean = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", tm.group("title")))).strip()
            if not t_clean:
                continue
            dm = _JAZZ_DEPT_RE.search(rb)
            dept = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", dm.group("dept")))).strip() if dm else ""
            tds = re.findall(r"<td[^>]*>(.*?)</td>", rb, re.DOTALL | re.I)
            loc_str = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", tds[-1]))).strip() if len(tds) >= 2 else ""
            extracted.append({
                "job_id": f"jazzhr_{slug}_{jid}",
                "platform": "jazzhr",
                "company_name": company_name,
                "company_slug": slug,
                "title": t_clean,
                "location": loc_str,
                "is_us": 1 if _is_us_job(loc_str, extra_text=t_clean) else 0,
                "apply_url": f"https://{slug}.applytojob.com/apply/jobs/details/{jid}",
                "department": dept,
                "office": "",
                "employment_type": "",
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            })
        if extracted:
            return 200, extracted

    # Fallback: legacy /apply page theme
    st2, html_legacy = await http.get_text(f"https://{slug}.applytojob.com/apply")
    if st2 != 200 or not html_legacy:
        return (status or st2), []
    matches = re.findall(
        r'<a[^>]*href=[\"\'](https?://[^/]+/apply/([a-zA-Z0-9_-]+)/[^\"]+)[\"\'][^>]*>([^<]+)</a>(?:.*?<ul class=[\"\']list-inline[\"\']><li>(?:<i[^>]*></i>\s*)?([^<]+))?',
        html_legacy, re.DOTALL | re.I,
    )
    for a_url, jid, title, loc in matches:
        if jid in seen:
            continue
        seen.add(jid)
        loc_str = re.sub(r"\s+", " ", (loc or "")).strip()
        t_clean = title.strip()
        extracted.append({
            "job_id": f"jazzhr_{slug}_{jid}",
            "platform": "jazzhr",
            "company_name": company_name,
            "company_slug": slug,
            "title": t_clean,
            "location": loc_str,
            "is_us": 1 if _is_us_job(loc_str, extra_text=t_clean) else 0,
            "apply_url": a_url,
            "department": "",
            "office": "",
            "employment_type": "",
            "posted_at": "",
            "updated_at": "",
            "raw_timestamp": "",
            "content": "",
            "extracted_at": now_iso,
        })
    return 200, extracted


async def _trakstar_account_closed(http: AsyncHTTPClient, jobs: List[Dict[str, Any]]) -> bool:
    """Trakstar feed keeps listing openings after an account closes; probe 1 hire.trakstar.com job page."""
    probe_url = next(
        (j["apply_url"] for j in jobs if re.match(r"https?://[a-z0-9-]+\.hire\.trakstar\.com/", j.get("apply_url", ""), re.I)),
        "",
    )
    if not probe_url:
        return False
    st, body, _ = await http.request_raw("GET", probe_url, headers={"Accept": "text/html"}, follow_redirects=False)
    return st == 404 and "no longer using Trakstar Hire" in (body or "")


async def extract_trakstar(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    company_name = slug.replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []
    seen_ids: set = set()

    # 1. Native RSS Feed parsed safely with ElementTree (handles CDATA & multiline tags)
    url_feed = f"https://{slug}.hire.trakstar.com/jobfeeds/{slug}"
    st, xml_text = await http.get_text(url_feed)
    if st == 200 and xml_text and "<item" in xml_text:
        try:
            root = ET.fromstring(xml_text)
            for it in root.iter("item"):
                title = (it.findtext("title") or "").strip()
                link = (it.findtext("link") or "").strip()
                pub_d = (it.findtext("pubDate") or "").strip()
                desc = (it.findtext("description") or "").strip()
                city = state = country = ""
                for child in it:
                    tag_l = child.tag.split("}")[-1].lower()
                    val = (child.text or "").strip()
                    if tag_l == "locationcity":
                        city = val
                    elif tag_l == "locationstate":
                        state = val
                    elif tag_l == "locationcountry":
                        country = val
                loc = ", ".join(p for p in (city, state, country) if p)
                jid = link.rstrip("/").split("/")[-1] if link else str(hash(title))
                if not title or jid in seen_ids:
                    continue
                seen_ids.add(jid)
                is_rem = "remote" in city.lower() or "remote" in title.lower()
                extracted.append({
                    "job_id": f"trakstar_{slug}_{jid}",
                    "platform": "trakstar",
                    "company_name": company_name,
                    "company_slug": slug,
                    "title": title,
                    "location": loc,
                    "is_us": 1 if _is_us_job(loc, extra_text=title, country_code=country) else 0,
                    "apply_url": link or f"https://{slug}.hire.trakstar.com/jobs/{jid}/",
                    "department": "",
                    "office": "Remote" if is_rem else "",
                    "employment_type": "",
                    "posted_at": parse_to_iso(pub_d),
                    "updated_at": "",
                    "raw_timestamp": pub_d,
                    "content": clean_html(desc) if full_content else "",
                    "extracted_at": now_iso,
                })
        except ET.ParseError:
            pass
        if extracted:
            if await _trakstar_account_closed(http, extracted):
                return 404, []
            return 200, extracted

    # 2. Paginated Recruiterbox jsapi (trusts meta.total because non-final pages can return 99)
    offset = 0
    page_limit = 100
    first_status = 0
    for _ in range(20):
        api_url = f"https://jsapi.recruiterbox.com/v1/openings?client_name={quote(slug, safe='')}&offset={offset}&limit={page_limit}"
        p_st, body, _ = await http.request_raw("GET", api_url, headers={"Accept": "application/json"})
        if offset == 0:
            first_status = p_st
        if p_st == 400 and "Invalid client name" in (body or ""):
            return 404, []
        if p_st != 200 or not body:
            break
        try:
            data = json.loads(body)
        except ValueError:
            break
        if not isinstance(data, dict):
            break
        openings = data.get("objects") or []
        if not openings:
            break
        for o in openings:
            if not isinstance(o, dict):
                continue
            raw_id = o.get("id")
            jid = str(raw_id).strip() if raw_id is not None else ""
            if not jid or jid in seen_ids:
                continue
            seen_ids.add(jid)
            title = (o.get("title") or "").strip()
            loc_obj = o.get("location") or {}
            if isinstance(loc_obj, dict):
                loc = ", ".join(str(loc_obj.get(k) or "").strip() for k in ("city", "state", "country") if loc_obj.get(k))
                cc = str(loc_obj.get("country") or "").strip()
            else:
                loc, cc = str(loc_obj), ""
            remote = o.get("allows_remote") is True
            created = o.get("created_on") or o.get("updated_on") or ""
            canon_co = str(o.get("client_name") or "").strip() or company_name
            extracted.append({
                "job_id": f"trakstar_{slug}_{jid}",
                "platform": "trakstar",
                "company_name": canon_co,
                "company_slug": slug,
                "title": title,
                "location": loc,
                "is_us": 1 if _is_us_job(loc, extra_text=title, country_code=cc) else 0,
                "apply_url": o.get("hosted_url") or f"https://{slug}.hire.trakstar.com/jobs/fk0{jid}/",
                "department": (o.get("team") or {}).get("name", "") if isinstance(o.get("team"), dict) else str(o.get("team") or ""),
                "office": "Remote" if remote else "",
                "employment_type": o.get("position_type") or "",
                "posted_at": parse_to_iso(created),
                "updated_at": "",
                "raw_timestamp": str(created),
                "content": clean_html(o.get("description", "")) if full_content else "",
                "extracted_at": now_iso,
            })
        meta = data.get("meta") if isinstance(data.get("meta"), dict) else {}
        total = meta.get("total")
        offset += len(openings)
        if isinstance(total, int):
            if offset >= total:
                break
        elif len(openings) < page_limit:
            break

    if extracted:
        if await _trakstar_account_closed(http, extracted):
            return 404, []
        return 200, extracted

    # 3. HTML parsing fallback
    url_html = f"https://{slug}.hire.trakstar.com"
    st_h, html_t = await http.get_text(url_html)
    if st_h == 200 and html_t:
        matches = re.findall(
            r'<a[^>]*href=[\"\'](/jobs/fk0([a-zA-Z0-9]+)/?)[\"\'][^>]*>([^<]+)</a>(?:.*?<span[^>]*class=[\"\']meta-item[^\"\']*location[^\"]*[\"\'][^>]*>([^<]+))?',
            html_t, re.DOTALL | re.I,
        )
        for path, jid, title, loc in matches:
            loc_str = (loc or "").strip()
            t_clean = title.strip()
            extracted.append({
                "job_id": f"trakstar_{slug}_{jid}",
                "platform": "trakstar",
                "company_name": company_name,
                "company_slug": slug,
                "title": t_clean,
                "location": loc_str,
                "is_us": 1 if _is_us_job(loc_str, extra_text=t_clean) else 0,
                "apply_url": f"https://{slug}.hire.trakstar.com{path}",
                "department": "",
                "office": "",
                "employment_type": "",
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            })
        if extracted:
            return 200, extracted
    return (first_status or st or st_h), []


# Boards that page through slow HTML or small JSON pages get a longer per-board limit.
# Each scraper stops at its own budget, a little under this limit, and keeps what it has.
_PAGED_BOARD_PLATFORMS = frozenset({"avature", "fountain"})
_PAGED_BOARD_TIMEOUT = 60.0
_PAGED_BOARD_BUDGET = 50.0
_AVATURE_MAX_PAGES = 40
_AVATURE_JOB_TYPE_RE = re.compile(
    r"^(?:professional|internship.*|intern|full[- ]?time|part[- ]?time|permanent|temporary|contract(?:or)?|"
    r"graduate.*|student|apprentice(?:ship)?|experienced|entry level|regular|seasonal|on[- ]?site|hybrid|remote)$", re.I)
_AVATURE_DETAIL_RE = re.compile(r'<a\b[^>]*\bhref="(https?://[^"]+/JobDetail/[^"/?#]+/(\d+))[^"]*"[^>]*>(.*?)</a>', re.S | re.I)
_AVATURE_LABEL_RE = re.compile(
    r'(?:field__label|__label|label)[^>]*>\s*(?:Work\s+)?(?:Job\s+)?Locations?\s*:?\s*</[^>]+>\s*<[^>]+>(.*?)</', re.S | re.I)
_AVATURE_SUBTITLE_RE = re.compile(r'class="[^"]*__subtitle[^"]*"[^>]*>(.*?)</div>', re.S | re.I)
_AVATURE_DATE_RE = re.compile(r'\b(\d{1,2}[-/ ](?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*[-/ ,]+\d{4}|\d{4}-\d{2}-\d{2}|(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]* \d{1,2},? \d{4})\b', re.I)
_AVATURE_NOISE_RE = re.compile(r'^(?:posted|req|job\s*(?:number|id|no)|ref|requisition|id\b|#)|^[\d#.,\s-]+$', re.I)


def _avature_text(fragment: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", fragment or ""))).strip(" ,;|-")


def _avature_search_url(slug_or_url: str) -> str:
    raw = (slug_or_url or "").strip()
    if not raw.startswith(("http://", "https://")):
        raw = f"https://{raw}"
    parsed = urlparse(raw)
    host = (parsed.hostname or "").lower()
    if not host:
        return ""
    parts = [p for p in parsed.path.split("/") if p]
    if "SearchJobs" in parts:
        parts = parts[:parts.index("SearchJobs")]
    locale = parts.pop(0) if parts and re.fullmatch(r"[a-z]{2}_[A-Z]{2}", parts[0]) else ""
    section = parts[0] if parts else "careers"
    return f"https://{host}" + (f"/{locale}" if locale else "") + f"/{section}/SearchJobs"


def _avature_card_fields(card_html: str) -> Tuple[str, str]:
    """Return (location, posted_raw) from one Avature search-result card."""
    location = ""
    m = _AVATURE_LABEL_RE.search(card_html)
    if m:
        location = _avature_text(m.group(1))
    posted = ""
    d = _AVATURE_DATE_RE.search(_avature_text(card_html))
    if d:
        posted = d.group(1)
    if not location:
        sub = _AVATURE_SUBTITLE_RE.search(card_html)
        if sub:
            pieces = [_avature_text(x).strip(" ,•|") for x in re.split(r"<br\s*/?>|</span>|•|\|", sub.group(1))]
            keep = [x for x in pieces if x and not _AVATURE_NOISE_RE.search(x)
                    and not _AVATURE_DATE_RE.search(x) and not _AVATURE_JOB_TYPE_RE.match(x)]
            location = ", ".join(dict.fromkeys(keep))
    return location[:300], posted


async def extract_avature(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    search_url = _avature_search_url(slug)
    if not search_url:
        return 400, []
    host = urlparse(search_url).hostname or ""
    company_name = host.split(".")[0].replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []
    seen: set = set()
    first_status = 0
    offset = 0
    deadline = time.monotonic() + _PAGED_BOARD_BUDGET
    for page in range(_AVATURE_MAX_PAGES):
        if page and time.monotonic() > deadline:
            break
        url = search_url if offset == 0 else f"{search_url}?jobOffset={offset}"
        st, body = await http.get_text(url, max_retries=1)
        if page == 0:
            first_status = st
        if st != 200 or not body:
            break
        links = list(_AVATURE_DETAIL_RE.finditer(body))
        page_ids: List[str] = []
        for i, m in enumerate(links):
            jid = m.group(2)
            if jid in seen or jid in page_ids:
                continue
            title = _avature_text(m.group(3))
            if not title or title.lower() in ("apply", "apply now", "read more", "view job", "more"):
                continue
            nxt = next((l.start() for l in links[i + 1:] if l.group(2) != jid), len(body))
            location, posted_raw = _avature_card_fields(body[m.end():nxt])
            if re.search(r"\btest job\b|\bats[_ ]test\b|do not apply", title, re.I):
                continue
            page_ids.append(jid)
            extracted.append({
                "job_id": f"avature_{host}_{jid}",
                "platform": "avature",
                "company_name": company_name,
                "company_slug": host,
                "title": title,
                "location": location,
                "is_us": 1 if _is_us_job(location, extra_text=title) else 0,
                "apply_url": html.unescape(m.group(1)),
                "department": "",
                "office": "",
                "employment_type": "",
                "posted_at": parse_to_iso(posted_raw) if posted_raw else "",
                "updated_at": "",
                "raw_timestamp": posted_raw,
                "content": "",
                "extracted_at": now_iso,
            })
        page_all = {m.group(2) for m in links}
        if not page_all or page_all <= seen:
            break
        seen.update(page_all)
        offset += len(page_all)
    if not extracted:
        return first_status, []
    return 200, extracted


_FOUNTAIN_BASE_URL = "https://web.fountain.com"
_FOUNTAIN_PER_PAGE = 100
_FOUNTAIN_MAX_PAGES = 20
_FOUNTAIN_SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
_FOUNTAIN_COUNTRY_RE = re.compile(r"^[A-Za-z]{2}$")


def _fountain_board_parts(slug_or_url: str) -> Tuple[str, str, str]:
    """Return (account, brand, country) for a Fountain board slug or URL.

    Boards now live at web.fountain.com/c/{account}[/{brand}[/{country}]]. The old
    apply.fountain.com/{account} host no longer resolves, so its slug maps to the
    same account on the new host.
    """
    raw = (slug_or_url or "").strip()
    if raw.startswith(("http://", "https://")):
        parts = [p for p in urlparse(raw).path.split("/") if p]
        if parts and parts[0] == "c":
            parts = parts[1:]
    else:
        parts = [p for p in raw.strip("/").split("/") if p]
    account = parts[0] if parts else ""
    brand = parts[1] if len(parts) > 1 else ""
    country = parts[2] if len(parts) > 2 else ""
    if not _FOUNTAIN_SLUG_RE.match(account):
        return "", "", ""
    if brand and not _FOUNTAIN_SLUG_RE.match(brand):
        brand = ""
    country = country.upper() if _FOUNTAIN_COUNTRY_RE.match(country) else ""
    return account, brand, country


async def extract_fountain(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    account, brand, country = _fountain_board_parts(slug)
    if not account:
        return 400, []
    board_path = f"/c/{quote(account, safe='')}"
    if brand:
        board_path += f"/{quote(brand, safe='')}"
        if country:
            board_path += f"/{country}"
    # Job pages need a brand and country; single-brand accounts use the account slug.
    page_prefix = f"{_FOUNTAIN_BASE_URL}/c/{quote(account, safe='')}/{quote(brand or account, safe='')}/{country or 'US'}"
    company_name = (brand or account).replace("-", " ").replace("_", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []
    seen: set = set()
    first_status = 0
    deadline = time.monotonic() + _PAGED_BOARD_BUDGET
    for page in range(1, _FOUNTAIN_MAX_PAGES + 1):
        if page > 1 and time.monotonic() > deadline:
            break
        api = f"{_FOUNTAIN_BASE_URL}{board_path}.json?per_page={_FOUNTAIN_PER_PAGE}&page={page}"
        st, data = await http.get_json(api, headers={"Accept": "application/json"})
        if page == 1:
            first_status = st
        if st != 200 or not isinstance(data, dict):
            break
        openings = data.get("openings")
        if not isinstance(openings, list) or not openings:
            break
        for o in openings:
            if not isinstance(o, dict):
                continue
            oid = str(o.get("id") or "").strip()
            to_param = str(o.get("to_param") or "").strip()
            title = re.sub(r"\s+", " ", str(o.get("title") or "")).strip()
            if not oid or not to_param or not title or oid in seen:
                continue
            seen.add(oid)
            address = str(o.get("location_address") or "").strip()
            loc_name = str(o.get("location_name") or "").strip()
            loc = address or loc_name
            state = str(o.get("location_state_code") or "").strip()
            job_type = str(o.get("job_type") or "").strip()
            extracted.append({
                "job_id": f"fountain_{account}_{oid}",
                "platform": "fountain",
                "company_name": company_name,
                "company_slug": account,
                "title": title,
                "location": loc,
                "is_us": 1 if _is_us_job(loc, extra_text=f"{loc_name} {state}", country_code=country) else 0,
                "apply_url": f"{page_prefix}/{quote(to_param, safe='')}",
                "department": "",
                "office": loc_name if address else "",
                "employment_type": {"permanent": "Full-time", "temporary": "Temporary"}.get(job_type.lower(), job_type),
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            })
        pagination = data.get("pagination") if isinstance(data.get("pagination"), dict) else {}
        if not pagination.get("next_page"):
            break
    if not extracted:
        return first_status, []
    return 200, extracted


_ICIMS_PASSWORD_FIELD = 'name="loginToAccessPortalPassword"'
_ICIMS_MAX_PAGES = 40
_ICIMS_JOB_CARD_RE = re.compile(
    r'<li[^>]+class="[^"]*iCIMS_JobCardItem[^"]*"[^>]*>(?P<body>.*?)</li>',
    re.DOTALL | re.IGNORECASE,
)
_ICIMS_JOB_ANCHOR_RE = re.compile(
    r'<a[^>]+href="(?P<href>https?://[^"]*?/jobs/(?P<id>\d+)/[^"]*?/job[^"]*)"[^>]*'
    r'class="[^"]*iCIMS_Anchor[^"]*"[^>]*>(?P<inner>.*?)</a>',
    re.DOTALL | re.IGNORECASE,
)
_ICIMS_TITLE_RE = re.compile(r'<h3[^>]*>(?P<title>.*?)</h3>', re.DOTALL | re.IGNORECASE)
_ICIMS_LOCATION_RE = re.compile(
    r'<span[^>]+class="[^"]*sr-only[^"]*field-label[^"]*"[^>]*>\s*Job Locations\s*</span>'
    r'\s*<span[^>]*>\s*(?P<loc>[^<]*?)\s*</span>',
    re.DOTALL | re.IGNORECASE,
)
_ICIMS_DATE_TITLE_RE = re.compile(
    r'<span[^>]+title="(?P<date>\d{1,2}/\d{1,2}/\d{4}\s+\d{1,2}:\d{2}\s*(?:AM|PM)?)"',
    re.IGNORECASE,
)
_ICIMS_HEADER_TAG_RE = re.compile(
    r'<dt[^>]*>(?P<label_html>.*?)</dt>\s*<dd[^>]*>\s*<span[^>]*>(?P<value>.*?)</span>',
    re.DOTALL | re.IGNORECASE,
)
_ICIMS_DESC_RE = re.compile(
    r'<div[^>]+class="[^"]*col-xs-12[^"]*description[^"]*"[^>]*>(?P<desc>.*?)</div>',
    re.DOTALL | re.IGNORECASE,
)
_ICIMS_DASH_LOC_RE = re.compile(
    r'^(?P<country>[A-Z]{2,3})-(?P<state>[A-Z0-9 ]{1,40})(?:-(?P<city>[^-].*))?$'
)


def _icims_strip(text: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", text or ""))).strip()


def _icims_normalize_loc(raw: str) -> str:
    m = _ICIMS_DASH_LOC_RE.match(raw)
    if not m:
        return raw
    parts = [m.group("city"), m.group("state"), m.group("country")]
    return ", ".join(p.strip() for p in parts if p and p.strip())


def _icims_extract_card_loc(card_body: str) -> str:
    m = _ICIMS_LOCATION_RE.search(card_body)
    if m:
        raw = _icims_strip(m.group("loc"))
        if raw:
            return _icims_normalize_loc(raw)
    parts: Dict[str, str] = {}
    for tag in _ICIMS_HEADER_TAG_RE.finditer(card_body):
        label = _icims_strip(tag.group("label_html")).lower()
        value = _icims_strip(tag.group("value"))
        if not value:
            continue
        if "city" in label:
            parts["city"] = value
        elif "state" in label or "province" in label:
            parts["state"] = value
        elif "country" in label:
            parts["country"] = value
    if parts:
        return ", ".join(p for p in (parts.get("city"), parts.get("state"), parts.get("country")) if p)
    return ""


def _icims_extract_header_val(card_body: str, label_match: str) -> str:
    needle = label_match.lower()
    for tag in _ICIMS_HEADER_TAG_RE.finditer(card_body):
        if _icims_strip(tag.group("label_html")).lower() == needle:
            val = _icims_strip(tag.group("value"))
            if val:
                return val
    return ""


def _icims_extract_posted_at(card_body: str) -> Tuple[str, str]:
    m = _ICIMS_DATE_TITLE_RE.search(card_body)
    if not m:
        return "", ""
    raw = m.group("date").strip()
    for fmt in ("%m/%d/%Y %I:%M %p", "%m/%d/%Y %H:%M"):
        try:
            dt = datetime.strptime(raw, fmt).replace(tzinfo=timezone.utc)
            return dt.isoformat(), raw
        except ValueError:
            continue
    return "", raw


def _icims_host_label(base_url: str) -> str:
    host = (urlparse(base_url).hostname or "").lower()
    if host.startswith("careers-"):
        return host[len("careers-"):].split(".", 1)[0]
    if host.startswith("uscareers-"):
        return host[len("uscareers-"):].split(".", 1)[0]
    return host.split(".", 1)[0]


def _icims_strip_iframe(url: str) -> str:
    cleaned = re.sub(r"([?&])in_iframe=1&?", r"\1", url)
    return cleaned.rstrip("?&")


async def extract_icims(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw_slug = (slug or "").strip().rstrip("/")
    if not raw_slug:
        return 400, []
    candidates: List[str] = []
    if raw_slug.startswith(("http://", "https://")):
        parsed = urlparse(raw_slug)
        candidates.append(f"{parsed.scheme}://{parsed.netloc}")
    elif "." in raw_slug:
        candidates.append(f"https://{raw_slug}")
    else:
        candidates.append(f"https://careers-{raw_slug}.icims.com")
        if not raw_slug.startswith(("careers-", "uscareers-")):
            candidates.append(f"https://{raw_slug}.icims.com")

    base_url = ""
    first_html = ""
    status = 0
    for cand in candidates:
        search_url = f"{cand}/jobs/search?ss=1&pr=0&in_iframe=1"
        st, body = await http.get_text(search_url, max_retries=1)
        status = st or status
        if st in (403, 503) and body and _ICIMS_PASSWORD_FIELD in body:
            return st, []
        if st == 200 and body:
            if _ICIMS_PASSWORD_FIELD in body:
                return 403, []
            base_url = cand
            first_html = body
            break
    if not base_url or not first_html:
        return status, []

    host_label = _icims_host_label(base_url) or raw_slug
    company_name = host_label.replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []
    seen_ids: set = set()

    def _absorb_cards(page_html: str) -> int:
        added = 0
        for card in _ICIMS_JOB_CARD_RE.finditer(page_html):
            body = card.group("body")
            anchor = _ICIMS_JOB_ANCHOR_RE.search(body)
            if anchor is None:
                continue
            jid = anchor.group("id")
            if jid in seen_ids:
                continue
            t_m = _ICIMS_TITLE_RE.search(anchor.group("inner"))
            title = _icims_strip(t_m.group("title")) if t_m else ""
            if not title:
                continue
            seen_ids.add(jid)
            added += 1
            loc_str = _icims_extract_card_loc(body)
            posted_iso, raw_ts = _icims_extract_posted_at(body)
            desc_m = _ICIMS_DESC_RE.search(body)
            snippet = _icims_strip(desc_m.group("desc")) if desc_m else ""
            # Leave content blank for short search-card snippets so _fill_jd fetches the full iframe JSON-LD description.
            content_val = snippet if (full_content and len(snippet) >= 250) else ""
            apply_u = _icims_strip_iframe(html.unescape(anchor.group("href")))
            extracted.append({
                "job_id": f"icims_{host_label}_{jid}",
                "platform": "icims",
                "company_name": company_name,
                "company_slug": host_label,
                "title": title,
                "location": loc_str,
                "is_us": 1 if is_us_location(loc_str, extra_text=title) else 0,
                "apply_url": apply_u,
                "department": _icims_extract_header_val(body, "Category"),
                "office": "",
                "employment_type": "",
                "posted_at": posted_iso,
                "updated_at": "",
                "raw_timestamp": raw_ts,
                "content": content_val,
                "extracted_at": now_iso,
            })
        return added

    added_p0 = _absorb_cards(first_html)
    if added_p0 > 0:
        for page_num in range(1, _ICIMS_MAX_PAGES):
            p_url = f"{base_url}/jobs/search?ss=1&pr={page_num}&in_iframe=1"
            p_st, p_html = await http.get_text(p_url, max_retries=1)
            if p_st != 200 or not p_html or _ICIMS_PASSWORD_FIELD in p_html:
                break
            if _absorb_cards(p_html) == 0:
                break
        return 200, extracted

    # Fallback: JSON-LD embedded on search page (some custom templates)
    ld_jobs = extract_jsonld_job_postings(first_html)
    if ld_jobs:
        for j in ld_jobs:
            title = (j.get("title") or "").strip()
            if not title:
                continue
            loc_obj = j.get("jobLocation", {}).get("address", {}) if isinstance(j.get("jobLocation"), dict) else {}
            loc = ", ".join(p for p in (loc_obj.get("addressLocality"), loc_obj.get("addressRegion"), loc_obj.get("addressCountry")) if p)
            u = _icims_strip_iframe(j.get("url") or "")
            jid = u.split("/jobs/")[1].split("/")[0] if "/jobs/" in u else str(hash(title))
            date_p = j.get("datePosted") or ""
            extracted.append({
                "job_id": f"icims_{host_label}_{jid}",
                "platform": "icims",
                "company_name": company_name,
                "company_slug": host_label,
                "title": title,
                "location": loc,
                "is_us": 1 if is_us_location(loc, extra_text=title) else 0,
                "apply_url": u,
                "department": j.get("occupationalCategory") or "",
                "office": "",
                "employment_type": j.get("employmentType") or "",
                "posted_at": parse_to_iso(date_p),
                "updated_at": "",
                "raw_timestamp": str(date_p),
                "content": clean_html(j.get("description", "")) if full_content else "",
                "extracted_at": now_iso,
            })
        if extracted:
            return 200, extracted
    return 200, []


# ---------------------------------------------------------------------------
# Taleo Enterprise + Taleo Business Edition (TBE)
# ---------------------------------------------------------------------------
_TBE_MAX_PAGES = 50
_TBE_ROW_PARAM_RE = re.compile(r"([?&])rowFrom=[^&#]*&?")
_TBE_NEXT_ROW_RE = re.compile(
    r'<a[^>]+href="[^"]*searchResults\?next\b[^"]*?\browFrom=(\d+)',
    re.IGNORECASE,
)
_TBE_JOB_LINK_RE = re.compile(
    r'<a[^>]+href="(?P<href>[^"]*viewRequisition[^"]*\brid=(?P<rid>\d+)[^"]*)"'
    r'[^>]*class="(?:[^"]*\s)?viewJobLink(?:\s[^"]*)?"[^>]*>'
    r'(?P<title>.*?)</a>',
    re.DOTALL | re.IGNORECASE,
)
_TE_MAX_PAGES = 50
_TE_LEGACY_MAX_PAGES = 10
_TE_LEGACY_PAGE_SIZE = 100
_TE_HOST_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.taleo\.net$")
_TE_SECTION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$")
_TE_SECTION_PATH_RE = re.compile(r"^/careersection/([^/]+)(?:/(?:[A-Za-z0-9_-]+\.[A-Za-z0-9]+)?)?$")
_TE_PORTAL_RE = re.compile(r"\bportal=(\d{3,})")
_TE_TITLE_RE = re.compile(r"<title>(.*?)</title>", re.IGNORECASE | re.DOTALL)
_TE_HISTORY_INPUT_RE = re.compile(r"<input\b[^>]*\binitialHistory\b[^>]*>", re.IGNORECASE)
_TE_VALUE_RE = re.compile(r'\bvalue="([^"]*)"', re.IGNORECASE)
_TE_BLOCK_END_RE = re.compile(r"</(?:p|div|li|ul|ol|h[1-6]|tr)>|<br\s*/?>", re.IGNORECASE)
_TE_ESCAPE_RE = re.compile(r"\\(.)")
_TE_PAGER_PLACE_RE = re.compile(r"[^-]+(?:-[^-]+){2,}")
_TE_LEGACY_FIELDS_RE = re.compile(r"\blistRequisition:\s*\{[^{}]*?\b_hlid:\s*\[([^\]]*)\]")
_TE_QUOTED_RE = re.compile(r"'([^'\\]*)'")
_TE_INPUT_RE = re.compile(r"<input\b[^>]*>", re.IGNORECASE)
_TE_NAME_RE = re.compile(r'\bname="([^"]*)"', re.IGNORECASE)
_TE_DATE_FORMATS = ("%b %d, %Y", "%B %d, %Y", "%d %b %Y", "%d %B %Y", "%Y-%m-%d")
_TE_BASIC_FILTERS = ("POSTING_DATE", "LOCATION", "JOB_FIELD")
_TE_ADVANCED_FILTERS = (
    "ORGANIZATION", "LOCATION", "JOB_FIELD", "JOB_NUMBER",
    "URGENT_JOB", "EMPLOYEE_STATUS", "STUDY_LEVEL", "WILL_TRAVEL", "JOB_SHIFT",
)


def _te_collapse(value: str) -> str:
    return re.sub(r"\s+", " ", value).strip()


def _te_text(value: Any) -> str:
    if isinstance(value, bool) or value is None:
        return ""
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return _te_collapse(html.unescape(value))
    return ""


def _te_places(value: Any) -> List[str]:
    if not isinstance(value, str):
        return []
    try:
        decoded = json.loads(value)
    except ValueError:
        decoded = value
    items = decoded if isinstance(decoded, list) else [decoded]
    return [t for item in items if (t := _te_text(item))]


def _te_parse_date(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    cleaned = _te_collapse(value)
    if not cleaned or len(cleaned) > 30:
        return ""
    for fmt in _TE_DATE_FORMATS:
        try:
            return datetime.strptime(cleaned, fmt).replace(tzinfo=timezone.utc).isoformat()
        except ValueError:
            continue
    return ""


def _te_search_payload(page: int) -> Dict[str, Any]:
    def _empty(names: Tuple[str, ...]) -> Dict[str, Any]:
        return {"searchFilterSelections": [{"id": n, "selectedValues": []} for n in names]}
    return {
        "multilineEnabled": False,
        "sortingSelection": {"sortBySelectionParam": "3", "ascendingSortingOrder": "false"},
        "fieldData": {"fields": {"KEYWORD": "", "LOCATION": ""}, "valid": True},
        "filterSelectionParam": _empty(_TE_BASIC_FILTERS),
        "advancedSearchFiltersSelectionParam": _empty(_TE_ADVANCED_FILTERS),
        "pageNo": page,
    }


def _te_row_identity(row: Dict[str, Any]) -> str:
    key = _te_text(row.get("contestNo")) or _te_text(row.get("jobId"))
    return key or json.dumps(row, sort_keys=True, default=str)


def _te_extract_description(page_html: str) -> str:
    tag = _TE_HISTORY_INPUT_RE.search(page_html)
    if not tag:
        return ""
    val_m = _TE_VALUE_RE.search(tag.group(0))
    if not val_m:
        return ""
    blocks: List[str] = []
    for field in html.unescape(val_m.group(1)).split("!|!"):
        decoded = unquote(field)
        if not decoded.startswith("!*!"):
            continue
        frag = _TE_ESCAPE_RE.sub(r"\1", decoded[3:])
        with_breaks = _TE_BLOCK_END_RE.sub("\n", frag)
        plain = html.unescape(re.sub(r"<[^>]+>", " ", with_breaks))
        lines = [_te_collapse(ln) for ln in plain.splitlines()]
        text = "\n".join(ln for ln in lines if ln)
        if text and text not in blocks:
            blocks.append(text)
    return "\n\n".join(blocks)[:25_000].strip()


def _te_parse_slug(raw_slug: str) -> Optional[Tuple[str, str]]:
    raw = (raw_slug or "").strip()
    if not raw:
        return None
    if "://" in raw:
        parsed = urlparse(raw)
        if parsed.scheme not in ("http", "https") or parsed.username or parsed.password:
            return None
        host = (parsed.hostname or "").lower().rstrip(".")
        m = _TE_SECTION_PATH_RE.match(parsed.path)
        section = m.group(1) if m else "ex"
    elif "/" in raw:
        host, _, section = raw.partition("/")
        host = host.lower().rstrip(".")
        section = section.strip("/") or "ex"
    elif "." in raw:
        host = raw.lower().rstrip(".")
        section = "ex"
    else:
        host = f"{raw.lower()}.taleo.net"
        section = "ex"
    if not _TE_HOST_RE.match(host) or not _TE_SECTION_RE.match(section) or section == "rest":
        return None
    return host, section


async def _extract_taleo_tbe(http: AsyncHTTPClient, url_raw: str) -> Tuple[int, List[Dict[str, Any]]]:
    base = url_raw.partition("#")[0]
    base = _TBE_ROW_PARAM_RE.sub(lambda m: m.group(1), base).rstrip("?&")
    org_m = re.search(r"[?&]org=([^&#]+)", base)
    org_slug = org_m.group(1) if org_m else (urlparse(base).hostname or "tbe").split(".", 1)[0]
    company_name = org_slug.replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []
    seen: set = set()
    row = 0
    first_status = 0

    for page_i in range(_TBE_MAX_PAGES):
        page_url = base if row == 0 else f"{base}{'&' if '?' in base else '?'}rowFrom={row}"
        st, page_html = await http.get_text(page_url, max_retries=1)
        if page_i == 0:
            first_status = st
        if st != 200 or not page_html:
            break
        added = 0
        for m in _TBE_JOB_LINK_RE.finditer(page_html):
            rid = m.group("rid")
            if rid in seen:
                continue
            title = _te_collapse(html.unescape(re.sub(r"<[^>]+>", " ", m.group("title"))))
            if not title:
                continue
            seen.add(rid)
            added += 1
            href = urljoin(base, html.unescape(m.group("href")))
            extracted.append({
                "job_id": f"taleo_{org_slug}_{rid}",
                "platform": "taleo",
                "company_name": company_name,
                "company_slug": org_slug,
                "title": title,
                "location": "",
                "is_us": 1,  # Refined once detail page location is fetched via _fill_jd
                "apply_url": href,
                "department": "",
                "office": "",
                "employment_type": "",
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            })
        next_m = _TBE_NEXT_ROW_RE.search(page_html)
        if not next_m:
            break
        next_row = int(next_m.group(1))
        if added == 0 or next_row <= row:
            break
        row = next_row

    return (200 if extracted or first_status == 200 else first_status), extracted


async def extract_taleo(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw_slug = (slug or "").strip()
    if "tbe.taleo.net" in raw_slug.lower():
        tbe_url = raw_slug if raw_slug.startswith(("http://", "https://")) else f"https://{raw_slug}"
        return await _extract_taleo_tbe(http, tbe_url)

    parsed_te = _te_parse_slug(raw_slug)
    if not parsed_te:
        return 400, []
    host, section = parsed_te
    zone = host.split(".", 1)[0]
    company_name = zone.replace("-", " ").title()
    section_url = f"https://{host}/careersection/{section}"
    search_url = f"{section_url}/jobsearch.ftl?lang=en"
    page_headers = {"Accept-Encoding": "identity"}
    status, page_html = await http.get_text(search_url, headers=page_headers, max_retries=1)
    if status != 200 or not page_html:
        return status, []

    title_m = _TE_TITLE_RE.search(page_html)
    page_title = _te_collapse(html.unescape(title_m.group(1))).casefold() if title_m else ""
    if any(tok in page_title for tok in ("unavailable", "not found", "zone maintenance")):
        return 404, []

    now_iso = datetime.now(timezone.utc).isoformat()
    portal_m = _TE_PORTAL_RE.search(page_html)
    if portal_m:
        portal = portal_m.group(1)
        api_url = f"https://{host}/careersection/rest/jobboard/searchjobs?lang=en&portal={portal}"
        api_headers = {
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "X-Requested-With": "XMLHttpRequest",
            "Origin": f"https://{host}",
            "Referer": search_url,
            "tz": "GMT+00:00",
            "tzname": "UTC",
            "Accept-Encoding": "identity",
        }
        jobs_map: Dict[str, Dict[str, Any]] = {}
        listed: set = set()
        page_count = 1
        page = 1
        while page <= _TE_MAX_PAGES:
            p_st, payload = await http.post_json(api_url, _te_search_payload(page), headers=api_headers, max_retries=1)
            if p_st != 200 or not isinstance(payload, dict):
                break
            if payload.get("careerSectionUnAvailable") is True:
                return 404, []
            rows = payload.get("requisitionList")
            paging = payload.get("pagingData") if isinstance(payload.get("pagingData"), dict) else {}
            total = paging.get("totalCount")
            if not isinstance(rows, list) or isinstance(total, bool) or not isinstance(total, int) or total < 0:
                break
            size = paging.get("pageSize")
            page_size = size if (isinstance(size, int) and not isinstance(size, bool) and size > 0) else 25
            page_count = max(page_count, -(-total // page_size))
            identities = [_te_row_identity(r) for r in rows if isinstance(r, dict)]
            # Do not exit early on short/empty page within page_count (totalCount can be inflated);
            # past page_count stop once a page yields no unseen row identities.
            if page > page_count and listed.issuperset(identities):
                break
            listed.update(identities)
            for row_obj in rows:
                if not isinstance(row_obj, dict):
                    continue
                contest = _te_text(row_obj.get("contestNo"))
                key = contest or _te_text(row_obj.get("jobId"))
                columns = row_obj.get("column")
                title_idx = row_obj.get("linkedColumn")
                if not key or not isinstance(columns, list) or not columns:
                    continue
                if not isinstance(title_idx, int) or isinstance(title_idx, bool) or not 0 <= title_idx < len(columns):
                    continue
                title = _te_text(columns[title_idx])
                if not title:
                    continue
                named_locs = row_obj.get("locationsColumns")
                loc_idxs = [
                    i for i in (named_locs if isinstance(named_locs, list) else [])
                    if isinstance(i, int) and not isinstance(i, bool) and 0 <= i < len(columns)
                ]
                places: List[str] = []
                for idx in loc_idxs:
                    for place in _te_places(columns[idx]):
                        if place not in places:
                            places.append(place)
                loc_str = "; ".join(places)
                posted_iso = ""
                raw_ts = ""
                for idx, val in enumerate(columns):
                    if idx == title_idx or idx in loc_idxs:
                        continue
                    iso = _te_parse_date(val)
                    if iso:
                        posted_iso = iso
                        raw_ts = str(val).strip()
                        break
                jobs_map.setdefault(key, {
                    "job_id": f"taleo_{zone}_{key}",
                    "platform": "taleo",
                    "company_name": company_name,
                    "company_slug": zone,
                    "title": title,
                    "location": loc_str,
                    "is_us": 1 if is_us_location(loc_str, extra_text=title) else 0,
                    "apply_url": f"{section_url}/jobdetail.ftl?job={quote(key, safe='')}&lang=en",
                    "department": "",
                    "office": "",
                    "employment_type": "",
                    "posted_at": posted_iso,
                    "updated_at": "",
                    "raw_timestamp": raw_ts,
                    "content": "",
                    "extracted_at": now_iso,
                })
            page += 1
        return 200, list(jobs_map.values())

    # Legacy Taleo Enterprise pager (sections without portal number)
    fields_m = _TE_LEGACY_FIELDS_RE.search(page_html)
    inputs: Dict[str, str] = {}
    for tag in _TE_INPUT_RE.findall(page_html):
        nm = _TE_NAME_RE.search(tag)
        vl = _TE_VALUE_RE.search(tag)
        if nm and nm.group(1) not in inputs:
            inputs[nm.group(1)] = html.unescape(vl.group(1)) if vl else ""
    page_id = inputs.get("ftlpageid")
    if fields_m and page_id:
        field_names = tuple(_TE_QUOTED_RE.findall(fields_m.group(1)))
        if field_names:
            ajax_url = f"{section_url}/jobsearch.ajax"
            ajax_headers = {"Origin": f"https://{host}", "Referer": search_url, "Accept-Encoding": "identity"}
            jobs_map = {}
            l_page = 1
            l_page_count = 1
            while l_page <= min(l_page_count, _TE_LEGACY_MAX_PAGES):
                params = {
                    "ftlpageid": page_id,
                    "ftlinterfaceid": "requisitionListInterface",
                    "ftlcompid": "rlPager",
                    "jsfCmdId": "rlPager",
                    "ftlcompclass": "PagerComponent",
                    "ftlcallback": "ftlPager_processResponse",
                    "ftlajaxid": f"ftlx{l_page}",
                    "rlPager.currentPage": str(l_page),
                    "dropListSize": str(_TE_LEGACY_PAGE_SIZE),
                    "dropSortBy": "10",
                    "lang": "en",
                }
                if inputs.get("csrftoken"):
                    params["csrftoken"] = inputs["csrftoken"]
                a_st, answer = await http.post_text(ajax_url, params=params, headers=ajax_headers, max_retries=1)
                if a_st != 200 or not answer:
                    break
                parts = answer.split("!$!")
                header = parts[1].split("!|!") if len(parts) == 4 else []
                if header[:3] != ["requisitionListInterface", "rlPager", "listRequisition"]:
                    break
                pairs = parts[3].split("!|!")
                state = dict(zip(pairs[::2], pairs[1::2]))
                if state.get("ftlerrors") or state.get("rlPager.currentPage") != str(l_page):
                    break
                tot_s = state.get("listRequisition.nbElements") or ""
                sz_s = state.get("listRequisition.size") or ""
                if not tot_s.isdigit() or not sz_s.isdigit() or int(sz_s) <= 0:
                    break
                l_page_count = -(-int(tot_s) // int(sz_s))
                vals = parts[2].split("!|!") if parts[2] else []
                width = len(field_names)
                if width == 0 or len(vals) % width:
                    break
                for i in range(0, len(vals), width):
                    row_d: Dict[str, str] = {}
                    for nm, vl in zip(field_names, vals[i:i + width]):
                        row_d.setdefault(nm, vl)
                    dec = lambda v: _te_text(_TE_ESCAPE_RE.sub(r"\1", unquote(v))) if v is not None else ""
                    contest = dec(row_d.get("reqlistitem.contestnumber"))
                    number = dec(row_d.get("reqlistitem.no"))
                    key = contest or number
                    title = dec(row_d.get("reqlistitem.title"))
                    if not key or not title:
                        continue
                    loc_raw = dec(row_d.get("reqlistitem.basiclocations"))
                    places = [p.strip() for p in loc_raw.split(",")]
                    loc_str = ", ".join(dict.fromkeys(places)) if (loc_raw and all(_TE_PAGER_PLACE_RE.fullmatch(p) for p in places)) else loc_raw
                    posted_raw = dec(row_d.get("reqlistitem.postingdate"))
                    jobs_map.setdefault(key, {
                        "job_id": f"taleo_{zone}_{key}",
                        "platform": "taleo",
                        "company_name": company_name,
                        "company_slug": zone,
                        "title": title,
                        "location": loc_str,
                        "is_us": 1 if is_us_location(loc_str, extra_text=title) else 0,
                        "apply_url": f"{section_url}/jobdetail.ftl?job={quote(key, safe='')}&lang=en",
                        "department": "",
                        "office": "",
                        "employment_type": "",
                        "posted_at": _te_parse_date(posted_raw) if posted_raw else "",
                        "updated_at": "",
                        "raw_timestamp": posted_raw,
                        "content": "",
                        "extracted_at": now_iso,
                    })
                l_page += 1
            if jobs_map:
                return 200, list(jobs_map.values())

    # Final SSR fallback (JSON-LD or titlelink anchors)
    extracted = []
    ld_jobs = extract_jsonld_job_postings(page_html)
    if ld_jobs:
        for j in ld_jobs:
            title = (j.get("title") or "").strip()
            loc_obj = j.get("jobLocation", {}).get("address", {}) if isinstance(j.get("jobLocation"), dict) else {}
            loc = f"{loc_obj.get('addressLocality', '')}, {loc_obj.get('addressRegion', '')}".strip(", ")
            u = j.get("url") or ""
            jid = u.split("job=")[1].split("&")[0] if "job=" in u else str(hash(title))
            date_p = j.get("datePosted") or ""
            extracted.append({
                "job_id": f"taleo_{zone}_{jid}",
                "platform": "taleo",
                "company_name": company_name,
                "company_slug": zone,
                "title": title,
                "location": loc,
                "is_us": 1 if is_us_location(loc, extra_text=title) else 0,
                "apply_url": u,
                "department": "",
                "office": "",
                "employment_type": j.get("employmentType") or "",
                "posted_at": parse_to_iso(date_p),
                "updated_at": "",
                "raw_timestamp": str(date_p),
                "content": clean_html(j.get("description", "")) if full_content else "",
                "extracted_at": now_iso,
            })
        if extracted:
            return 200, extracted
    matches = re.findall(
        r'<span class=[\"\']titlelink[\"\']>\s*<a[^>]*href=[\"\']([^\"\']*jobdetail\.ftl\?job=([^&\"\']+)[^\"\']*)[\"\']>([^<]+)</a>(?:.*?<span class=[\"\']location[\"\']>([^<]+))?',
        page_html, re.DOTALL | re.I,
    )
    seen = set()
    for href, jid, title, loc in matches:
        if jid in seen:
            continue
        seen.add(jid)
        loc_str = (loc or "").strip()
        t_clean = title.strip()
        apply_u = href if href.startswith("http") else f"{section_url}/{href}"
        extracted.append({
            "job_id": f"taleo_{zone}_{jid}",
            "platform": "taleo",
            "company_name": company_name,
            "company_slug": zone,
            "title": t_clean,
            "location": loc_str,
            "is_us": 1 if is_us_location(loc_str, extra_text=t_clean) else 0,
            "apply_url": apply_u,
            "department": "",
            "office": "",
            "employment_type": "",
            "posted_at": "",
            "updated_at": "",
            "raw_timestamp": "",
            "content": "",
            "extracted_at": now_iso,
        })
    return 200, extracted


_PAYCOM_CONFIG_RE = re.compile(r"var\s+configsFromHost\s*=\s*(\{.*?\});\s*var\s+Mountable", re.S)


def _paycom_decode_jwt(token: str) -> Dict[str, Any]:
    parts = token.split(".")
    if len(parts) != 3:
        return {}
    try:
        import base64
        padded = parts[1] + "=" * (-len(parts[1]) % 4)
        obj = json.loads(base64.urlsafe_b64decode(padded))
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def _paycom_extract_session(portal_html: str, portal_url: str) -> Optional[Tuple[str, Dict[str, str], str]]:
    """Extracts (service_url, headers, client_code) from Paycom career-page HTML."""
    m = _PAYCOM_CONFIG_RE.search(portal_html or "")
    if m:
        try:
            cfg = json.loads(m.group(1))
            jwt = str(cfg.get("sessionJWT") or "")
            lib_raw = cfg.get("libConfig")
            lib_cfg = json.loads(lib_raw) if isinstance(lib_raw, str) else (lib_raw if isinstance(lib_raw, dict) else {})
            svc = str(lib_cfg.get("atsPortalMantleServiceUrl") or "").rstrip("/")
            if jwt and svc.startswith("https://") and "paycomonline.net" in (urlparse(svc).hostname or "").lower():
                claims = _paycom_decode_jwt(jwt)
                client_code = str(claims.get("clientcode") or "").strip()
                locale = str(lib_cfg.get("locale") or "en-US")
                highlights = str(bool(lib_cfg.get("translationHighlights"))).lower()
                hdrs = {
                    "Authorization": jwt,
                    "Locale": locale,
                    "Translation-Highlights": highlights,
                    "Portal-Host-Referrer": portal_url,
                    "Content-Type": "application/json",
                }
                return svc, hdrs, client_code
        except Exception:
            pass
    # Fallback regex when configsFromHost wrapper varies
    jwt_m = re.search(r'"sessionJWT"\s*:\s*"([^"]+)"', portal_html or "")
    host_m = re.search(r'portal-applicant-tracking\.[a-z0-9-]+\.paycomonline\.net', portal_html or "")
    if jwt_m and host_m:
        jwt = jwt_m.group(1)
        claims = _paycom_decode_jwt(jwt)
        hdrs = {"Authorization": jwt, "Locale": "en-US", "Portal-Host-Referrer": portal_url, "Content-Type": "application/json"}
        return "https://" + host_m.group(0), hdrs, str(claims.get("clientcode") or "")
    return None


def _paycom_apply_detail(rec: Dict[str, Any], payload: Any) -> None:
    if not isinstance(payload, dict) or not isinstance(payload.get("jobPosting"), dict):
        return
    d = payload["jobPosting"]
    parts = []
    for bk, tk in (("description", "descriptionTitle"), ("qualifications", "qualificationsTitle")):
        b = str(d.get(bk) or "").strip()
        if b:
            t = str(d.get(tk) or "").strip()
            parts.append(f"<h2>{html.escape(t)}</h2>{b}" if t else b)
    if parts:
        rec["content"] = clean_html("\n".join(parts))[:25_000]
    locs: List[str] = []
    if d.get("location"):
        locs.append(str(d["location"]).strip())
    for sl in (d.get("secondaryLocations") or []):
        v = sl if isinstance(sl, str) else (sl.get("location") if isinstance(sl, dict) else "")
        if v and str(v).strip():
            locs.append(str(v).strip())
    if locs:
        rec["location"] = "; ".join(dict.fromkeys(locs))
    if d.get("salaryRange"):
        rec["salary"] = str(d["salaryRange"]).strip()
    if d.get("jobCategory"):
        rec["department"] = str(d["jobCategory"]).strip()
    if d.get("positionType"):
        rec["employment_type"] = str(d["positionType"]).strip()
    rt = str(d.get("remoteType") or "").strip()
    if rt:
        rec["work_mode"] = rt
        if "remote" in rt.lower():
            rec["office"] = "Remote"
    gj_raw = d.get("googleJobJson")
    if isinstance(gj_raw, str) and gj_raw.strip():
        try:
            gj = json.loads(gj_raw)
        except ValueError:
            gj = {}
        if isinstance(gj, dict):
            org = gj.get("hiringOrganization")
            if isinstance(org, dict) and org.get("name") and not _is_garbage_company_name(str(org["name"])):
                rec["company_name"] = str(org["name"]).strip()
            if gj.get("datePosted"):
                rec["posted_at"] = parse_to_iso(gj["datePosted"])
                rec["raw_timestamp"] = str(gj["datePosted"])
            if not rec.get("employment_type") and gj.get("employmentType"):
                ev = gj["employmentType"]
                rec["employment_type"] = str(ev[0] if isinstance(ev, list) and ev else ev)
            pay = _jsonld_base_salary(gj.get("baseSalary"))
            if pay:
                rec["salary_min"], rec["salary_max"] = pay["min"], pay["max"]
                if pay["currency"]:
                    rec["salary_currency"] = pay["currency"]
                if pay["period"]:
                    rec["salary_period"] = pay["period"]
            jloc = gj.get("jobLocation")
            cc = ""
            for jl in (jloc if isinstance(jloc, list) else [jloc]):
                addr = jl.get("address") if isinstance(jl, dict) and isinstance(jl.get("address"), dict) else {}
                raw_cc = str(addr.get("addressCountry") or "").strip().upper()
                if raw_cc:
                    cc = "US" if raw_cc in ("US", "USA", "UNITED STATES", "UNITED STATES OF AMERICA") else raw_cc
                    break
            if rec.get("location"):
                rec["is_us"] = 1 if _is_us_job(rec["location"], extra_text=rec.get("title", ""), country_code=cc) else 0


async def extract_paycom(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    token = (slug or "").strip().lower()
    if "portal/" in token:
        m_tk = re.search(r"/portal/([0-9a-f]{32})", token, re.I)
        if m_tk:
            token = m_tk.group(1).lower()
    company_name = token[:8].title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []

    # 1. Career-page shell embedding configsFromHost + sessionJWT & regional Mantle host
    portal_url = f"https://www.paycomonline.net/v4/ats/web.php/portal/{token}/career-page"
    st, html_p = await http.get_text(portal_url)
    if st != 200 or not html_p:
        portal_url = f"https://www.paycomonline.net/v4/ats/web.php/portal/{token}/jobs/1"
        st, html_p = await http.get_text(portal_url)
    if st == 200 and html_p and "Job board does not exist" in html_p:
        return 404, []
    if st == 200 and html_p:
        sess = _paycom_extract_session(html_p, portal_url)
        if sess:
            svc_url, auth_hdrs, client_code = sess
            if client_code and not _is_garbage_company_name(client_code):
                company_name = client_code
            search_url = f"{svc_url}/api/ats/job-posting-previews/search"
            page_size = 100
            unique_previews: Dict[str, Dict[str, Any]] = {}
            skip = 0
            expected_total: Optional[int] = None
            for _ in range(20):  # up to 2,000 postings
                search_body = {
                    "skip": skip,
                    "take": page_size,
                    "filtersForQuery": {
                        "distanceFrom": 0, "workEnvironments": [], "positionTypes": [],
                        "educationLevels": [], "categories": [], "travelTypes": [],
                        "shiftTypes": [], "otherFilters": [], "keywordSearchText": "",
                        "location": "", "sortOption": "",
                    },
                }
                p_st, p_data = await http.post_json(search_url, search_body, headers=auth_hdrs)
                if p_st != 200 or not isinstance(p_data, dict):
                    break
                previews = p_data.get("jobPostingPreviews") or []
                raw_total = p_data.get("jobPostingPreviewsCount")
                if expected_total is None and isinstance(raw_total, int) and raw_total >= 0:
                    expected_total = raw_total
                if not previews:
                    break
                known = len(unique_previews)
                for p in previews:
                    if not isinstance(p, dict):
                        continue
                    jid = str(p.get("jobId") or "")
                    if jid:
                        unique_previews.setdefault(jid, p)
                skip += len(previews)
                if expected_total is not None and skip >= expected_total and (len(previews) < page_size or len(unique_previews) == known):
                    break
                if expected_total is None and len(previews) < page_size:
                    break

            for jid, p in unique_previews.items():
                title = (p.get("jobTitle") or "").strip()
                # Paycom preview uses "locations" (plural) and "postedOn"
                loc = str(p.get("locations") or p.get("location") or "").strip()
                rem_type = str(p.get("remoteType") or "").strip()
                created = p.get("postedOn") or p.get("startDate") or ""
                extracted.append({
                    "job_id": f"paycom_{token}_{jid}",
                    "platform": "paycom",
                    "company_name": company_name,
                    "company_slug": token,
                    "title": title,
                    "location": loc,
                    "is_us": 1 if _is_us_job(loc, extra_text=title) else 0,
                    "apply_url": f"https://www.paycomonline.net/v4/ats/web.php/portal/{token}/jobs/{jid}",
                    "department": p.get("department") or p.get("jobCategory") or "",
                    "office": "Remote" if "remote" in rem_type.lower() else "",
                    "work_mode": rem_type,
                    "employment_type": p.get("positionType") or "",
                    "posted_at": parse_to_iso(created),
                    "updated_at": "",
                    "raw_timestamp": str(created),
                    "content": clean_html(p.get("description", "")) if full_content else "",
                    "extracted_at": now_iso,
                })
            if extracted:
                if full_content:
                    sem = asyncio.Semaphore(6)

                    async def _pc_detail(rec: Dict[str, Any]) -> None:
                        jid = rec["job_id"].rsplit("_", 1)[-1]
                        async with sem:
                            d_st, d_data = await http.get_json(f"{svc_url}/api/ats/job-postings/{jid}", headers=auth_hdrs, max_retries=1)
                        if d_st == 200 and isinstance(d_data, dict):
                            _paycom_apply_detail(rec, d_data)

                    await asyncio.gather(*(_pc_detail(r) for r in extracted[:50]), return_exceptions=True)
                if _is_garbage_company_name(extracted[0].get("company_name", "")):
                    resolved_name = await _resolve_paycom_company_name(http, extracted[0].get("apply_url", ""), "")
                    if resolved_name:
                        for rec in extracted:
                            rec["company_name"] = resolved_name
                return 200, extracted

    # 2. Legacy / fallback URL
    url_leg = f"https://www.paycomonline.net/v4/ats/web.php/jobs?clientkey={token}"
    status, html_leg = await http.get_text(url_leg)
    if status == 200 and html_leg:
        ld_jobs = extract_jsonld_job_postings(html_leg)
        if ld_jobs:
            for j in ld_jobs:
                title = (j.get("title") or "").strip()
                loc_obj = j.get("jobLocation", {}).get("address", {}) if isinstance(j.get("jobLocation"), dict) else {}
                loc = f"{loc_obj.get('addressLocality', '')}, {loc_obj.get('addressRegion', '')}".strip(", ")
                u = j.get("url") or ""
                jid = u.split("jobs/")[1].split("?")[0] if "jobs/" in u else str(hash(title))
                date_p = j.get("datePosted") or ""
                extracted.append({
                    "job_id": f"paycom_{token}_{jid}",
                    "platform": "paycom",
                    "company_name": company_name,
                    "company_slug": token,
                    "title": title,
                    "location": loc,
                    "is_us": 1 if _is_us_job(loc, extra_text=title) else 0,
                    "apply_url": u if u.startswith("http") else f"https://www.paycomonline.net{u}",
                    "department": "",
                    "office": "",
                    "employment_type": j.get("employmentType") or "",
                    "posted_at": parse_to_iso(date_p),
                    "updated_at": "",
                    "raw_timestamp": str(date_p),
                    "content": clean_html(j.get("description", "")) if full_content else "",
                    "extracted_at": now_iso,
                })
            if extracted:
                return 200, extracted
        matches = re.findall(
            r'<a[^>]*href=[\"\']([^\"\']*jobs/(\d+)[^\"\']*)[\"\'][^>]*>.*?<span[^>]*class=[\"\'][^\"\']*title[^\"]*[\"\']>([^<]+)</span>(?:.*?<span[^>]*class=[\"\'][^\"\']*location[^\"]*[\"\']>([^<]+))?',
            html_leg, re.DOTALL | re.I,
        )
        seen = set()
        for path, jid, title, loc in matches:
            if jid in seen:
                continue
            seen.add(jid)
            loc_str = (loc or "").strip()
            t_clean = title.strip()
            apply_u = path if path.startswith("http") else f"https://www.paycomonline.net{path}"
            extracted.append({
                "job_id": f"paycom_{token}_{jid}",
                "platform": "paycom",
                "company_name": company_name,
                "company_slug": token,
                "title": t_clean,
                "location": loc_str,
                "is_us": 1 if _is_us_job(loc_str, extra_text=t_clean) else 0,
                "apply_url": apply_u,
                "department": "",
                "office": "",
                "employment_type": "",
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            })
        if extracted:
            return 200, extracted
    return 200 if extracted else (st or status), extracted


_PAYLOCITY_PAGE_DATA_RE = re.compile(r"\bwindow\.pageData\s*=\s*")


async def extract_paylocity(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    company_name = slug[:8].title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted = []

    # 1. Native All page embedding window.pageData (detect retired /jobnotfound redirect).
    url_html = f"https://recruiting.paylocity.com/recruiting/jobs/All/{slug}"
    st, html_p, rh = await http.request_raw("GET", url_html, follow_redirects=False)
    if st in (301, 302, 303, 307, 308):
        loc_r = rh.get("location", "")
        if "jobnotfound" in loc_r.lower():
            return 404, []
        st, html_p, _ = await http.request_raw("GET", urljoin(url_html, loc_r), follow_redirects=True)
    if st == 200 and html_p:
        company_name = _paylocity_company_name(html_p, company_name)
        blob = None
        m_pd = _PAYLOCITY_PAGE_DATA_RE.search(html_p)
        if m_pd:
            try:
                blob, _ = json.JSONDecoder().raw_decode(html_p[m_pd.end():])
            except ValueError:
                blob = None
        if not isinstance(blob, dict):
            m_j = re.search(r'"Jobs":\s*(\[.*?\])\s*,\s*"', html_p, re.DOTALL)
            if m_j:
                try:
                    blob = {"Jobs": json.loads(m_j.group(1))}
                except ValueError:
                    blob = None
        if isinstance(blob, dict):
            raw_jobs = blob.get("Jobs") or []
            seen_ids: set = set()
            for j in raw_jobs:
                if not isinstance(j, dict):
                    continue
                # Skip internal-only postings
                if j.get("IsInternal") is True:
                    continue
                jid = str(j.get("JobId") or j.get("id") or "")
                if not jid or jid in seen_ids:
                    continue
                seen_ids.add(jid)
                title = (j.get("JobTitle") or j.get("title") or "").strip()
                loc_obj = j.get("JobLocation") if isinstance(j.get("JobLocation"), dict) else {}
                city = str(loc_obj.get("City") or loc_obj.get("Metro") or "").strip()
                state = str(loc_obj.get("State") or "").strip()
                country = str(loc_obj.get("Country") or "").strip()
                loc_name = str(j.get("LocationName") or "").strip()
                loc = ", ".join(dict.fromkeys(p for p in (city, state, country) if p)) or loc_name
                is_rem = bool(j.get("IsRemote")) or (j.get("IndeedRemoteType") in (1, 2)) or "remote" in loc_name.lower() or "remote" in title.lower()
                pub_d = j.get("PublishedDate") or j.get("postedDate") or ""
                dept = str(j.get("HiringDepartment") or j.get("Department") or j.get("department") or "").strip()
                extracted.append({
                    "job_id": f"paylocity_{slug}_{jid}",
                    "platform": "paylocity",
                    "company_name": company_name,
                    "company_slug": slug,
                    "title": title,
                    "location": loc,
                    "is_us": 1 if _is_us_job(loc, extra_text=title, country_code=country) else 0,
                    "apply_url": f"https://recruiting.paylocity.com/recruiting/jobs/Details/{jid}/{slug}",
                    "department": dept,
                    "office": "Remote" if is_rem else "",
                    "work_mode": "Remote" if j.get("IsRemote") is True else "",
                    "employment_type": j.get("EmploymentType") or j.get("employmentType") or "",
                    "posted_at": parse_to_iso(pub_d),
                    "updated_at": "",
                    "raw_timestamp": str(pub_d),
                    "content": clean_html(j.get("Description", "")) if full_content else "",
                    "extracted_at": now_iso,
                })
            if extracted or isinstance(blob.get("Jobs"), list):
                return 200, extracted

        # Fallback to jsonld if present
        ld_jobs = extract_jsonld_job_postings(html_p)
        for j in ld_jobs:
            title = (j.get("title") or "").strip()
            loc_obj = j.get("jobLocation", {}).get("address", {}) if isinstance(j.get("jobLocation"), dict) else {}
            loc = f"{loc_obj.get('addressLocality', '')}, {loc_obj.get('addressRegion', '')}".strip(", ")
            u = j.get("url") or url_html
            date_p = j.get("datePosted") or ""
            extracted.append({
                "job_id": f"paylocity_{slug}_{hash(title + u)}",
                "platform": "paylocity",
                "company_name": company_name,
                "company_slug": slug,
                "title": title,
                "location": loc,
                "is_us": 1 if _is_us_job(loc, extra_text=title) else 0,
                "apply_url": u,
                "department": "",
                "office": "",
                "employment_type": j.get("employmentType") or "",
                "posted_at": parse_to_iso(date_p),
                "updated_at": "",
                "raw_timestamp": str(date_p),
                "content": clean_html(j.get("description", "")) if full_content else "",
                "extracted_at": now_iso,
            })
        if extracted:
            return 200, extracted

    return st, []


async def extract_dayforce(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    tenant, site, culture, host = "", "CANDIDATEPORTAL", "en-US", ""
    if slug_or_url.startswith("http"):
        parsed = urlparse(slug_or_url)
        host = parsed.netloc
        p = parsed.path.strip("/").split("/")
        if len(p) >= 3:
            culture, tenant, site = p[0], p[1], p[2]
        elif len(p) == 2:
            tenant, site = p[0], p[1]
        elif len(p) == 1:
            tenant = p[0]
    elif "/" in slug_or_url:
        parts = slug_or_url.strip("/").split("/")
        if len(parts) >= 2:
            tenant, site = parts[0], parts[1]
        else:
            tenant = parts[0]
    else:
        tenant = slug_or_url.strip()

    if not tenant:
        return 0, []

    company_name = ""
    if host and not host.lower().startswith(("recruiting", "jobs")):
        sub = host.split(".")[0].strip()
        if sub and not _is_garbage_company_name(sub):
            company_name = sub.replace("-", " ").title()
    if not company_name or _is_garbage_company_name(company_name):
        company_name = tenant.replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []
    seen_ids = set()

    # 1. Discover cultures + real company name via sitecontext
    cultures = [culture]
    ctx_st, ctx_data = await http.get_json(f"https://jobs.dayforcehcm.com/api/geo/{tenant}/sitecontext/{tenant}/{site}/en-US", max_retries=1)
    if ctx_st == 200 and isinstance(ctx_data, dict):
        real_co = str(ctx_data.get("candidateCorrespondenceClientName") or "").strip()
        if real_co and not _is_garbage_company_name(real_co):
            company_name = real_co
        ctx_cultures = [str(c).strip() for c in (ctx_data.get("isoCultureCodes") or []) if isinstance(c, str) and c.strip()]
        if ctx_cultures:
            # Put preferred culture first, then any additional languages (capped at 4).
            ordered = ([culture] if culture in ctx_cultures else []) + [c for c in ctx_cultures if c != culture]
            cultures = list(dict.fromkeys(ordered))[:4]

    # 2. Dayforce Geo Search API with CSRF token (paginated across discovered cultures)
    csrf_st, csrf_data = await http.get_json("https://jobs.dayforcehcm.com/api/auth/csrf")
    csrf_token = csrf_data.get("csrfToken") if (csrf_st == 200 and isinstance(csrf_data, dict)) else ""
    headers = {"X-CSRF-TOKEN": csrf_token, "Content-Type": "application/json"} if csrf_token else {"Content-Type": "application/json"}
    search_url = f"https://jobs.dayforcehcm.com/api/geo/{tenant}/jobposting/search"
    st = 0
    max_pages = 80  # up to 2,000 postings per culture
    for cult in cultures:
        offset = 0
        for _ in range(max_pages):
            body = {
                "clientNamespace": tenant,
                "jobBoardCode": site,
                "cultureCode": cult,
                "paginationStart": offset,
            }
            st, res = await http.post_json(search_url, body, headers=headers)
            if st != 200 or not isinstance(res, dict):
                break
            postings = res.get("jobPostings") or []
            if not postings:
                break
            for p in postings:
                jid = str(p.get("jobPostingId") or "")
                if not jid or jid in seen_ids:
                    continue
                seen_ids.add(jid)
                title = (p.get("jobTitle") or "").strip()
                loc_list = p.get("postingLocations") or []
                loc_strs = []
                ccs: set = set()
                for a in loc_list:
                    if isinstance(a, dict):
                        cc = str(a.get("isoCountryCode") or "").upper()
                        if cc:
                            ccs.add(cc)
                        parts = [a.get("cityName", ""), a.get("stateCode", ""), cc]
                        loc_strs.append(", ".join([pt for pt in parts if pt]))
                loc = "; ".join(loc_strs)
                cc_one = "US" if "US" in ccs else (next(iter(ccs)) if len(ccs) == 1 else "")
                is_us = _is_us_job(loc, extra_text=title, country_code=cc_one)
                created = p.get("postingStartTimestampUTC") or ""
                apply_u = f"https://jobs.dayforcehcm.com/{cult}/{tenant}/{site}/jobs/{jid}"
                extracted.append({
                    "job_id": f"dayforce_{tenant}_{jid}",
                    "platform": "dayforce",
                    "company_name": company_name,
                    "company_slug": tenant,
                    "title": title,
                    "location": loc,
                    "is_us": 1 if is_us else 0,
                    "apply_url": apply_u,
                    "department": "",
                    "office": "Remote" if p.get("hasVirtualLocation") else "",
                    "work_mode": "Remote" if p.get("hasVirtualLocation") else "",
                    "employment_type": "",
                    "posted_at": parse_to_iso(created),
                    "updated_at": "",
                    "raw_timestamp": str(created),
                    "content": clean_html(p.get("jobDescription", ""))[:12000],
                    "extracted_at": now_iso,
                })
            max_count = int(res.get("maxCount") or 0)
            offset += len(postings)
            if max_count and offset >= max_count:
                break
    if extracted or st == 200:
        return 200, extracted

    # 3. HTML scraping fallback
    url_html = f"https://jobs.dayforcehcm.com/{culture}/{tenant}/{site}"
    st_h, html_t = await http.get_text(url_html)
    if st_h == 200 and html_t:
        matches = re.findall(
            r'href=[\"\'](/[^/]+/[^/]+/[^/]+/jobs/(\d+))[\"\'][^>]*>([^<]+)</a>',
            html_t, re.I,
        )
        for path, jid, title in matches:
            t_clean = title.strip()
            extracted.append({
                "job_id": f"dayforce_{tenant}_{jid}",
                "platform": "dayforce",
                "company_name": company_name,
                "company_slug": tenant,
                "title": t_clean,
                "location": "",
                "is_us": 1,
                "apply_url": f"https://jobs.dayforcehcm.com{path}",
                "department": "",
                "office": "",
                "employment_type": "",
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            })
        return 200, extracted

    return st if st else st_h, []


_UKG_WORKPLACES = {0: "Hybrid", 1: "Onsite", 2: "Remote"}


async def extract_ukg(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    host, tenant, guid = "recruiting2.ultipro.com", "", ""
    if slug_or_url.startswith("http"):
        parsed = urlparse(slug_or_url)
        host = parsed.netloc or host
        p = parsed.path.strip("/").split("/")
        if len(p) >= 3 and p[1].lower() == "jobboard":
            tenant, guid = p[0], p[2]
        elif len(p) >= 1:
            tenant = p[0]
    elif "/" in slug_or_url:
        p = slug_or_url.strip("/").split("/")
        if len(p) >= 3 and p[1].lower() == "jobboard":
            tenant, guid = p[0], p[2]
        elif len(p) >= 2:
            tenant, guid = p[0], p[1]
        else:
            tenant = p[0]
    else:
        tenant = slug_or_url.strip()

    if not tenant:
        return 0, []

    company_name = ""
    if host and not host.lower().startswith("recruiting"):
        sub = host.split(".")[0].strip()
        if sub and not _is_garbage_company_name(sub):
            company_name = sub.replace("-", " ").title()
    if _is_garbage_company_name(company_name):
        company_name = tenant.replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []
    seen_ids: set = set()
    load_url = ""

    # Discover guid & canonical loadUrl from board HTML when missing
    if not guid:
        for try_host in (host, "recruiting.ultipro.com"):
            st_b, html_b = await http.get_text(f"https://{try_host}/{tenant}")
            if st_b == 200 and html_b:
                m_lu = re.search(r'\bloadUrl:\s*"([^"]+)"', html_b)
                if m_lu:
                    load_url = urljoin(f"https://{try_host}/", html.unescape(m_lu.group(1)))
                m = re.search(r'/JobBoard/([a-zA-Z0-9-]+)', html_b)
                if m:
                    guid = m.group(1)
                    host = try_host
                    break

    # Paginated LoadSearchResults JSON API (sorted postedDateDesc)
    if guid:
        search_url = load_url or f"https://{host}/{tenant}/JobBoard/{guid}/JobBoardView/LoadSearchResults"
        page_size = 50
        skip = 0
        for _ in range(40):  # up to 2,000 postings
            body = {
                "opportunitySearch": {
                    "Top": page_size,
                    "Skip": skip,
                    "QueryString": "",
                    "OrderBy": [{"Value": "postedDateDesc", "PropertyName": "PostedDate", "Ascending": False}],
                    "OrderByKey": None,
                    "Filters": [],
                    "Coordinates": None,
                    "Extent": None,
                    "ProximitySearchType": 0,
                }
            }
            st, data = await http.post_json(search_url, body, headers={"Accept": "application/json", "X-Requested-With": "XMLHttpRequest"})
            if st != 200 or not isinstance(data, dict):
                break
            opps = data.get("opportunities") or []
            if not opps:
                break
            for o in opps:
                if not isinstance(o, dict):
                    continue
                jid = str(o.get("Id") or "")
                if not jid or jid in seen_ids:
                    continue
                seen_ids.add(jid)
                title = (o.get("Title") or "").strip()
                locs = o.get("Locations") or []
                loc_strs: List[str] = []
                ccs: set = set()
                if isinstance(locs, list):
                    for l_entry in locs:
                        if not isinstance(l_entry, dict):
                            continue
                        addr = l_entry.get("Address") if isinstance(l_entry.get("Address"), dict) else {}
                        city = str(addr.get("City") or "").strip()
                        st_obj = addr.get("State") if isinstance(addr.get("State"), dict) else {}
                        state = str(st_obj.get("Code") or st_obj.get("Name") or "").strip()
                        co_obj = addr.get("Country") if isinstance(addr.get("Country"), dict) else {}
                        country = str(co_obj.get("Name") or "").strip()
                        co_code = str(co_obj.get("Code") or "").strip().upper()
                        if co_code:
                            ccs.add(co_code)
                        s = ", ".join(dict.fromkeys(p for p in (l_entry.get("LocalizedName"), city, state, country) if p and str(p).strip()))
                        if s:
                            loc_strs.append(s)
                loc_str = "; ".join(dict.fromkeys(loc_strs))
                cc = "US" if any(c in ("US", "USA") for c in ccs) else (next(iter(ccs)) if len(ccs) == 1 else "")
                created = o.get("PostedDate") or ""
                desc = o.get("BriefDescription") or ""
                lt = o.get("JobLocationType")
                work_mode = _UKG_WORKPLACES.get(lt, "") if isinstance(lt, int) and not isinstance(lt, bool) else ""
                if not work_mode and "remote" in loc_str.lower():
                    work_mode = "Remote"
                ft = o.get("FullTime")
                emp_type = "FULL_TIME" if ft is True else ("PART_TIME" if ft is False else "")
                apply_u = f"https://{host}/{tenant}/JobBoard/{guid}/OpportunityDetail?opportunityId={jid}"
                extracted.append({
                    "job_id": f"ukg_{tenant}_{jid}",
                    "platform": "ukg",
                    "company_name": company_name,
                    "company_slug": tenant,
                    "title": title,
                    "location": loc_str,
                    "is_us": 1 if _is_us_job(loc_str, extra_text=title, country_code=cc) else 0,
                    "apply_url": apply_u,
                    "department": str(o.get("JobCategoryName") or "").strip(),
                    "office": work_mode,
                    "work_mode": work_mode,
                    "employment_type": emp_type,
                    "posted_at": parse_to_iso(created),
                    "updated_at": "",
                    "raw_timestamp": str(created),
                    "content": clean_html(desc) if full_content else "",
                    "extracted_at": now_iso,
                })
            total = data.get("totalCount")
            skip += len(opps)
            if isinstance(total, int) and skip >= total:
                break
            if len(opps) < page_size:
                break
        if extracted:
            if _is_garbage_company_name(company_name):
                for rec in extracted[:3]:
                    org = _extract_org_from_text(rec.get("content") or "")
                    if org:
                        for r2 in extracted:
                            r2["company_name"] = org
                        break
            return 200, extracted

    # Fallback to HTML scraping
    url_html = f"https://{host}/{tenant}/JobBoard"
    st_h, html_t = await http.get_text(url_html)
    if st_h == 200 and html_t:
        matches = re.findall(
            r'href=[\"\'](/[^/]+/JobBoard/[^/]+/OpportunityDetail\?opportunityId=([a-zA-Z0-9_-]+))[\"\'][^>]*>([^<]+)</a>',
            html_t, re.I,
        )
        for path, jid, title in matches:
            if jid in seen_ids:
                continue
            seen_ids.add(jid)
            t_clean = title.strip()
            extracted.append({
                "job_id": f"ukg_{tenant}_{jid}",
                "platform": "ukg",
                "company_name": company_name,
                "company_slug": tenant,
                "title": t_clean,
                "location": "",
                "is_us": 1,
                "apply_url": f"https://{host}{path}",
                "department": "",
                "office": "",
                "employment_type": "",
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            })
        return 200, extracted

    return 0, []


_SF_MAX_JOBS = 1000
_SF_MAX_BYTES = 4_000_000
_SF_GOOGLE_NS = {"g": "http://base.google.com/ns/1.0"}
_SF_TEMPLATE_TOKEN_RE = re.compile(r"\[\[([^\[\]]+)\]\]")
_SF_INVALID_EMPTY_ELEMENT_RE = re.compile(r"<>\s*[^<]*?</>")
_SF_TITLE_LOCATION_RE = re.compile(r"^(?P<title>.+?)\s*\((?P<loc>[^()]+)\)\s*$")
_SF_EMPTY_LEGACY_VALUES = {"", "n/a", "na", "none", "not applicable"}
_SF_ACCOUNT_ID_RE = re.compile(r"[a-z0-9][a-z0-9._-]*")
_SF_DIRTY_SUBDOMAIN_RE = re.compile(r"^career\d+$", re.I)
_SF_LEGACY_COUNTRIES = {
    "australia", "brazil", "canada", "china", "denmark", "france", "germany", "india",
    "ireland", "italy", "japan", "malaysia", "mexico", "netherlands", "poland", "romania",
    "singapore", "south africa", "spain", "sweden", "switzerland", "taiwan", "thailand",
    "united arab emirates", "united kingdom", "united states", "vietnam",
}
_SF_EMPLOYER_TAG_IGNORED = frozenset({
    "careers.burckhardtcompression.com", "careers.faurecia.com", "careers.gpt.com.au",
    "careers.irco.com", "careers.syensqo.com", "jobpostings.alberta.ca",
    "jobs.aegeanair.com", "jobs.buschvacuum.com", "jobs.efw.aero", "jobs.galp.com",
    "jobs.prezero.com", "jobs.scania.com", "jobs.vibrantm.com",
    "jobsearch.createyourowncareer.com", "lavoraconnoi.finiper.it", "workforindiana.in.gov",
})
_SF_LEGACY_DESC_RE = re.compile(r'<div\b[^>]*\bclass="[^"]*\bjoqReqDescription\b[^>]*>', re.IGNORECASE)
_SF_LEGACY_POSTED_RE = re.compile(r'\bid="postedOnFastDate"\s+value="(\d+)"')
_SF_SITE_DESC_RE = re.compile(r'<(?P<tag>[a-z][a-z0-9]*)\b[^>]*\bitemprop="description"[^>]*>', re.IGNORECASE)


def _sf_is_legacy_host(host: str) -> bool:
    h = (host or "").lower().rstrip(".")
    return h.endswith((".successfactors.com", ".successfactors.eu", ".sapsf.com", ".sapsf.eu", ".sapsf.cn"))


def _sf_employer_name(value: Optional[str]) -> str:
    if not value:
        return ""
    v = value.strip()
    return "" if (not v or _SF_ACCOUNT_ID_RE.fullmatch(v)) else v


def _sf_split_title_loc(raw: str, legacy: bool = False) -> Tuple[str, str]:
    m = _SF_TITLE_LOCATION_RE.match(raw)
    if not m:
        return raw, ""
    inner = m.group("loc").strip()
    if legacy:
        parts = [p.strip() for p in inner.split(",")]
        if len(parts) < 2:
            return raw, ""
        tail = parts[-1]
        if (
            tail.casefold() in _SF_LEGACY_COUNTRIES
            or re.fullmatch(r"[A-Z]{3}", tail)
            or (len(parts) >= 3 and re.fullmatch(r"[A-Z]{2}", parts[-2]) and re.fullmatch(r"[A-Z]{2}", tail))
        ):
            return m.group("title").strip(), inner
        return raw, ""
    if "," in inner or re.search(r"\b[A-Z]{2}\b", inner):
        return m.group("title").strip(), inner
    return raw, ""


def _sf_legacy_field_empty(val: str) -> bool:
    n = re.sub(r"\s+", " ", val).strip().casefold()
    return n in _SF_EMPTY_LEGACY_VALUES or "not applicable" in n


def _sf_legacy_location(item: ET.Element) -> str:
    direct = (item.findtext("Location") or "").strip()
    if direct and not _sf_legacy_field_empty(direct):
        return html.unescape(direct)
    generic: List[str] = []
    specific: List[str] = []
    cities: List[str] = []
    states: List[str] = []
    countries: List[str] = []
    for child in item:
        label = (child.findtext("label") or "").strip()
        val = (child.findtext("value") or "").strip()
        if not label or not val or _sf_legacy_field_empty(val):
            continue
        norm = re.sub(r"[^a-z]+", " ", label.casefold()).strip()
        if "additional" in norm:
            continue
        if norm == "location":
            generic.append(val)
        elif "location" in norm:
            specific.append(val)
        elif "city" in norm or "town" in norm:
            cities.append(val)
        elif "state" in norm or "province" in norm:
            states.append(val)
        elif "country" in norm or norm == "region":
            countries.append(val)
    if specific:
        return html.unescape(specific[0])
    if generic and "," in generic[0]:
        return html.unescape(generic[0])
    comps: List[str] = []
    seen_c: set = set()
    for v in (*cities, *states, *countries, *generic):
        if v.casefold() not in seen_c:
            comps.append(v)
            seen_c.add(v.casefold())
    return html.unescape(", ".join(comps)) if comps else ""


def _sf_legacy_department(item: ET.Element) -> str:
    for tag in ("Department", "Division"):
        d = (item.findtext(tag) or "").strip()
        if d and not _sf_legacy_field_empty(d):
            return html.unescape(d)
    for child in item:
        label = (child.findtext("label") or "").strip()
        val = (child.findtext("value") or "").strip()
        if label and val and not _sf_legacy_field_empty(val):
            norm = re.sub(r"[^a-z]+", " ", label.casefold()).strip()
            if norm in ("department", "job function", "function"):
                return html.unescape(val)
    return ""


def _sf_parse_pubdate(raw: Optional[str]) -> str:
    if not raw or not raw.strip():
        return ""
    try:
        dt = email.utils.parsedate_to_datetime(raw.strip())
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except Exception:
        return parse_to_iso(raw)


def _sf_parse_java_date(raw: Optional[str]) -> str:
    parts = (raw or "").strip().split()
    if len(parts) == 6 and parts[4] in ("UTC", "GMT"):
        try:
            dt = datetime.strptime(f"{parts[1]} {parts[2]} {parts[5]} {parts[3]}", "%b %d %Y %H:%M:%S").replace(tzinfo=timezone.utc)
            return dt.isoformat()
        except ValueError:
            pass
    return ""


def _sf_extract_element_inner(page_html: str, start_re: re.Pattern) -> str:
    opening = start_re.search(page_html)
    if opening is None:
        return ""
    tag_name = opening.groupdict().get("tag", "div")
    tags = re.compile(rf"<(/?){tag_name}\b[^>]*>", re.IGNORECASE)
    depth = 1
    for t in tags.finditer(page_html, opening.end()):
        if t.group(1):
            depth -= 1
            if depth == 0:
                return page_html[opening.end():t.start()]
        elif not t.group(0).endswith("/>"):
            depth += 1
    return ""


def _sf_parse_legacy_xml(xml_text: str, host: str, company_id: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        sanitized = _SF_INVALID_EMPTY_ELEMENT_RE.sub("", xml_text)
        try:
            root = ET.fromstring(sanitized)
        except ET.ParseError:
            return (404 if "sysmsg error" in xml_text else 0), []
    if root.tag != "Job-Listing":
        return (404 if "sysmsg error" in xml_text else 0), []

    df_votes = mf_votes = 0
    for val in root.iterfind("./Job/Posted-Date"):
        parts = (val.text or "").strip().split("/")
        if len(parts) == 3 and parts[0].isdigit() and parts[1].isdigit():
            a, b = int(parts[0]), int(parts[1])
            if a > 12 >= b:
                df_votes += 1
            elif b > 12 >= a:
                mf_votes += 1
    slash_fmt = "%d/%m/%Y" if df_votes > mf_votes else "%m/%d/%Y"

    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []
    seen: set = set()
    for item in root.findall("./Job"):
        if len(extracted) >= _SF_MAX_JOBS:
            break
        req_id = (item.findtext("ReqId") or "").strip()
        title_raw = (item.findtext("JobTitle") or "").strip()
        if not req_id or not title_raw or req_id in seen:
            continue
        seen.add(req_id)
        title, t_loc = _sf_split_title_loc(html.unescape(title_raw), legacy=True)
        loc_str = _sf_legacy_location(item) or t_loc
        posted_raw = (item.findtext("Posted-Date") or "").strip()
        posted_iso = ""
        for fmt in (slash_fmt, "%Y-%m-%d"):
            try:
                posted_iso = datetime.strptime(posted_raw, fmt).replace(tzinfo=timezone.utc).isoformat()
                break
            except ValueError:
                continue
        desc = ""
        if full_content:
            repls: Dict[str, str] = {"id": req_id}
            for child in item:
                v = (child.text or "").strip() or (child.findtext("value") or "").strip()
                if v:
                    repls[child.tag] = v
            raw_d = item.findtext("Job-Description") or ""
            rendered = _SF_TEMPLATE_TOKEN_RE.sub(lambda m: repls.get(m.group(1), ""), raw_d)
            desc = clean_html(rendered)
        apply_u = f"https://{host}/sfcareer/jobreqcareer?{urlencode({'jobId': req_id, 'company': company_id})}"
        extracted.append({
            "job_id": f"successfactors_{company_id}_{req_id}",
            "platform": "successfactors",
            "company_name": company_id,
            "company_slug": company_id,
            "title": title,
            "location": loc_str,
            "is_us": 1 if is_us_location(loc_str, extra_text=title) else 0,
            "apply_url": apply_u,
            "department": _sf_legacy_department(item),
            "office": "",
            "employment_type": "",
            "posted_at": posted_iso,
            "updated_at": "",
            "raw_timestamp": posted_raw,
            "content": desc,
            "extracted_at": now_iso,
        })
    return 200, extracted


def _sf_parse_rss_xml(xml_text: str, host: str, slug_label: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Incremental streaming parse of SuccessFactors RSS /sitemal.xml; tolerates truncated tail at max_bytes."""
    employer_tagged = host.lower() not in _SF_EMPLOYER_TAG_IGNORED
    channel_title = ""
    open_els: List[ET.Element] = []
    root_tag: Optional[str] = None
    has_channel = False
    untitled: List[Dict[str, Any]] = []
    extracted: List[Dict[str, Any]] = []
    seen: set = set()
    now_iso = datetime.now(timezone.utc).isoformat()
    parser = ET.XMLPullParser(events=("start", "end"))

    def _consume_events() -> bool:
        nonlocal root_tag, has_channel, channel_title
        for ev, el in parser.read_events():
            if ev == "start":
                if root_tag is None:
                    root_tag = el.tag
                    if root_tag.startswith("{http://www.workday.com/"):
                        return True
                if el.tag == "channel":
                    has_channel = True
                open_els.append(el)
                continue
            if not open_els:
                continue
            open_els.pop()
            parent = open_els[-1] if open_els else None
            if el.tag == "title" and not channel_title and parent is not None and parent.tag == "channel":
                channel_title = (el.text or "").strip()
                continue
            if el.tag != "item":
                continue
            link = (el.findtext("link") or "").strip()
            if not link:
                if parent is not None:
                    parent.remove(el)
                continue
            gid = (el.findtext("g:id", namespaces=_SF_GOOGLE_NS) or "").strip()
            if not gid:
                tail = link.rstrip("/").rsplit("/", 1)[-1]
                gid = re.split(r"[?&#]", tail, maxsplit=1)[0] or (el.findtext("guid") or link).strip()
            if gid in seen:
                if parent is not None:
                    parent.remove(el)
                continue
            seen.add(gid)
            title_raw = (el.findtext("title") or "").strip() or "Untitled"
            title, t_loc = _sf_split_title_loc(title_raw, legacy=False)
            g_loc = (el.findtext("g:location", namespaces=_SF_GOOGLE_NS) or "").strip()
            loc_str = t_loc or g_loc
            pub_raw = (el.findtext("pubDate") or "").strip()
            posted_iso = _sf_parse_pubdate(pub_raw)
            if not posted_iso:
                for ptag in ("postDate", "publishedDate", "pubdate", "date"):
                    v = (el.findtext(ptag) or "").strip()
                    if v:
                        posted_iso = _sf_parse_pubdate(v)
                        if posted_iso:
                            pub_raw = v
                            break
            g_emp = _sf_employer_name(el.findtext("g:employer", namespaces=_SF_GOOGLE_NS)) if employer_tagged else ""
            comp = g_emp or channel_title or slug_label
            dept = (el.findtext("g:job_function", namespaces=_SF_GOOGLE_NS) or "").strip()
            emp_type = (
                (el.findtext("g:job_type", namespaces=_SF_GOOGLE_NS) or "").strip()
                or (el.findtext("g:employment_type", namespaces=_SF_GOOGLE_NS) or "").strip()
            )
            desc = clean_html(el.findtext("description") or "") if full_content else ""
            rec = {
                "job_id": f"successfactors_{slug_label}_{gid}",
                "platform": "successfactors",
                "company_name": comp,
                "company_slug": slug_label,
                "title": title,
                "location": loc_str,
                "is_us": 1 if is_us_location(loc_str, extra_text=title) else 0,
                "apply_url": link,
                "department": dept,
                "office": "",
                "employment_type": emp_type,
                "posted_at": posted_iso,
                "updated_at": "",
                "raw_timestamp": pub_raw,
                "content": desc,
                "extracted_at": now_iso,
            }
            extracted.append(rec)
            if not g_emp and not channel_title:
                untitled.append(rec)
            if parent is not None:
                parent.remove(el)
            if len(extracted) >= _SF_MAX_JOBS:
                return True
        return False

    try:
        for start in range(0, len(xml_text), 65536):
            parser.feed(xml_text[start:start + 65536])
            if _consume_events():
                break
        else:
            parser.close()
            _consume_events()
    except ET.ParseError:
        # Bounded feed may end mid-tag; keep all complete items parsed so far.
        if not extracted:
            return 0, []

    if root_tag and root_tag.lower() != "rss" and not has_channel and not extracted:
        return 404, []
    if channel_title:
        for rec in untitled:
            rec["company_name"] = channel_title
    return 200, extracted


async def extract_successfactors(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw_slug = (slug or "").strip()
    if not raw_slug or _SF_DIRTY_SUBDOMAIN_RE.match(raw_slug):
        return 404, []

    rss_headers = {"Accept": "application/rss+xml, application/xml, text/xml;q=0.9,*/*;q=0.8"}
    parsed = urlparse(raw_slug if raw_slug.startswith(("http://", "https://")) else "")
    query = parse_qs(parsed.query)
    company_vals = query.get("company")
    if parsed.scheme in ("http", "https") and parsed.hostname and _sf_is_legacy_host(parsed.hostname) and company_vals and company_vals[0].strip():
        cid = company_vals[0].strip()
        if _SF_DIRTY_SUBDOMAIN_RE.match(cid):
            return 404, []
        lq: Dict[str, str] = {"company": cid, "career_ns": "job_listing_summary", "resultType": "XML"}
        loc_vals = query.get("rcm_site_locale")
        if loc_vals and loc_vals[0].strip():
            lq["rcm_site_locale"] = loc_vals[0].strip()
        feed_url = urlunparse(("https", parsed.hostname, "/career", "", urlencode(lq), ""))
        st, body, _ = await http.get_text_capped(feed_url, headers=rss_headers, max_bytes=_SF_MAX_BYTES, follow_redirects=True)
        if st != 200 or not body:
            return st, []
        return _sf_parse_legacy_xml(body, parsed.hostname, cid, full_content)

    # Recruiting Marketing /sitemal.xml (canonical path includes typo)
    if raw_slug.startswith(("http://", "https://")):
        p = urlparse(raw_slug)
        base_path = p.path.rstrip("/")
        if base_path.lower().endswith("/sitemal.xml"):
            feed_url = urlunparse((p.scheme, p.netloc, base_path, "", "", ""))
        else:
            feed_url = urlunparse((p.scheme, p.netloc, f"{base_path}/sitemal.xml", "", "", ""))
        slug_label = (p.hostname or raw_slug).lower()
    elif "." in raw_slug:
        feed_url = f"https://{raw_slug.rstrip('/')}/sitemal.xml"
        slug_label = raw_slug.split("/", 1)[0].lower()
    else:
        feed_url = f"https://job.{raw_slug}.com/sitemal.xml"
        slug_label = raw_slug

    cur_url = feed_url
    status = 0
    for _ in range(6):
        st, body, rh = await http.get_text_capped(cur_url, headers=rss_headers, max_bytes=_SF_MAX_BYTES, follow_redirects=False)
        status = st
        if st == 410:
            return 404, []
        if st in (301, 302, 303, 307, 308):
            target = urljoin(cur_url, rh.get("location", ""))
            if not target or not urlparse(target).path.lower().endswith("/sitemal.xml"):
                return 404, []
            cur_url = target
            continue
        if st == 200 and body:
            host = urlparse(cur_url).hostname or slug_label
            return _sf_parse_rss_xml(body, host, slug_label, full_content)
        break

    # Fallback for bare company IDs on legacy career4 XML feed
    if "." not in raw_slug and not raw_slug.startswith(("http://", "https://")):
        legacy_url = f"https://career4.successfactors.com/career?{urlencode({'company': raw_slug, 'career_ns': 'job_listing_summary', 'resultType': 'XML'})}"
        l_st, l_body, _ = await http.get_text_capped(legacy_url, headers=rss_headers, max_bytes=_SF_MAX_BYTES, follow_redirects=True)
        if l_st == 200 and l_body and "<Job-Listing" in l_body:
            return _sf_parse_legacy_xml(l_body, "career4.successfactors.com", raw_slug, full_content)

    return status, []


_WD_PAGE_LIMIT = 20
_WD_QUERY_TOTAL_CAP = 2000
_WD_MAX_SUBDIV_DEPTH = 3
_WD_MAX_REQUESTS = 180
_WD_FACET_VALUE_CAP = 55
_WD_SUBDIVISION_FACETS = (
    "jobFamilyGroup",
    "timeType",
    "locationCountry",
    "Location_Country",
    "locationRegionStateProvince",
    "Location_Region_State_Province",
    "locations",
    "workerSubType",
)
_WD_IGNORED_FACETS = frozenset({"distance"})
_WD_POSTING_COUNTER_RE = re.compile(r"-\d{1,3}$")
_WD_LOC_ROLLUP_RE = re.compile(r"^\s*\d+\s+Locations?\s*$", re.IGNORECASE)
_WD_EMP_MAP = {
    "full time": "FULL_TIME", "full_time": "FULL_TIME", "fulltime": "FULL_TIME",
    "part time": "PART_TIME", "part_time": "PART_TIME", "parttime": "PART_TIME",
    "fixed term": "CONTRACT", "contract": "CONTRACT",
    "intern": "INTERN", "internship": "INTERN", "temporary": "TEMPORARY",
}


def _wd_norm_work_mode(val: Any) -> str:
    if not isinstance(val, str) or not val.strip():
        return ""
    norm = val.strip().lower()
    if norm in ("remote", "fully remote", "100% remote", "work from home", "telecommute", "telework"):
        return "remote"
    if "hybrid" in norm:
        return "hybrid"
    if norm in ("on-site", "onsite", "in office", "in-office", "office"):
        return "onsite"
    if "remote" in norm:
        return "remote"
    if "site" in norm or "office" in norm:
        return "onsite"
    return ""


def _wd_canonical_path(bullet_fields: Any, external_path: str) -> str:
    if not external_path or not isinstance(bullet_fields, list):
        return external_path
    final_seg = external_path.strip().rstrip("/").rsplit("/", 1)[-1].casefold()
    has_whole = False
    has_counted = False
    for val in bullet_fields:
        if not isinstance(val, str):
            continue
        cleaned = val.strip()
        if not cleaned or len(cleaned) > 64 or not any(c.isdigit() for c in cleaned):
            continue
        if not re.fullmatch(r"[A-Za-z0-9._-]+", cleaned):
            continue
        marker = cleaned.casefold()
        if final_seg.endswith(f"_{marker}"):
            has_whole = True
        elif re.fullmatch(rf".*_{re.escape(marker)}-\d{{1,3}}", final_seg):
            has_counted = True
    if not has_whole and has_counted:
        return _WD_POSTING_COUNTER_RE.sub("", external_path.strip().rstrip("/"))
    return external_path


def _wd_facet_values(facets: Any) -> Dict[str, List[Tuple[str, int]]]:
    found: Dict[str, List[Tuple[str, int]]] = {}
    if not isinstance(facets, list):
        return found
    for facet in facets:
        if not isinstance(facet, dict):
            continue
        values = [v for v in (facet.get("values") or []) if isinstance(v, dict)]
        nested = [v for v in values if v.get("facetParameter")]
        if nested:
            for p, items in _wd_facet_values(nested).items():
                found.setdefault(p, items)
            continue
        param = facet.get("facetParameter")
        if not isinstance(param, str) or not param or param in _WD_IGNORED_FACETS:
            continue
        items: List[Tuple[str, int]] = []
        for v in values:
            vid = v.get("id")
            try:
                cnt = int(v.get("count") or 0)
            except (TypeError, ValueError):
                continue
            if isinstance(vid, str) and vid and cnt > 0:
                items.append((vid, cnt))
        if items:
            found.setdefault(param, items)
    return found


def _wd_pick_facet(facets: Any, applied: set, size: int) -> Optional[Tuple[str, List[Tuple[str, int]]]]:
    by_param = {
        p: items for p, items in _wd_facet_values(facets).items()
        if p not in applied and len(items) >= 2
    }
    if not by_param:
        return None
    rank = {p: i for i, p in enumerate(_WD_SUBDIVISION_FACETS)}
    complete = {
        p: items for p, items in by_param.items()
        if sum(c for _, c in items) >= size * 0.99
        and (len(items) < _WD_FACET_VALUE_CAP or sum(c for _, c in items) <= size * 1.01)
    }
    if complete:
        exact = {p: items for p, items in complete.items() if sum(c for _, c in items) <= size * 1.01}
        pool = exact or complete
        param = min(pool, key=lambda p: (rank.get(p, len(rank)), -len(pool[p])))
        return param, pool[param]
    param = max(
        by_param,
        key=lambda p: (
            not (len(by_param[p]) >= _WD_FACET_VALUE_CAP and sum(c for _, c in by_param[p]) > size),
            min(sum(c for _, c in by_param[p]), size),
            -rank.get(p, len(rank)),
            len(by_param[p]),
        ),
    )
    return param, by_param[param]


def _wd_tenant_gone(status: int, body: str) -> bool:
    if status not in (401, 403, 410, 422):
        return False
    try:
        payload = json.loads(body) if body else {}
    except ValueError:
        return False
    if not isinstance(payload, dict):
        return False
    code = payload.get("errorCode")
    msg = str(payload.get("message") or "").strip().casefold()
    if status == 410 and code == "ERR_TENANT_MIGRATED":
        return True
    if status == 422 and code == "HTTP_422":
        return True
    if status == 401 and code == "HTTP_401" and msg.startswith("unable to verify credentials for system account"):
        return True
    if status == 403 and code == "S22" and msg == "permission denied":
        return True
    return False


async def extract_workday(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """
    Extracts live jobs from Workday via CXS REST API (https://{host}/wday/cxs/{company}/{site}/jobs).
    Supports full board URLs (myworkdayjobs.com & myworkdaysite.com) or tenant/instance/site slugs.
    Paginates past 20 rows and subdivides by facets when reported total hits the 2,000 cap.
    """
    host = ""
    company = ""
    site = ""
    raw = (slug_or_url or "").strip()

    if raw.startswith(("http://", "https://")):
        parsed = urlparse(raw)
        host = parsed.netloc
        path_parts = [p for p in parsed.path.strip("/").split("/") if p]
        if path_parts and re.fullmatch(r"[a-z]{2}-[A-Z]{2}", path_parts[0]):
            path_parts = path_parts[1:]
        if "myworkdaysite.com" in host.lower() and len(path_parts) >= 3 and path_parts[0].lower() == "recruiting":
            company, site = path_parts[1], path_parts[2]
            base_url = f"https://{host}/recruiting/{company}/{site}"
        else:
            company = host.split(".")[0]
            site = path_parts[0] if path_parts else "external"
            base_url = f"https://{host}/{site}"
    elif "/" in raw:
        parts = raw.strip("/").split("/")
        if len(parts) >= 3:
            company, instance, site = parts[0], parts[1], parts[2]
            host = f"{company}.{instance}.myworkdayjobs.com"
        else:
            company, site = parts[0], parts[1]
            host = f"{company}.myworkdayjobs.com"
        base_url = f"https://{host}/{site}"
    else:
        company = raw
        site = "external"
        host = f"{company}.myworkdayjobs.com"
        base_url = f"https://{host}/{site}"

    if not host or not company or not site:
        return 0, []

    company_slug = company
    company_name = company.replace("-", " ").title()
    detail_prefix = f"https://{host}/wday/cxs/{company}/{site}"
    api_url = f"{detail_prefix}/jobs"
    hdrs = {"Content-Type": "application/json", "Accept": "application/json"}
    deadline = time.monotonic() + 12.0
    # Reserve 3s for inline detail startDate/JD enrichment when full_content=True.
    list_deadline = deadline - 3.0 if full_content else deadline
    sem = asyncio.Semaphore(6)
    req_count = 0
    seen: Dict[str, Dict[str, Any]] = {}
    now_iso = datetime.now(timezone.utc).isoformat()
    first_status = 0

    def _absorb(postings: List[Dict[str, Any]]) -> None:
        for p in postings:
            if not isinstance(p, dict):
                continue
            title = str(p.get("title") or "").strip()
            ext_path = str(p.get("externalPath") or "").strip()
            bullets = p.get("bulletFields") or []
            canon = _wd_canonical_path(bullets, ext_path)
            if canon:
                key = f"{host.lower()}{canon.rstrip('/')}"
                job_id_suffix = canon.rstrip("/").rsplit("_", 1)[-1] if "_" in canon else canon.rstrip("/").rsplit("/", 1)[-1]
            else:
                key = f"{host.lower()}:{title}"
                job_id_suffix = str(hash(title) & 0xffffffff)
            if key in seen:
                continue
            loc = str(p.get("locationsText") or "").strip()
            if not loc and isinstance(bullets, list) and len(bullets) > 1:
                cand = str(bullets[1] or "").strip()
                if cand:
                    loc = cand
            is_rollup = bool(_WD_LOC_ROLLUP_RE.match(loc))
            time_type = str(p.get("timeType") or "").strip()
            emp_type = ""
            if time_type:
                nt = time_type.lower().replace("-", " ")
                emp_type = _WD_EMP_MAP.get(nt, "")
                if not emp_type:
                    for needle, mapped in _WD_EMP_MAP.items():
                        if needle in nt:
                            emp_type = mapped
                            break
                if not emp_type:
                    emp_type = time_type
            work_mode = _wd_norm_work_mode(p.get("remoteType"))
            dept = str(p.get("jobFamilyGroup") or "").strip()
            date_p = str(p.get("postedOn") or "").strip()
            posted_iso = parse_to_iso(date_p)
            apply_url = f"{base_url}{ext_path}" if ext_path else base_url
            is_us = 0 if is_rollup else (1 if _is_us_job(loc, extra_text=title) else 0)
            seen[key] = {
                "job_id": f"workday_{company_slug}_{job_id_suffix}",
                "platform": "workday",
                "company_name": company_name,
                "company_slug": company_slug,
                "title": title,
                "location": loc,
                "is_us": is_us,
                "apply_url": apply_url,
                "department": dept,
                "office": "Remote" if work_mode == "remote" else "",
                "employment_type": emp_type,
                "work_mode": work_mode,
                "posted_at": posted_iso,
                "updated_at": "",
                "raw_timestamp": date_p,
                "date_source": "workday_relative" if posted_iso else "",
                "content": "",
                "extracted_at": now_iso,
                "_ext_path": ext_path,
            }

    async def _query(applied_facets: Dict[str, List[str]], offset: int) -> Tuple[int, Optional[Dict[str, Any]]]:
        nonlocal req_count
        if req_count >= _WD_MAX_REQUESTS or time.monotonic() >= list_deadline:
            return 0, None
        req_count += 1
        body = {"appliedFacets": applied_facets, "limit": _WD_PAGE_LIMIT, "offset": offset, "searchText": ""}
        async with sem:
            st, txt, _ = await http.request_raw("POST", api_url, headers=hdrs, json_data=body, follow_redirects=True)
        if st == 200 and txt:
            try:
                data = json.loads(txt)
                if isinstance(data, dict):
                    return 200, data
            except ValueError:
                return 0, None
        if offset == 0 and not applied_facets and _wd_tenant_gone(st, txt):
            return 404, None
        return st, None

    async def _fan_out(applied_facets: Dict[str, List[str]], total: int) -> None:
        offsets = list(range(_WD_PAGE_LIMIT, min(total, _WD_QUERY_TOTAL_CAP), _WD_PAGE_LIMIT))
        if not offsets:
            return
        results = await asyncio.gather(*(_query(applied_facets, o) for o in offsets), return_exceptions=True)
        for res in results:
            if isinstance(res, tuple) and res[0] == 200 and isinstance(res[1], dict):
                _absorb(res[1].get("jobPostings") or [])

    async def _exhaust(applied_facets: Dict[str, List[str]], depth: int) -> None:
        nonlocal first_status
        st, data = await _query(applied_facets, 0)
        if depth == 0 and not applied_facets:
            first_status = st
        if st != 200 or not isinstance(data, dict):
            return
        _absorb(data.get("jobPostings") or [])
        total = int(data.get("total") or 0)
        if total <= _WD_PAGE_LIMIT:
            return
        if total == _WD_QUERY_TOTAL_CAP and depth < _WD_MAX_SUBDIV_DEPTH and time.monotonic() < list_deadline and req_count < _WD_MAX_REQUESTS:
            picked = _wd_pick_facet(data.get("facets") or [], set(applied_facets), total)
            if picked is not None:
                param, vals = picked
                tasks = [
                    _exhaust({**applied_facets, param: [vid]}, depth + 1)
                    for vid, _ in vals
                ]
                await asyncio.gather(*tasks, return_exceptions=True)
                return
        await _fan_out(applied_facets, total)

    await _exhaust({}, 0)
    if first_status != 200 and not seen:
        return first_status, []

    extracted = sorted(
        seen.values(),
        key=lambda r: (bool(r.get("posted_at")), r.get("posted_at") or ""),
        reverse=True,
    )
    if full_content and extracted and time.monotonic() < deadline:
        detail_sem = asyncio.Semaphore(4)
        detail_targets = [r for r in extracted[:40] if r.get("_ext_path")]

        async def _enrich(rec: Dict[str, Any]) -> None:
            if time.monotonic() >= deadline:
                return
            ext_p = rec.get("_ext_path") or ""
            d_url = f"{detail_prefix}{ext_p}"
            async with detail_sem:
                st, d_data = await http.get_json(d_url, headers={"Accept": "application/json"}, max_retries=1)
            if st != 200 or not isinstance(d_data, dict):
                return
            info = d_data.get("jobPostingInfo")
            if not isinstance(info, dict):
                return
            org = d_data.get("hiringOrganization")
            if isinstance(org, dict) and str(org.get("name") or "").strip():
                rec["company_name"] = str(org["name"]).strip()
            for dk in ("jobDescription", "externalJobDescription", "description"):
                dv = info.get(dk)
                if isinstance(dv, str) and dv.strip():
                    rec["content"] = clean_html(dv)[:25_000]
                    break
            addl = info.get("additionalLocations")
            locs = []
            for lv in [info.get("location"), *(addl if isinstance(addl, list) else [])]:
                txt_l = lv.get("descriptor") if isinstance(lv, dict) else lv
                if isinstance(txt_l, str) and txt_l.strip() and txt_l.strip() not in locs:
                    locs.append(txt_l.strip())
            if locs:
                rec["location"] = " | ".join(locs)
                entry = info.get("jobRequisitionLocation") if isinstance(info.get("jobRequisitionLocation"), dict) else {}
                c_obj = entry.get("country") if isinstance(entry.get("country"), dict) else (info.get("country") if isinstance(info.get("country"), dict) else {})
                cc = str(c_obj.get("alpha2Code") or "").strip().upper()
                rec["is_us"] = 1 if _is_us_job(rec["location"], extra_text=rec["title"], country_code=cc) else 0
            if info.get("remoteType"):
                wm = _wd_norm_work_mode(info["remoteType"])
                if wm:
                    rec["work_mode"] = wm
            if info.get("startDate"):
                rec["posted_at"] = parse_to_iso(info["startDate"])
                rec["raw_timestamp"] = str(info["startDate"])
                rec["date_source"] = "ats_api"

        await asyncio.gather(*(_enrich(r) for r in detail_targets), return_exceptions=True)

    for rec in extracted:
        rec.pop("_ext_path", None)
    return 200, extracted


_ADP_PAGE_LIMIT = 100
_ADP_MAX_JOBS = 2000
_ADP_SWAPPED_RATIO = 2.0
_ADP_SALARY_PERIODS = {
    "AN": "year", "ANNUAL": "year", "ANNUALLY": "year", "YEAR": "year",
    "HR": "hour", "HOURLY": "hour", "HOUR": "hour",
    "DA": "day", "DAILY": "day", "DAY": "day",
    "WK": "week", "WEEKLY": "week", "WEEK": "week",
    "MO": "month", "MONTHLY": "month", "MONTH": "month",
}
_ADP_EMP_PATTERNS = (
    ("intern", "INTERN"), ("temporary", "TEMPORARY"), ("seasonal", "TEMPORARY"),
    ("contract", "CONTRACT"), ("part-time", "PART_TIME"), ("part time", "PART_TIME"),
    ("full-time", "FULL_TIME"), ("full time", "FULL_TIME"), ("regular", "FULL_TIME"),
)


def _adp_custom_str(item: Dict[str, Any], code: str) -> str:
    cfg = item.get("customFieldGroup")
    fields = cfg.get("stringFields") if isinstance(cfg, dict) else None
    if not isinstance(fields, list):
        return ""
    for f in fields:
        if isinstance(f, dict) and (f.get("nameCode") or {}).get("codeValue") == code:
            v = f.get("stringValue")
            return str(v).strip() if v is not None else ""
    return ""


def _adp_custom_code(item: Dict[str, Any], code: str) -> Tuple[str, str]:
    cfg = item.get("customFieldGroup")
    fields = cfg.get("codeFields") if isinstance(cfg, dict) else None
    if not isinstance(fields, list):
        return "", ""
    for f in fields:
        if isinstance(f, dict) and (f.get("nameCode") or {}).get("codeValue") == code:
            return str(f.get("codeValue") or "").strip(), str(f.get("shortName") or "").strip()
    return "", ""


def _adp_clean_amount(rate: Any) -> Optional[float]:
    if not isinstance(rate, dict):
        return None
    val = rate.get("amountValue")
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    return float(val) if val > 0 else None


async def extract_adp(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """
    Extracts live jobs from ADP Workforce Now public recruitment API.
    Supports workforcenow.adp.com & workforcenow.cloud.adp.com, full pagination,
    customFieldGroup metadata, and sanitized pay bounds.
    """
    raw = (slug_or_url or "").strip()
    host = "workforcenow.adp.com"
    origin = f"https://{host}"
    cid = raw
    ccid = None
    lang = "en_US"
    if raw.startswith(("http://", "https://")):
        parsed = urlparse(raw)
        if parsed.hostname and parsed.hostname.lower() in ("workforcenow.adp.com", "workforcenow.cloud.adp.com"):
            host = parsed.hostname.lower()
            origin = f"{parsed.scheme}://{parsed.netloc}"
        qs = parse_qs(parsed.query)
        cid = (qs.get("cid") or [raw])[0].strip()
        ccid = (qs.get("ccId") or [None])[0]
        raw_lang = (qs.get("lang") or [""])[0].strip()
        if raw_lang and raw_lang.lower() not in ("none", "null", "undefined"):
            lang = raw_lang
    elif "cid=" in raw:
        qs = parse_qs(urlparse(raw).query)
        cid = (qs.get("cid") or [raw])[0].strip()
        ccid = (qs.get("ccId") or [None])[0]
    elif "/" in raw:
        parts = raw.split("/", 1)
        cid, ccid = parts[0].strip(), parts[1].strip()

    if not cid:
        return 0, []

    hdrs = {
        "Accept": "application/json",
        "X-Requested-With": "XMLHttpRequest",
        "Accept-Language": lang,
        "locale": lang,
        "x-forwarded-host": host,
    }
    base_api = f"{origin}/mascsr/default/careercenter/public/events/staffing/v1/job-requisitions"
    all_items: List[Dict[str, Any]] = []
    seen_ids = set()
    offset = 0
    last_status = 0
    deadline = time.monotonic() + 12.0

    while offset < _ADP_MAX_JOBS and time.monotonic() < deadline:
        q = {"cid": cid, "lang": lang, "locale": lang, "$top": str(_ADP_PAGE_LIMIT), "$skip": str(offset), "userQuery": ""}
        if ccid:
            q["ccId"] = ccid
        st, data = await http.get_json(f"{base_api}?{urlencode(q)}", headers=hdrs)
        last_status = st
        if st != 200 or not isinstance(data, dict):
            break
        batch = data.get("jobRequisitions")
        if not isinstance(batch, list) or not batch:
            break
        for it in batch:
            if not isinstance(it, dict):
                continue
            iid = str(it.get("itemID") or "").strip()
            if iid and iid in seen_ids:
                continue
            if iid:
                seen_ids.add(iid)
            all_items.append(it)
        offset += len(batch)
        meta = data.get("meta") if isinstance(data.get("meta"), dict) else {}
        total = meta.get("totalNumber")
        if isinstance(total, int) and offset >= total:
            break
        if len(batch) < _ADP_PAGE_LIMIT and not isinstance(total, int):
            break

    if not all_items:
        return last_status, []

    first_item_id = str(all_items[0].get("itemID") or "")
    company_name = await _resolve_adp_company_name(http, cid, ccid, first_item_id)
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted: List[Dict[str, Any]] = []

    for item in all_items:
        item_id = str(item.get("itemID") or "").strip()
        title = str(item.get("requisitionTitle") or "").strip()
        if not item_id or not title:
            continue
        locations: List[str] = []
        cc = ""
        for loc in item.get("requisitionLocations") or []:
            if not isinstance(loc, dict):
                continue
            sn = str((loc.get("nameCode") or {}).get("shortName") or "").strip()
            if sn and sn not in locations:
                locations.append(sn)
            if not cc:
                addr = loc.get("address") if isinstance(loc.get("address"), dict) else {}
                raw_cc = str((addr.get("countryCode") or {}).get("codeValue") or "").strip().upper()
                if len(raw_cc) == 2:
                    cc = raw_cc
        loc_str = "; ".join(locations)
        post_date = item.get("postDate") or ""
        ext_job_id = _adp_custom_str(item, "ExternalJobID")
        dept = _adp_custom_str(item, "HomeDepartment")
        sal_summary = _adp_custom_str(item, "SalaryRange")
        sal_type_code, sal_type_label = _adp_custom_code(item, "SalaryType")
        sal_period = _ADP_SALARY_PERIODS.get(sal_type_code.upper()) or _ADP_SALARY_PERIODS.get(sal_type_label.upper()) or ""

        worker_cat = str((item.get("workLevelCode") or {}).get("shortName") or "").strip()
        emp_type = ""
        if worker_cat:
            wc_low = worker_cat.lower()
            for needle, mapped in _ADP_EMP_PATTERNS:
                if needle in wc_low:
                    emp_type = mapped
                    break
            if not emp_type:
                emp_type = worker_cat

        pay = item.get("payGradeRange") if isinstance(item.get("payGradeRange"), dict) else {}
        min_r = pay.get("minimumRate")
        max_r = pay.get("maximumRate")
        min_val = _adp_clean_amount(min_r)
        max_val = _adp_clean_amount(max_r)
        curr = ""
        for r in (min_r, max_r):
            if isinstance(r, dict):
                rc = str(r.get("currencyCode") or "").strip().upper()
                if len(rc) == 3:
                    curr = rc
                    break
        if min_val is not None and max_val is not None and min_val > max_val:
            if min_val > max_val * _ADP_SWAPPED_RATIO:
                min_val = None
                max_val = None
            else:
                min_val, max_val = max_val, min_val

        jq = {"cid": cid, "jobId": item_id, "lang": lang}
        if ccid:
            jq["ccId"] = ccid
        job_url = f"{origin}/mascsr/default/mdf/recruitment/recruitment.html?{urlencode(jq)}"
        work_mode = "remote" if any("remote" in lv.lower() for lv in locations) else ""

        rec: Dict[str, Any] = {
            "job_id": f"adp_{cid}_{item_id}",
            "platform": "adp",
            "company_name": company_name,
            "company_slug": cid,
            "title": title,
            "location": loc_str,
            "is_us": 1 if _is_us_job(loc_str, extra_text=title, country_code=cc) else 0,
            "apply_url": job_url,
            "department": dept,
            "office": "Remote" if work_mode == "remote" else "",
            "employment_type": emp_type,
            "work_mode": work_mode,
            "posted_at": parse_to_iso(post_date),
            "updated_at": parse_to_iso(post_date),
            "raw_timestamp": str(post_date),
            "content": "",
            "extracted_at": now_iso,
            "_detail_id": ext_job_id or item_id,
            "_item_id": item_id,
        }
        if min_val is not None or max_val is not None:
            if min_val is not None:
                rec["salary_min"] = min_val
            if max_val is not None:
                rec["salary_max"] = max_val
            rec["salary_currency"] = curr or None  # no currency: the engine reads it from the job's country
            if sal_period:
                rec["salary_period"] = sal_period
            if sal_summary:
                rec["salary"] = sal_summary
        extracted.append(rec)

    if full_content and extracted and time.monotonic() < deadline:
        detail_sem = asyncio.Semaphore(6)

        async def _enrich(rec: Dict[str, Any]) -> None:
            if time.monotonic() >= deadline:
                return
            did = rec.get("_detail_id") or ""
            iid = rec.get("_item_id") or ""
            if not did:
                return
            dq = {"cid": cid, "lang": lang, "locale": lang}
            if ccid:
                dq["ccId"] = ccid
            d_url = f"{base_api}/{did}?{urlencode(dq)}"
            async with detail_sem:
                d_st, d_data = await http.get_json(d_url, headers=hdrs, max_retries=1)
            if d_st != 200 or not isinstance(d_data, dict):
                return
            if str(d_data.get("itemID") or "").strip() != iid:
                return
            desc = str(d_data.get("requisitionDescription") or "").strip()
            if desc:
                rec["content"] = clean_html(desc)[:25_000]

        await asyncio.gather(*(_enrich(r) for r in extracted[:50]), return_exceptions=True)

    for rec in extracted:
        rec.pop("_detail_id", None)
        rec.pop("_item_id", None)
    return 200, extracted


_ORACLE_PAGE_LIMIT = 200
_ORACLE_RESULT_WINDOW = 10_000
_ORACLE_EXPAND_FULL = "requisitionList.secondaryLocations"
_ORACLE_EXPAND_PLAIN = "requisitionList"
_ORACLE_EXPAND_REFUSED_RE = re.compile(r"parameter expand with value .* is not valid", re.IGNORECASE)
_ORACLE_REFUSED_STATUSES = frozenset(range(400, 500)) - {403, 406, 408, 429}
_ORACLE_WORKPLACE_MAP = {
    "ORA_ON_SITE": "onsite", "ORA_ONSITE": "onsite",
    "ORA_HYBRID": "hybrid", "ORA_REMOTE": "remote", "ORA_FULL_TIME_REMOTE": "remote",
}
_ORACLE_EMP_PATTERNS = (
    ("intern", "INTERN"), ("co-op", "INTERN"), ("temporary", "TEMPORARY"), ("seasonal", "TEMPORARY"),
    ("contractor", "CONTRACT"), ("contract", "CONTRACT"), ("fixed-term", "CONTRACT"), ("fixed term", "CONTRACT"),
    ("part-time", "PART_TIME"), ("part time", "PART_TIME"), ("parttime", "PART_TIME"),
    ("full-time", "FULL_TIME"), ("full time", "FULL_TIME"), ("fulltime", "FULL_TIME"),
    ("regular", "FULL_TIME"), ("permanent", "FULL_TIME"),
)


def _oracle_normalize_target(slug_or_url: str) -> Tuple[str, str]:
    clean = (slug_or_url or "").strip().rstrip("/")
    m_site = re.search(r"site_number=([^&]+)", clean)
    site = m_site.group(1) if m_site else "CX_1"
    if clean.startswith(("http://", "https://")):
        parsed = urlparse(clean)
        if not parsed.netloc:
            return "", site
        m_path = re.search(r"/sites/([^/?#]+)", parsed.path)
        if not m_site and m_path:
            site = m_path.group(1)
        return f"{parsed.scheme}://{parsed.netloc}", site
    if "/" in clean:
        host, _, s = clean.partition("/")
        return f"https://{host}", s or site
    return "", site


def _oracle_is_suspended(status: int, body: str, headers: Dict[str, str]) -> bool:
    if status != 503:
        return False
    marker = headers.get("x-oracle-rats-data", "")
    return "suspension" in marker.casefold() or "Subscription Suspension Outage" in (body or "")


async def extract_oracle_cloud(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract jobs from Oracle Cloud HCM (recruitingCEJobRequisitions) or Taleo fallback."""
    if "taleo.net" in (slug_or_url or "").lower():
        return await extract_taleo(http, slug_or_url, full_content)
    base, site = _oracle_normalize_target(slug_or_url)
    if not base.startswith(("http://", "https://")):
        return 0, []

    host = (urlparse(base).hostname or "").lower()
    company_slug = f"{host}/{site}"
    company_name = host.split(".")[0].replace("-", " ").title() if host else site
    api = f"{base}/hcmRestApi/resources/latest/recruitingCEJobRequisitions"
    hdrs = {"Accept": "application/json"}
    expand_val = _ORACLE_EXPAND_FULL
    now_iso = datetime.now(timezone.utc).isoformat()
    deadline = time.monotonic() + 12.0
    jobs: Dict[str, Dict[str, Any]] = {}
    first_status = 0

    async def _fetch_page(offset: int, facets: Tuple[str, ...] = ()) -> Tuple[int, Optional[Dict[str, Any]]]:
        nonlocal expand_val
        finder = ",".join((f"findReqs;siteNumber={site}", f"limit={_ORACLE_PAGE_LIMIT}", f"offset={offset}", *facets))
        params = {"onlyData": "true", "finder": finder, "expand": expand_val}
        st, body, rh = await http.request_raw("GET", f"{api}?{urlencode(params)}", headers=hdrs, follow_redirects=True)
        if _oracle_is_suspended(st, body, rh):
            return 503, None
        if st in _ORACLE_REFUSED_STATUSES and expand_val == _ORACLE_EXPAND_FULL:
            if _ORACLE_EXPAND_REFUSED_RE.search(body or ""):
                expand_val = _ORACLE_EXPAND_PLAIN
            params["expand"] = _ORACLE_EXPAND_PLAIN
            st, body, rh = await http.request_raw("GET", f"{api}?{urlencode(params)}", headers=hdrs, follow_redirects=True)
            if _oracle_is_suspended(st, body, rh):
                return 503, None
        if st != 200 or not body:
            return st, None
        try:
            data = json.loads(body)
            return 200, data if isinstance(data, dict) else None
        except ValueError:
            return 0, None

    def _absorb(reqs: List[Dict[str, Any]]) -> None:
        for p in reqs:
            if not isinstance(p, dict):
                continue
            jid = str(p.get("Id") or p.get("RequisitionNumber") or "").strip()
            title = str(p.get("Title") or "").strip()
            if not jid or not title or jid in jobs:
                continue
            primary_loc = str(p.get("PrimaryLocation") or "").strip()
            parts = [primary_loc] if primary_loc else []
            known = {primary_loc.casefold()} if primary_loc else set()
            for sl in (p.get("secondaryLocations") or []):
                if isinstance(sl, dict):
                    nm = str(sl.get("Name") or "").strip()
                    if nm and nm.casefold() not in known:
                        known.add(nm.casefold())
                        parts.append(nm)
            loc_str = "; ".join(parts)
            primary_cc = str(p.get("PrimaryLocationCountry") or "").strip().upper()
            wp_code = str(p.get("WorkplaceTypeCode") or "").strip().upper()
            work_mode = _ORACLE_WORKPLACE_MAP.get(wp_code, "")
            dept = ""
            for dk in ("Department", "Organization", "BusinessUnit"):
                dv = str(p.get(dk) or "").strip()
                if dv:
                    dept = dv
                    break
            emp_type = ""
            for ek in ("WorkerType", "JobType", "ContractType", "JobSchedule"):
                ev = str(p.get(ek) or "").strip()
                if ev:
                    ev_low = ev.lower()
                    for needle, mapped in _ORACLE_EMP_PATTERNS:
                        if needle in ev_low:
                            emp_type = mapped
                            break
                    if not emp_type:
                        emp_type = ev
                    if emp_type in ("FULL_TIME", "PART_TIME", "CONTRACT", "INTERN", "TEMPORARY"):
                        break
            raw_date = str(p.get("PostedDate") or p.get("CreatedOn") or "").strip()
            posted_iso = parse_to_iso(raw_date)
            short_desc = str(p.get("ShortDescriptionStr") or "").strip()
            jobs[jid] = {
                "job_id": f"oracle:{company_slug}:{jid}",
                "platform": "oracle",
                "company_name": company_name,
                "company_slug": company_slug,
                "title": title,
                "location": loc_str,
                "is_us": 1 if _is_us_job(loc_str, extra_text=title, country_code=primary_cc) else 0,
                "apply_url": str(p.get("ExternalURL") or f"{base}/hcmUI/CandidateExperience/en/sites/{site}/job/{jid}"),
                "department": dept,
                "office": "Remote" if work_mode == "remote" else primary_loc,
                "employment_type": emp_type,
                "work_mode": work_mode,
                "posted_at": posted_iso,
                "updated_at": posted_iso,
                "raw_timestamp": raw_date,
                "content": clean_html(short_desc)[:25_000] if short_desc else "",
                "extracted_at": now_iso,
                "date_source": "oracle_hcm_api",
                "_oracle_id": jid,
            }

    async def _collect(facets: Tuple[str, ...] = ()) -> None:
        nonlocal first_status
        st, data = await _fetch_page(0, facets=facets)
        if not facets:
            first_status = st
        if st != 200 or not isinstance(data, dict):
            return
        items = data.get("items") or []
        if not items or not isinstance(items[0], dict):
            return
        item0 = items[0]
        batch = item0.get("requisitionList") if isinstance(item0.get("requisitionList"), list) else []
        total = item0.get("TotalJobsCount")
        _absorb(batch)
        if not isinstance(total, int) or total <= len(batch):
            return
        if total > _ORACLE_RESULT_WINDOW and not facets:
            for part in ("30", "31"):
                if time.monotonic() >= deadline:
                    break
                await _collect((f"selectedPostingDatesFacet={part}",))
            return
        page_size = max(len(batch), 1)
        offset = page_size
        while offset < min(total, _ORACLE_RESULT_WINDOW) and time.monotonic() < deadline:
            p_st, p_data = await _fetch_page(offset, facets=facets)
            if p_st != 200 or not isinstance(p_data, dict):
                break
            p_items = p_data.get("items") or []
            p_batch = p_items[0].get("requisitionList") if p_items and isinstance(p_items[0], dict) and isinstance(p_items[0].get("requisitionList"), list) else []
            if not p_batch:
                break
            _absorb(p_batch)
            offset += len(p_batch)

    await _collect()
    if first_status != 200 and not jobs:
        return first_status, []

    extracted = list(jobs.values())
    if full_content and extracted and time.monotonic() < deadline:
        detail_api = f"{base}/hcmRestApi/resources/latest/recruitingCEJobRequisitionDetails"
        detail_sem = asyncio.Semaphore(8)

        async def _enrich(rec: Dict[str, Any]) -> None:
            if time.monotonic() >= deadline:
                return
            oid = rec.get("_oracle_id") or ""
            if not oid:
                return
            d_url = f"{detail_api}?{urlencode({'finder': f'ById;Id={oid}', 'onlyData': 'true'})}"
            async with detail_sem:
                d_st, d_data = await http.get_json(d_url, headers=hdrs, max_retries=1)
            if d_st != 200 or not isinstance(d_data, dict):
                return
            d_items = d_data.get("items")
            if not isinstance(d_items, list) or not d_items or not isinstance(d_items[0], dict):
                return
            detail = d_items[0]
            parts = []
            for sk in ("ExternalDescriptionStr", "ExternalResponsibilitiesStr", "ExternalQualificationsStr"):
                sv = detail.get(sk)
                if isinstance(sv, str):
                    cleaned = clean_html(sv)
                    if cleaned:
                        parts.append(cleaned)
            if not parts and not rec.get("content"):
                for sk in ("CorporateDescriptionStr", "OrganizationDescriptionStr"):
                    sv = detail.get(sk)
                    if isinstance(sv, str):
                        cleaned = clean_html(sv)
                        if cleaned:
                            parts.append(cleaned)
            if parts:
                rec["content"] = "\n\n".join(dict.fromkeys(parts))[:25_000]

        await asyncio.gather(*(_enrich(r) for r in extracted[:50]), return_exceptions=True)

    for rec in extracted:
        rec.pop("_oracle_id", None)
    return 200, extracted


def _ef_domain_from_host(host: str) -> str:
    h = host.lower().strip(".")
    if h.endswith(".eightfold.ai"):
        sub = h.split(".", 1)[0]
        return f"{sub}.com"
    parts = h.split(".")
    if len(parts) >= 2:
        return ".".join(parts[-2:])
    return h


def _ef_work_mode(item: Dict[str, Any]) -> str:
    for k in ("workLocationOption", "work_location_option", "locationFlexibility", "location_flexibility"):
        v = str(item.get(k) or "").strip().lower()
        if not v:
            continue
        if "hybrid" in v:
            return "hybrid"
        if "remote" in v or "telecommute" in v:
            return "remote"
        if "onsite" in v or "on-site" in v or "office" in v:
            return "onsite"
    return ""


async def extract_eightfold(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract jobs from Eightfold AI (/api/pcsx/search primary, /api/apply/v2/jobs SmartApply fallback)."""
    raw = (slug_or_url or "").strip().rstrip("/")
    host = urlparse(raw).netloc if raw.startswith(("http://", "https://")) else raw
    if not host:
        return 0, []
    base_url = f"https://{host}"
    domain_param = _ef_domain_from_host(host)
    company_name = domain_param.split(".", 1)[0].replace("-", " ").title()
    hdrs = {"Accept": "application/json, text/plain, */*"}
    now_iso = datetime.now(timezone.utc).isoformat()
    deadline = time.monotonic() + 12.0
    max_pages = 50
    page_size = 10

    use_smartapply = False
    first_st, first_body, _ = await http.request_raw(
        "GET",
        f"{base_url}/api/pcsx/search?{urlencode({'domain': domain_param, 'query': '', 'location': '', 'start': 0, 'sort_by': 'timestamp'})}",
        headers=hdrs,
    )
    if first_st == 404 and "Group ID not found" in (first_body or ""):
        return 404, []
    first_payload: Dict[str, Any] = {}
    if first_st == 403:
        use_smartapply = True
    elif first_st == 200 and first_body:
        try:
            parsed = json.loads(first_body)
            if isinstance(parsed, dict):
                first_payload = parsed.get("data") if isinstance(parsed.get("data"), dict) else parsed
        except ValueError:
            use_smartapply = True
    elif first_st != 200:
        return first_st, []

    if use_smartapply:
        sa_st, sa_body, _ = await http.request_raw(
            "GET",
            f"{base_url}/api/apply/v2/jobs?{urlencode({'domain': domain_param, 'query': '', 'location': '', 'start': 0, 'sort_by': 'timestamp'})}",
            headers=hdrs,
        )
        if sa_st != 200 or not sa_body:
            return sa_st, []
        try:
            sa_parsed = json.loads(sa_body)
            first_payload = sa_parsed if isinstance(sa_parsed, dict) else {}
        except ValueError:
            return 0, []

    seen_ids = set()
    extracted: List[Dict[str, Any]] = []

    def _absorb(positions: List[Dict[str, Any]]) -> None:
        for p in positions:
            if not isinstance(p, dict):
                continue
            pos_id = str(p.get("id") or "").strip()
            jid = str(p.get("displayJobId") or p.get("display_job_id") or pos_id or p.get("atsJobId") or p.get("ats_job_id") or "").strip()
            title = str(p.get("name") or p.get("posting_name") or p.get("title") or "").strip()
            if not jid or not title or jid in seen_ids:
                continue
            seen_ids.add(jid)
            locs_raw = p.get("locations")
            if isinstance(locs_raw, list):
                loc = "; ".join(str(x).strip() for x in locs_raw if x and str(x).strip())
            else:
                loc = str(p.get("location") or "").strip()
            raw_ts = p.get("postedTs") or p.get("creationTs") or p.get("t_create") or p.get("t_update") or p.get("posted_ts") or ""
            posted_iso = parse_to_iso(raw_ts)
            canonical = str(p.get("canonicalPositionUrl") or p.get("canonical_position_url") or p.get("positionUrl") or p.get("position_url") or "").strip()
            if canonical.startswith("/"):
                apply_url = f"{base_url}{canonical}"
            elif canonical:
                apply_url = canonical
            else:
                apply_url = f"{base_url}/careers/job/{pos_id or jid}"
            dept_raw = p.get("department")
            if isinstance(dept_raw, dict):
                dept = str(dept_raw.get("name") or dept_raw.get("label") or "").strip()
            elif isinstance(dept_raw, list):
                dept = ", ".join(str(x).strip() for x in dept_raw if x)
            else:
                dept = str(dept_raw or "").strip()
            work_mode = _ef_work_mode(p)
            desc = str(p.get("job_description") or p.get("jobDescription") or "").strip()
            extracted.append({
                "job_id": f"eightfold:{host}:{jid}",
                "platform": "eightfold",
                "company_name": company_name,
                "company_slug": host,
                "title": title,
                "location": loc,
                "is_us": 1 if _is_us_job(loc, extra_text=title) else 0,
                "apply_url": apply_url,
                "department": dept,
                "office": "Remote" if work_mode == "remote" else loc,
                "employment_type": str(p.get("employmentType") or p.get("type") or "").strip(),
                "work_mode": work_mode,
                "posted_at": posted_iso,
                "updated_at": posted_iso,
                "raw_timestamp": str(raw_ts),
                "content": clean_html(desc)[:25_000] if desc else "",
                "extracted_at": now_iso,
                "date_source": "eightfold_api",
                "_pos_id": pos_id,
            })

    first_positions = first_payload.get("positions") or []
    _absorb(first_positions)
    total = int(first_payload.get("count") or 0)
    endpoint = "/api/apply/v2/jobs" if use_smartapply else "/api/pcsx/search"
    step = len(first_positions) if first_positions else page_size
    if total > len(first_positions) and step > 0:
        offsets = list(range(step, min(total, max_pages * step), step))
        sem = asyncio.Semaphore(8)

        async def _get_page(start_off: int) -> List[Dict[str, Any]]:
            if time.monotonic() >= deadline:
                return []
            q = {"domain": domain_param, "query": "", "location": "", "start": start_off, "sort_by": "timestamp"}
            async with sem:
                st, data = await http.get_json(f"{base_url}{endpoint}?{urlencode(q)}", headers=hdrs, max_retries=1)
            if st != 200 or not isinstance(data, dict):
                return []
            inner = data if use_smartapply else (data.get("data") if isinstance(data.get("data"), dict) else data)
            return inner.get("positions") or []

        for page_pos in await asyncio.gather(*(_get_page(o) for o in offsets), return_exceptions=True):
            if isinstance(page_pos, list):
                _absorb(page_pos)

    if full_content and not use_smartapply and extracted and time.monotonic() < deadline:
        detail_sem = asyncio.Semaphore(8)
        blocked = False

        async def _enrich(rec: Dict[str, Any]) -> None:
            nonlocal blocked
            if blocked or rec.get("content") or time.monotonic() >= deadline:
                return
            pid = rec.get("_pos_id") or ""
            if not pid:
                return
            d_url = f"{base_url}/api/pcsx/position_details?{urlencode({'position_id': pid, 'domain': domain_param, 'hl': 'en'})}"
            async with detail_sem:
                if blocked:
                    return
                d_st, d_body, _ = await http.request_raw("GET", d_url, headers={"Accept": "application/json"})
            if d_st in (403, 405):
                blocked = True
                return
            if d_st != 200 or not d_body:
                return
            try:
                d_json = json.loads(d_body)
                desc_html = (d_json.get("data") or {}).get("jobDescription") if isinstance(d_json, dict) else ""
                if isinstance(desc_html, str) and desc_html.strip():
                    rec["content"] = clean_html(desc_html)[:25_000]
            except ValueError:
                pass

        await asyncio.gather(*(_enrich(r) for r in extracted[:50]), return_exceptions=True)

    for rec in extracted:
        rec.pop("_pos_id", None)
    return 200, extracted


_PHENOM_PAGE_SIZE = 100
_PHENOM_RESULT_WINDOW = 9_900
_PHENOM_MAX_REFUSALS = 5
_PHENOM_CSRF_RE = re.compile(r'"csrfToken"\s*:\s*"([^"]+)"')
_PHENOM_SITE_PATH_RE = re.compile(r"^/([a-z]{2,6})/([a-z]{2})(?:/|$)")
_PHENOM_BASE_URL_RE = re.compile(r'"baseUrl"\s*:\s*"(https?://[^"]+)"')
_PHENOM_PARTITION_FIELDS = ("category", "state", "country", "city")
_PHENOM_UA = "Mozilla/5.0 (compatible; ats-scrapers/1.0)"
_PHENOM_EMP_PATTERNS = (
    ("intern", "INTERN"), ("trainee", "INTERN"), ("co-op", "INTERN"),
    ("contract", "CONTRACT"), ("contractor", "CONTRACT"), ("freelance", "CONTRACT"),
    ("fixed-term", "CONTRACT"), ("fixed term", "CONTRACT"),
    ("temporary", "TEMPORARY"), ("seasonal", "TEMPORARY"), ("casual", "TEMPORARY"),
    ("part time", "PART_TIME"), ("part-time", "PART_TIME"), ("parttime", "PART_TIME"),
    ("full time", "FULL_TIME"), ("full-time", "FULL_TIME"), ("fulltime", "FULL_TIME"),
    ("regular", "FULL_TIME"), ("permanent", "FULL_TIME"),
)


def _phenom_extract_jobs(payload: Any) -> List[Dict[str, Any]]:
    if not isinstance(payload, dict):
        return []
    rs = payload.get("refineSearch")
    if isinstance(rs, dict):
        data = rs.get("data")
        if isinstance(data, dict) and isinstance(data.get("jobs"), list):
            return data["jobs"]
        if isinstance(rs.get("jobs"), list):
            return rs["jobs"]
        if isinstance(rs.get("hits"), list):
            return rs["hits"]
    if isinstance(payload.get("jobs"), list):
        return payload["jobs"]
    return []


def _phenom_extract_total(payload: Any) -> Optional[int]:
    if not isinstance(payload, dict):
        return None
    rs = payload.get("refineSearch")
    if not isinstance(rs, dict):
        return None
    for path in (("totalHits",), ("data", "totalHits"), ("hitsCount",)):
        val: Any = rs
        for k in path:
            val = val.get(k) if isinstance(val, dict) else None
            if val is None:
                break
        if isinstance(val, int):
            return val
    return None


def _phenom_partition(payload: Dict[str, Any], selected: Dict[str, List[str]], total: int) -> Optional[Tuple[str, List[str]]]:
    rs = payload.get("refineSearch")
    data = rs.get("data") if isinstance(rs, dict) else None
    aggs = data.get("aggregations") if isinstance(data, dict) else None
    counts: Dict[str, Dict[str, Any]] = {}
    for agg in aggs if isinstance(aggs, list) else []:
        if isinstance(agg, dict) and isinstance(agg.get("value"), dict):
            counts[str(agg.get("field"))] = agg["value"]
    for field in _PHENOM_PARTITION_FIELDS:
        vals = counts.get(field) or {}
        if field in selected or len(vals) < 2:
            continue
        if sum(n for n in vals.values() if isinstance(n, int)) >= total:
            return field, list(vals)
    return None


async def extract_phenom(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract jobs from Phenom People career sites via CSRF-seeded POST /widgets refineSearch, with JSON-LD fallback."""
    raw = (slug_or_url or "").strip().rstrip("/")
    if not raw:
        return 0, []
    url = raw if raw.startswith(("http://", "https://")) else f"https://{raw}/global/en/search-results"
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if not host:
        return 0, []
    base_url = f"{parsed.scheme}://{parsed.netloc}"
    m_path = _PHENOM_SITE_PATH_RE.match(parsed.path or "")
    country = m_path.group(1) if m_path else "us"
    lang = m_path.group(2) if m_path else "en"
    locale = f"{lang}_{country}"
    search_url = f"{base_url}/{country}/{lang}/search-results"
    company_name = host.split(".")[0].replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    deadline = time.monotonic() + 12.0

    seed_hdrs = {"User-Agent": _PHENOM_UA, "Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Accept-Language": "en-US,en;q=0.9"}
    st, html_text, _, cookies = await http.get_with_cookies(search_url, headers=seed_hdrs)
    if (st != 200 or not html_text) and not m_path:
        country, lang, locale = "global", "en", "en_global"
        search_url = f"{base_url}/{country}/{lang}/search-results"
        st, html_text, _, cookies = await http.get_with_cookies(search_url, headers=seed_hdrs)
    if st != 200 or not html_text:
        return st, []

    # Check if site announces a canonical /{country}/{lang} path
    site_path = f"/{country}/{lang}"
    for cand in _PHENOM_BASE_URL_RE.findall(html_text):
        cp = urlparse(cand)
        cm = _PHENOM_SITE_PATH_RE.match(cp.path or "")
        if (cp.hostname or "").lower() == host and cm:
            country, lang = cm.group(1), cm.group(2)
            locale = f"{lang}_{country}"
            site_path = f"/{country}/{lang}"
            break

    csrf = next((v for k, v in cookies.items() if "csrf" in k.lower()), "")
    if not csrf:
        cm = _PHENOM_CSRF_RE.search(html_text)
        csrf = cm.group(1) if cm else ""

    widget_hdrs = {
        "Content-Type": "application/json",
        "Accept": "*/*",
        "Origin": base_url,
        "Referer": search_url,
        "User-Agent": _PHENOM_UA,
    }
    if csrf:
        widget_hdrs["x-csrf-token"] = csrf
    if cookies:
        widget_hdrs["Cookie"] = "; ".join(f"{k}={v}" for k, v in cookies.items())

    jobs: Dict[str, Dict[str, Any]] = {}
    teasers: Dict[str, str] = {}
    sem = asyncio.Semaphore(6)

    def _absorb(items: List[Dict[str, Any]]) -> None:
        for it in items:
            if not isinstance(it, dict):
                continue
            jid = str(it.get("jobId") or it.get("id") or "").strip()
            title = str(it.get("title") or it.get("jobTitle") or "").strip()
            if not jid or not title or jid in jobs:
                continue
            j_url = it.get("jobUrl") or it.get("url")
            if isinstance(j_url, str) and j_url.strip():
                j_url = j_url.strip()
                if not j_url.startswith(("http://", "https://")):
                    j_url = f"{base_url}{j_url if j_url.startswith('/') else '/' + j_url}"
            else:
                j_url = f"{base_url}{site_path}/job/{jid}"
            parts = [str(it.get(k) or "").strip() for k in ("city", "state", "country") if str(it.get(k) or "").strip()]
            loc = ", ".join(parts) if parts else str(it.get("location") or it.get("cityState") or it.get("cityStateCountry") or "").strip()
            work_mode = ""
            for src in (it.get("remoteType"), it.get("jobType"), it.get("locationType")):
                if isinstance(src, str) and src.strip():
                    ns = src.strip().lower()
                    if "hybrid" in ns:
                        work_mode = "hybrid"
                        break
                    if "remote" in ns or "wfh" in ns or "work from home" in ns:
                        work_mode = "remote"
                        break
                    if ns in ("onsite", "on-site", "in-office", "in office", "office"):
                        work_mode = "onsite"
            raw_emp = str(it.get("jobType") or "").strip()
            emp_type = ""
            if raw_emp:
                ne = raw_emp.lower()
                for needle, mapped in _PHENOM_EMP_PATTERNS:
                    if needle in ne:
                        emp_type = mapped
                        break
                if not emp_type:
                    emp_type = raw_emp
            desc = clean_html(str(it.get("description") or "")) if it.get("description") else ""
            if not desc and it.get("descriptionTeaser"):
                teasers[jid] = clean_html(str(it["descriptionTeaser"]))[:25_000]
            raw_ts = str(it.get("postedDate") or it.get("dateCreated") or it.get("createdAt") or "").strip()
            posted_iso = parse_to_iso(raw_ts)
            jobs[jid] = {
                "job_id": f"phenom:{host}:{jid}",
                "platform": "phenom",
                "company_name": company_name,
                "company_slug": host,
                "title": title,
                "location": loc,
                "is_us": 1 if _is_us_job(loc, extra_text=title) else 0,
                "apply_url": j_url,
                "department": str(it.get("department") or it.get("category") or "").strip(),
                "office": "Remote" if work_mode == "remote" else loc,
                "employment_type": emp_type,
                "work_mode": work_mode,
                "posted_at": posted_iso,
                "updated_at": posted_iso,
                "raw_timestamp": raw_ts,
                "content": desc[:25_000] if desc else "",
                "extracted_at": now_iso,
                "date_source": "phenom_widgets",
                "_phenom_id": jid,
            }

    async def _search(start: int, selected: Dict[str, List[str]]) -> Optional[Dict[str, Any]]:
        if time.monotonic() >= deadline:
            return None
        payload = {
            "lang": locale, "deviceType": "desktop", "country": country,
            "pageName": "search-results", "ddoKey": "refineSearch",
            "sortBy": "", "subsearch": "", "from": start,
            "jobs": True, "counts": True,
            "all_fields": ["category", "jobFamilies", "country", "state", "city", "experienceLevel"],
            "size": _PHENOM_PAGE_SIZE, "clearAll": False, "jdsource": "facets",
            "isSliderEnable": False, "pageId": "page20", "siteType": "external",
            "keywords": "", "global": True, "selected_fields": selected, "locationData": {},
        }
        async with sem:
            w_st, w_data = await http.post_json(f"{base_url}/widgets", payload, headers=widget_hdrs, max_retries=1)
        return w_data if w_st == 200 and isinstance(w_data, dict) else None

    async def _collect(selected: Dict[str, List[str]], depth: int = 0) -> None:
        first = await _search(0, selected)
        if not first:
            return
        first_jobs = _phenom_extract_jobs(first)
        _absorb(first_jobs)
        total = _phenom_extract_total(first)
        if not total or total <= len(first_jobs):
            return
        if total > _PHENOM_RESULT_WINDOW and depth < 2:
            split = _phenom_partition(first, selected, total)
            if split is not None:
                field, values = split
                await asyncio.gather(*(_collect({**selected, field: [v]}, depth + 1) for v in values[:25]), return_exceptions=True)
                return
        offsets = list(range(len(first_jobs), min(total, _PHENOM_RESULT_WINDOW, 2000), _PHENOM_PAGE_SIZE))
        for p in await asyncio.gather(*(_search(o, selected) for o in offsets), return_exceptions=True):
            if isinstance(p, dict):
                _absorb(_phenom_extract_jobs(p))

    await _collect({})

    # Fallback to JSON-LD embedded in search-results HTML if /widgets returned nothing
    if not jobs:
        for jld in extract_jsonld_job_postings(html_text):
            title = str(jld.get("title") or "").strip()
            if not title:
                continue
            loc = ""
            jl = jld.get("jobLocation")
            if isinstance(jl, dict):
                addr = jl.get("address") or {}
                loc = ", ".join(str(addr.get(k) or "") for k in ("addressLocality", "addressRegion", "addressCountry") if addr.get(k))
            raw_ts = str(jld.get("datePosted") or "")
            posted_iso = parse_to_iso(raw_ts)
            job_url = str(jld.get("url") or url)
            jid = str(hash(job_url) & 0xffffffff)
            jobs[jid] = {
                "job_id": f"phenom:{host}:{jid}",
                "platform": "phenom",
                "company_name": company_name,
                "company_slug": host,
                "title": title,
                "location": loc,
                "is_us": 1 if _is_us_job(loc, extra_text=title) else 0,
                "apply_url": job_url,
                "department": "",
                "office": loc,
                "employment_type": str(jld.get("employmentType") or ""),
                "work_mode": "",
                "posted_at": posted_iso,
                "updated_at": posted_iso,
                "raw_timestamp": raw_ts,
                "content": clean_html(str(jld.get("description") or ""))[:25_000],
                "extracted_at": now_iso,
                "date_source": "phenom_jsonld",
                "_phenom_id": "",
            }
        return 200, list(jobs.values())

    extracted = list(jobs.values())
    if full_content and extracted and time.monotonic() < deadline:
        detail_sem = asyncio.Semaphore(8)
        refusals = 0

        async def _enrich(rec: Dict[str, Any]) -> None:
            nonlocal refusals
            if rec.get("content"):
                return
            jid = rec.get("_phenom_id") or ""
            if jid and refusals < _PHENOM_MAX_REFUSALS and time.monotonic() < deadline:
                d_payload = {
                    "lang": locale, "deviceType": "desktop", "country": country,
                    "pageName": "job", "ddoKey": "jobDetail", "jobId": jid,
                }
                d_hdrs = {**widget_hdrs, "Referer": rec.get("apply_url") or search_url}
                async with detail_sem:
                    if refusals < _PHENOM_MAX_REFUSALS:
                        d_st, d_data = await http.post_json(f"{base_url}/widgets", d_payload, headers=d_hdrs, max_retries=0)
                    else:
                        d_st, d_data = 0, None
                desc = ""
                if d_st == 200 and isinstance(d_data, dict):
                    jd = d_data.get("jobDetail")
                    posting = ((jd.get("data") or {}).get("job")) if isinstance(jd, dict) else None
                    if isinstance(posting, dict) and str(posting.get("jobId") or "") == jid:
                        desc = clean_html(str(posting.get("description") or ""))[:25_000]
                if desc:
                    refusals = 0
                    rec["content"] = desc
                    return
                if jid:
                    refusals += 1
            if teasers.get(jid):
                rec["content"] = teasers[jid]

        await asyncio.gather(*(_enrich(r) for r in extracted[:50]), return_exceptions=True)

    for rec in extracted:
        if not rec.get("content") and teasers.get(rec.get("_phenom_id") or ""):
            rec["content"] = teasers[rec["_phenom_id"]]
        rec.pop("_phenom_id", None)
    return 200, extracted


_CSOD_PAGE_SIZE = 25
_CSOD_MAX_PAGES = 40
_CSOD_TOKEN_RE = re.compile(r'csod\.context\.token\s*=\s*[\'"]([^\'"]+)[\'"]')
_CSOD_TOKEN_FALLBACK_RE = re.compile(r'"token"\s*:\s*"([^"]+)"')
_CSOD_API_HOST_RE = re.compile(r'(https?://[a-z0-9-]+\.api\.csod\.com)')
_CSOD_UNAVAILABLE_RE = re.compile(r'id="upgrade_title"')
_CSOD_CULTURE_ID_RE = re.compile(r'"cultureID"\s*:\s*"?(\d{1,5})"?')
_CSOD_CULTURE_NAME_RE = re.compile(r'"cultureName"\s*:\s*"([A-Za-z]{2,3}(?:-[A-Za-z0-9]{2,8}){0,3})"')
_CSOD_NUMERIC_DATE_RE = re.compile(r"^\D*(\d{1,4})\D+(\d{1,2})\D+(\d{1,4})\D*$")
_CSOD_MONTH_FIRST = frozenset({"en-us", "ca-es"})
_CSOD_PLACEHOLDER_JDS = frozenset({
    "please upload the job description", "please upload a job description",
    "please add the job description", "no description available",
    "to be confirmed", "tbc", "used for itt applications", "n/a", "tba", "see job description",
})


def _csod_title_unfilled(item: Dict[str, Any]) -> bool:
    t = item.get("displayJobTitle")
    if not isinstance(t, str):
        return True
    t = t.strip()
    return not t or t.casefold() == "null" or t.startswith(("<", "&lt;"))


def _csod_iso_dates(items: List[Dict[str, Any]], culture_name: str) -> List[Dict[str, Any]]:
    matches = [
        _CSOD_NUMERIC_DATE_RE.match(v) if isinstance(v := it.get("postingEffectiveDate"), str) else None
        for it in items
    ]
    yr_last = [(int(m.group(1)), int(m.group(2))) for m in matches if m is not None and len(m.group(3)) == 4]
    day_seen = any(a > 12 for a, _ in yr_last)
    mon_seen = any(b > 12 for _, b in yr_last)
    day_first = day_seen if day_seen != mon_seen else (culture_name.casefold() not in _CSOD_MONTH_FIRST)
    max_yr = datetime.now(timezone.utc).year + 1
    out: List[Dict[str, Any]] = []
    for it, m in zip(items, matches):
        if m is None:
            out.append(it)
            continue
        a, b, c = m.groups()
        if len(a) == 4:
            yr, mo, dy = int(a), int(b), int(c)
        elif len(c) == 4:
            yr = int(c)
            dy, mo = (int(a), int(b)) if day_first else (int(b), int(a))
        else:
            out.append({**it, "postingEffectiveDate": ""})
            continue
        iso = ""
        if 1990 <= yr <= max_yr:
            try:
                iso = f"{yr:04d}-{mo:02d}-{dy:02d}T00:00:00+00:00" if (1 <= mo <= 12 and 1 <= dy <= 31) else ""
                datetime(yr, mo, dy, tzinfo=timezone.utc)
            except ValueError:
                iso = ""
        out.append({**it, "postingEffectiveDate": iso})
    return out


async def extract_cornerstone(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract jobs from Cornerstone OnDemand via csod.context.token JWT + POST /rec-job-search/external/jobs."""
    raw = (slug_or_url or "").strip()
    if not raw:
        return 0, []
    site_id = 1
    if raw.startswith(("http://", "https://")):
        career_url = raw
        m_c = re.search(r"[?&]c=([^&#]+)", raw)
        slug = m_c.group(1) if m_c else ((urlparse(raw).hostname or "").split(".")[0] or raw)
        m_sid = re.search(r"/careersite/(\d+)/", raw)
        if m_sid:
            site_id = int(m_sid.group(1))
    else:
        slug = raw.strip("/")
        career_url = f"https://{slug}.csod.com/ux/ats/careersite/{site_id}/home?c={slug}"

    career_origin = f"https://{urlparse(career_url).hostname}"
    st, html_text, _ = await http.request_raw("GET", career_url, headers={"Accept": "text/html"})
    if st != 200 or not html_text:
        return st, []

    m_tok = _CSOD_TOKEN_RE.search(html_text) or _CSOD_TOKEN_FALLBACK_RE.search(html_text)
    if not m_tok:
        if _CSOD_UNAVAILABLE_RE.search(html_text):
            return 404, []
        return 0, []
    token = m_tok.group(1)
    m_host = _CSOD_API_HOST_RE.search(html_text)
    api_host = m_host.group(1) if m_host else "https://na.api.csod.com"
    m_cid = _CSOD_CULTURE_ID_RE.search(html_text)
    m_cname = _CSOD_CULTURE_NAME_RE.search(html_text)
    culture = (int(m_cid.group(1)), m_cname.group(1)) if (m_cid and m_cname) else (1, "en-US")

    api_hdrs = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "Origin": career_origin,
        "Referer": career_origin + "/",
    }
    search_url = f"{api_host}/rec-job-search/external/jobs"
    sem = asyncio.Semaphore(4)
    deadline = time.monotonic() + 12.0

    async def _search_page(cult: Tuple[int, str], page: int) -> Tuple[int, Optional[Dict[str, Any]]]:
        if time.monotonic() >= deadline:
            return 0, None
        body = {
            "careerSiteId": site_id, "careerSitePageId": site_id,
            "pageNumber": page, "pageSize": _CSOD_PAGE_SIZE,
            "cultureId": cult[0], "cultureName": cult[1],
        }
        async with sem:
            return await http.post_json(search_url, body, headers=api_hdrs, max_retries=1)

    async def _list_culture(cult: Tuple[int, str]) -> Tuple[int, List[Dict[str, Any]]]:
        p_st, first = await _search_page(cult, 1)
        if p_st != 200 or not isinstance(first, dict):
            return p_st, []
        data = first.get("data") if isinstance(first.get("data"), dict) else {}
        total = int(data.get("totalCount") or 0)
        items = list(data.get("requisitions") or [])
        if total > len(items):
            last_page = min(_CSOD_MAX_PAGES, (total + _CSOD_PAGE_SIZE - 1) // _CSOD_PAGE_SIZE)
            results = await asyncio.gather(*(_search_page(cult, p) for p in range(2, last_page + 1)), return_exceptions=True)
            for res in results:
                if isinstance(res, tuple) and res[0] == 200 and isinstance(res[1], dict):
                    items.extend(((res[1].get("data") or {}).get("requisitions")) or [])
        return 200, _csod_iso_dates([x for x in items if isinstance(x, dict)], cult[1])

    list_st, items = await _list_culture(culture)
    if list_st != 200:
        return list_st, []

    if culture != (1, "en-US") and any(_csod_title_unfilled(it) for it in items):
        en_st, en_items = await _list_culture((1, "en-US"))
        if en_st == 200 and en_items:
            en_by_id = {str(it.get("requisitionId")): it for it in en_items if not _csod_title_unfilled(it)}
            items = [
                en_by_id.get(str(it.get("requisitionId")), it) if _csod_title_unfilled(it) else it
                for it in items
            ]

    company_name = slug.replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    seen_ids = set()
    extracted: List[Dict[str, Any]] = []

    for it in items:
        rid = str(it.get("requisitionId") or "").strip()
        if not rid or rid in seen_ids:
            continue
        seen_ids.add(rid)
        title = str(it.get("displayJobTitle") or "").strip() or "Untitled"
        locs_raw = it.get("locations")
        loc_parts: List[str] = []
        if isinstance(locs_raw, list):
            for lv in locs_raw:
                if isinstance(lv, str) and lv.strip():
                    loc_parts.append(lv.strip())
                elif isinstance(lv, dict):
                    seg = [str(lv.get(k) or "").strip() for k in ("city", "state", "country") if str(lv.get(k) or "").strip()]
                    if seg:
                        loc_parts.append(", ".join(seg))
                    elif str(lv.get("name") or lv.get("displayName") or "").strip():
                        loc_parts.append(str(lv.get("name") or lv.get("displayName")).strip())
        loc_str = "; ".join(dict.fromkeys(loc_parts))
        raw_desc = str(it.get("externalDescription") or "").strip()
        desc = clean_html(raw_desc)[:25_000] if raw_desc else ""
        if desc and desc.lower() in _CSOD_PLACEHOLDER_JDS:
            desc = ""
        raw_dt = str(it.get("postingEffectiveDate") or "").strip()
        posted_iso = parse_to_iso(raw_dt)
        dept = str(it.get("department") or it.get("category") or "").strip()
        emp = str(it.get("schedule") or it.get("jobType") or "").strip()
        extracted.append({
            "job_id": f"cornerstone:{slug}:{rid}",
            "platform": "cornerstone",
            "company_name": company_name,
            "company_slug": slug,
            "title": title,
            "location": loc_str,
            "is_us": 1 if _is_us_job(loc_str, extra_text=title) else 0,
            "apply_url": f"{career_origin}/ux/ats/careersite/{site_id}/home/requisition/{rid}?c={slug}",
            "department": dept,
            "office": loc_str,
            "employment_type": emp,
            "posted_at": posted_iso,
            "updated_at": posted_iso,
            "raw_timestamp": raw_dt,
            "content": desc,
            "extracted_at": now_iso,
            "date_source": "cornerstone_api",
        })

    return 200, extracted


PLATFORM_HANDLERS = {
    # Tier 1 & 2 Modern ATS
    "adp": extract_adp,
    "cornerstone": extract_cornerstone,
    "greenhouse": extract_greenhouse,
    "lever": extract_lever,
    "ashby": extract_ashby,
    "smartrecruiters": extract_smartrecruiters,
    "workable": extract_workable,
    "recruitee": extract_recruitee,
    "breezy": extract_breezy,
    "rippling": extract_rippling,
    "bamboohr": extract_bamboohr,
    "pinpoint": extract_pinpoint,
    "workday": extract_workday,
    # High-Volume & Enterprise ATS
    "gem": extract_gem,
    "dover": extract_dover,
    "jobvite": extract_jobvite,
    "jazzhr": extract_jazzhr,
    "trakstar": extract_trakstar,
    "fountain": extract_fountain,
    "avature": extract_avature,
    "icims": extract_icims,
    "taleo": extract_taleo,
    "oracle": extract_oracle_cloud,
    "oracletaleo": extract_taleo,
    "oraclecloud": extract_oracle_cloud,
    "eightfold": extract_eightfold,
    "phenom": extract_phenom,
    "paycom": extract_paycom,
    "paylocity": extract_paylocity,
    "dayforce": extract_dayforce,
    "ukg": extract_ukg,
    "successfactors": extract_successfactors,
    "sapsuccessfactor": extract_successfactors,
    "sapsuccessfactors": extract_successfactors,
}

# Modular ATS adapters (Wave 0 + Wave 1: 14 additional platforms)
try:
    from scrapers.ats_adapters import (
        ADAPTER_HANDLERS as _ADAPTER_HANDLERS,
        SINGLE_SOURCE_PLATFORMS as _SINGLE_SOURCE_PLATFORMS,
        URL_ROUTED_PLATFORMS as _URL_ROUTED_PLATFORMS,
    )
    PLATFORM_HANDLERS.update(_ADAPTER_HANDLERS)
except ImportError:
    _SINGLE_SOURCE_PLATFORMS = frozenset()
    _URL_ROUTED_PLATFORMS = frozenset()


COMMON_TECH_SKILLS = [
    (re.compile(r"\bpython\b", re.I), "Python"),
    (re.compile(r"\bjava\b", re.I), "Java"),
    (re.compile(r"\bgolang\b|\bgo\b", re.I), "Go"),
    (re.compile(r"\brust\b", re.I), "Rust"),
    (re.compile(r"\bc\+\+\b", re.I), "C++"),
    (re.compile(r"\bc#\b|\b\.net\b", re.I), ".NET/C#"),
    (re.compile(r"\breact\b", re.I), "React"),
    (re.compile(r"\bnode\.?js\b", re.I), "Node.js"),
    (re.compile(r"\btypescript\b", re.I), "TypeScript"),
    (re.compile(r"\bjavascript\b", re.I), "JavaScript"),
    (re.compile(r"\bangular\b", re.I), "Angular"),
    (re.compile(r"\bvue\.?js\b", re.I), "Vue.js"),
    (re.compile(r"\bnext\.?js\b", re.I), "Next.js"),
    (re.compile(r"\bswift\b", re.I), "Swift"),
    (re.compile(r"\bkotlin\b", re.I), "Kotlin"),
    (re.compile(r"\baws\b", re.I), "AWS"),
    (re.compile(r"\bazure\b", re.I), "Azure"),
    (re.compile(r"\bgcp\b", re.I), "GCP"),
    (re.compile(r"\bdocker\b", re.I), "Docker"),
    (re.compile(r"\bkubernetes\b|\bk8s\b", re.I), "Kubernetes"),
    (re.compile(r"\bterraform\b", re.I), "Terraform"),
    (re.compile(r"\blinux\b", re.I), "Linux"),
    (re.compile(r"\bsql\b", re.I), "SQL"),
    (re.compile(r"\bpostgresql\b|\bpostgres\b", re.I), "PostgreSQL"),
    (re.compile(r"\bsnowflake\b", re.I), "Snowflake"),
    (re.compile(r"\bdatabricks\b", re.I), "Databricks"),
    (re.compile(r"\bspark\b", re.I), "Apache Spark"),
    (re.compile(r"\bkafka\b", re.I), "Kafka"),
    (re.compile(r"\bsalesforce\b", re.I), "Salesforce"),
    (re.compile(r"\bworkday\b", re.I), "Workday"),
    (re.compile(r"\bservicenow\b", re.I), "ServiceNow"),
    (re.compile(r"\bsap\b", re.I), "SAP"),
    (re.compile(r"\bmachine learning\b|\bdeep learning\b|\bai/ml\b", re.I), "Machine Learning"),
    (re.compile(r"\bllm\b|\bgenai\b|\bgenerative ai\b", re.I), "Generative AI"),
    (re.compile(r"\bdata engineer\b", re.I), "Data Engineering"),
    (re.compile(r"\bdevops\b", re.I), "DevOps"),
    (re.compile(r"\bsre\b", re.I), "SRE"),
    (re.compile(r"\bsecurity\b|\bcybersecurity\b", re.I), "Cybersecurity"),
]


def extract_title_skills(title: str) -> List[str]:
    """Fast regex-based skill extraction from job title when JD body is brief."""
    if not title:
        return []
    found = []
    for pat, name in COMMON_TECH_SKILLS:
        if pat.search(title):
            found.append(name)
    return found


def _is_empty_field(val: Any) -> bool:
    """Checks for None, NaN floats, or blank/null sentinel strings."""
    if val is None:
        return True
    if isinstance(val, float):
        import math
        if math.isnan(val):
            return True
    s = str(val).strip()
    return s == "" or s.lower() in ("nan", "none", "null")


async def fetch_jd_content_on_demand(
    http: AsyncHTTPClient, platform: str, url: str, company_slug: str = ""
) -> Tuple[str, Dict[str, Any]]:
    """
    On-demand live JD fetcher for ATS boards whose list endpoints omit full descriptions
    (e.g. Workable, UKG, Paycom, ADP, Ashby, or when full_content was skipped).
    Returns (raw_jd_text, extra_meta_dict).
    """
    if not url or not url.startswith("http"):
        return "", {}
    meta: Dict[str, Any] = {}
    def _norm_unit(raw_u: Any) -> str:
        u = str(raw_u or "").lower().strip()
        return {"hourly": "hour", "hour": "hour", "annually": "year", "annual": "year", "yearly": "year", "year": "year",
                "monthly": "month", "month": "month", "weekly": "week", "week": "week", "daily": "day", "day": "day"}.get(u, "")
    try:
        if "greenhouse.io" in url:
            m = re.search(r"greenhouse\.io/([^/]+)/jobs/(\d+)", url)
            if m:
                api = f"https://boards-api.greenhouse.io/v1/boards/{m.group(1)}/jobs/{m.group(2)}?content=true"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    if data.get("education"):
                        meta["education"] = data.get("education")
                    ts = parse_to_iso(data.get("first_published") or data.get("updated_at") or "")
                    if ts:
                        meta["posted_at"] = ts
                    c = data.get("content") or ""
                    if len(c) > 50:
                        return html.unescape(c), meta

        if "lever.co" in url:
            m = re.search(r"(eu\.)?lever\.co/([^/]+)/([a-f0-9-]+)", url, re.I)
            if m:
                api_host = "api.eu.lever.co" if m.group(1) else "api.lever.co"
                api = f"https://{api_host}/v0/postings/{m.group(2)}/{m.group(3)}"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    ts = parse_to_iso(data.get("createdAt") or "")
                    if ts:
                        meta["posted_at"] = ts
                    desc = _lever_assemble_description(data)
                    if len(desc) > 50:
                        return desc, meta

        if "smartrecruiters.com" in url:
            m = re.search(r"smartrecruiters\.com/([^/]+)/(\d+)", url)
            if m:
                api = f"https://api.smartrecruiters.com/v1/companies/{m.group(1)}/postings/{m.group(2)}"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    if data.get("active") is False:
                        return "", meta
                    ts = parse_to_iso(data.get("releasedDate") or "")
                    if ts:
                        meta["posted_at"] = ts
                    fn = data.get("function")
                    if isinstance(fn, dict) and fn.get("label"):
                        meta["department"] = str(fn["label"])
                    loc_d = data.get("location") if isinstance(data.get("location"), dict) else {}
                    if loc_d.get("remote"):
                        meta["work_mode"] = "remote"
                    elif loc_d.get("hybrid"):
                        meta["work_mode"] = "hybrid"
                    sec = (data.get("jobAd") or {}).get("sections") or {}
                    if isinstance(sec, dict):
                        parts = [
                            str((sec.get(k) or {}).get("text") or "").strip()
                            for k in ("jobDescription", "qualifications", "additionalInformation", "companyDescription")
                            if isinstance(sec.get(k), dict)
                        ]
                        desc = "\n\n".join(p for p in parts if p)
                        if len(desc) > 50:
                            return html.unescape(desc), meta

        if "workforcenow.adp.com" in url or "workforcenow.cloud.adp.com" in url:
            p_adp = urlparse(url)
            adp_origin = f"{p_adp.scheme}://{p_adp.netloc}"
            m_cid = re.search(r"cid=([^&]+)", url)
            m_jid = re.search(r"jobId=([^&]+)", url)
            m_ccid = re.search(r"ccId=([^&]+)", url)
            if m_cid and m_jid:
                cc_q = f"&ccId={m_ccid.group(1)}" if m_ccid else ""
                api = f"{adp_origin}/mascsr/default/careercenter/public/events/staffing/v1/job-requisitions/{m_jid.group(1)}?cid={m_cid.group(1)}&lang=en_US{cc_q}"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    ts = parse_to_iso(data.get("postDate") or data.get("postedDate") or "")
                    if ts:
                        meta["posted_at"] = ts
                    desc = data.get("requisitionDescription") or ""
                    if len(desc) > 50:
                        return html.unescape(desc), meta

        if "paycomonline.net/" in url:
            m_pc = re.search(r"(https?://[^/]+/v4/ats/web\.php/portal/([^/?#]+))(?:/jobs/(\d+))?", url, re.I)
            pc_jid = m_pc.group(3) if m_pc and m_pc.group(3) else ""
            if not pc_jid:
                m_q = re.search(r"[?&](?:jobId|clientjobid|id)=(\d+)", url, re.I)
                pc_jid = m_q.group(1) if m_q else ""
            if m_pc and pc_jid:
                portal_url = f"{m_pc.group(1)}/career-page"
                p_st, p_html, _ = await http.request_raw("GET", portal_url, headers={"Accept": "text/html"})
                if p_st == 200 and p_html:
                    sess = _paycom_extract_session(p_html, portal_url)
                    if sess:
                        svc, pc_hdrs, _ = sess
                        d_st, d_data = await http.get_json(f"{svc}/api/ats/job-postings/{pc_jid}", headers=pc_hdrs, max_retries=1)
                        if d_st == 200 and isinstance(d_data, dict):
                            tmp: Dict[str, Any] = {"title": "", "location": ""}
                            _paycom_apply_detail(tmp, d_data)
                            for mk in ("posted_at", "location", "salary", "department", "employment_type", "work_mode", "salary_min", "salary_max", "salary_currency", "salary_period"):
                                if tmp.get(mk):
                                    meta[mk] = tmp[mk]
                            if len(str(tmp.get("content") or "")) > 50:
                                return str(tmp["content"]), meta

        if "oraclecloud.com/" in url:
            m_oc = re.search(r"(https?://[^/]+)/hcmUI/CandidateExperience/(?:[a-z-]+/)?sites/[^/]+/job/([^/?#]+)", url, re.I)
            if m_oc:
                d_url = f"{m_oc.group(1)}/hcmRestApi/resources/latest/recruitingCEJobRequisitionDetails?{urlencode({'finder': f'ById;Id={m_oc.group(2)}', 'onlyData': 'true'})}"
                st, data = await http.get_json(d_url, headers={"Accept": "application/json"}, max_retries=1)
                if st == 200 and isinstance(data, dict):
                    items = data.get("items") or []
                    if items and isinstance(items[0], dict):
                        det = items[0]
                        parts = [clean_html(str(det.get(k) or "")) for k in ("ExternalDescriptionStr", "ExternalResponsibilitiesStr", "ExternalQualificationsStr")]
                        parts = [p for p in parts if p]
                        if not parts:
                            parts = [clean_html(str(det.get(k) or "")) for k in ("CorporateDescriptionStr", "OrganizationDescriptionStr") if det.get(k)]
                            parts = [p for p in parts if p]
                        desc = "\n\n".join(dict.fromkeys(parts))
                        if len(desc) > 50:
                            return desc, meta

        if platform == "eightfold" or ".eightfold.ai/" in url:
            m_ef = re.search(r"(https?://([^/]+))/careers/job/([^/?#]+)", url, re.I)
            if m_ef:
                ef_domain = _ef_domain_from_host(m_ef.group(2))
                d_url = f"{m_ef.group(1)}/api/pcsx/position_details?{urlencode({'position_id': m_ef.group(3), 'domain': ef_domain, 'hl': 'en'})}"
                st, data = await http.get_json(d_url, headers={"Accept": "application/json"}, max_retries=1)
                if st == 200 and isinstance(data, dict):
                    desc = str((data.get("data") or {}).get("jobDescription") or "")
                    if len(desc) > 50:
                        return html.unescape(desc), meta

        if platform in ("applicantpro", "isolved_hire") or "applicantpro.com/jobs/" in url or "isolvedhire.com/jobs/" in url:
            m_ap = re.search(r"(https?://[^/]+)/jobs/(\d+)", url, re.I)
            if m_ap:
                ap_origin, ap_jid = m_ap.group(1), m_ap.group(2)
                p_st, p_html, _ = await http.request_raw("GET", f"{ap_origin}/jobs/", headers={"Accept": "text/html"})
                m_dom = re.search(r"\bdomainId\s*:\s*([0-9]+)", p_html or "") if p_st == 200 else None
                if m_dom:
                    d_url = f"{ap_origin}/core/jobs/{m_dom.group(1)}/{ap_jid}/job-details"
                    d_st, d_data = await http.get_json(d_url, max_retries=1)
                    if d_st == 200 and isinstance(d_data, dict) and d_data.get("success") is True:
                        dd = d_data.get("data") if isinstance(d_data.get("data"), dict) else {}
                        if dd.get("startDateRef"):
                            ts = parse_to_iso(dd["startDateRef"])
                            if ts:
                                meta["posted_at"] = ts
                        desc = str(dd.get("advertisingDescriptionHtml") or dd.get("description") or dd.get("advertisingDescription") or "").strip()
                        if len(desc) > 50:
                            return html.unescape(desc)[:25_000], meta

        if "bamboohr.com/careers/" in url:
            m_b = re.search(r"https?://([^./]+)\.bamboohr\.com/careers/(\d+)", url)
            if m_b:
                api = f"https://{m_b.group(1)}.bamboohr.com/careers/{m_b.group(2)}/detail"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    jo = (data.get("result") or {}).get("jobOpening") or {}
                    if jo.get("employmentStatusLabel"):
                        meta["employment_type"] = str(jo["employmentStatusLabel"])
                    if jo.get("compensation"):
                        meta["salary"] = str(jo["compensation"])
                    if jo.get("departmentLabel"):
                        meta["department"] = str(jo["departmentLabel"])
                    if jo.get("datePosted"):
                        ts = parse_to_iso(jo["datePosted"])
                        if ts:
                            meta["posted_at"] = ts
                    desc = jo.get("description") or ""
                    if len(desc) > 50:
                        return html.unescape(desc), meta

        if "myworkdayjobs.com/" in url or "myworkdaysite.com/" in url:
            m_ws = re.search(r"https?://([^/]+\.myworkdaysite\.com)/(?:[a-z]{2}-[A-Z]{2}/)?recruiting/([^/]+)/([^/]+)(/job/.*)$", url)
            m_wj = re.search(r"https?://(([^./]+)(?:\.[^/]+)?\.myworkdayjobs\.com)/(?:[a-z]{2}-[A-Z]{2}/)?([^/]+)(/job/.*)$", url)
            api = ""
            if m_ws:
                api = f"https://{m_ws.group(1)}/wday/cxs/{m_ws.group(2)}/{m_ws.group(3)}{m_ws.group(4)}"
            elif m_wj:
                api = f"https://{m_wj.group(1)}/wday/cxs/{m_wj.group(2)}/{m_wj.group(3)}{m_wj.group(4)}"
            if api:
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    info = data.get("jobPostingInfo") or {}
                    if info.get("timeType"):
                        meta["employment_type"] = str(info["timeType"])
                    if info.get("remoteType"):
                        meta["work_mode"] = str(info["remoteType"])
                    raw_sd = info.get("startDate")
                    raw_pd = raw_sd or info.get("postedOn") or ""
                    if raw_pd:
                        ts = parse_to_iso(raw_pd)
                        if ts:
                            meta["posted_at"] = ts
                            meta["raw_timestamp"] = str(raw_pd)
                            if raw_sd:
                                meta["date_source"] = "ats_api"
                    if info.get("location"):
                        meta["location"] = str(info["location"])
                    desc = info.get("jobDescription") or ""
                    if len(desc) > 50:
                        return html.unescape(desc), meta

        if "apply.workable.com/" in url:
            m_wk = re.search(r"apply\.workable\.com/([^/]+)/j/([^/?#]+)", url)
            m_wk_short = re.search(r"apply\.workable\.com/j/([^/?#]+)", url)
            wk_slug, wk_code = "", ""
            if m_wk and m_wk.group(1).lower() != "j":
                wk_slug, wk_code = m_wk.group(1), m_wk.group(2)
            elif m_wk_short:
                wk_code = m_wk_short.group(1)
                wk_slug = company_slug.strip()
            for try_slug in ([wk_slug] if wk_slug else []):
                api = f"https://apply.workable.com/api/v2/accounts/{try_slug}/jobs/{wk_code}"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    if data.get("employment_type") or data.get("type"):
                        meta["employment_type"] = str(data.get("employment_type") or data.get("type"))
                    if data.get("workplace"):
                        meta["work_mode"] = str(data["workplace"])
                    if data.get("salary_from") or data.get("salary_to"):
                        meta["salary_min"] = data.get("salary_from")
                        meta["salary_max"] = data.get("salary_to")
                        meta["salary_currency"] = data.get("salary_currency_iso_code") or None
                        per = _norm_unit(data.get("salary_frequency"))
                        if per:
                            meta["salary_period"] = per
                    ts = parse_to_iso(data.get("published") or "")
                    if ts:
                        meta["posted_at"] = ts
                    desc = "\n".join(str(data.get(k) or "") for k in ("description", "requirements", "benefits"))
                    if len(desc) > 50:
                        return html.unescape(desc), meta
                # Markdown fallback for Workable postings whose API omits body
                md_url = f"https://apply.workable.com/{try_slug}/jobs/view/{wk_code}.md"
                md_st, md_txt = await http.get_text(md_url, headers={"Accept": "text/markdown"}, max_retries=0)
                if md_st == 200 and md_txt:
                    md_clean = md_txt.strip()
                    m_hd = re.search(r"^## Description[ \t]*$", md_clean, re.MULTILINE)
                    if m_hd:
                        md_clean = re.split(r"^## Apply[ \t]*\n\s*\[.*?\]\(https://apply\.workable\.com/", md_clean[m_hd.end():], maxsplit=1, flags=re.MULTILINE)[0].strip()
                    if len(md_clean) > 50:
                        return md_clean[:25_000], meta

        if "ats.rippling.com/" in url:
            m_rp = re.search(r"ats\.rippling\.com/([^/]+)/jobs/([^/?#]+)", url)
            if m_rp:
                for ver in ("v2", "v1"):
                    api = f"https://api.rippling.com/platform/api/ats/{ver}/board/{m_rp.group(1)}/jobs/{m_rp.group(2)}"
                    st, data = await http.get_json(api)
                    if st == 200 and isinstance(data, dict):
                        if data.get("workplaceType"):
                            meta["work_mode"] = str(data["workplaceType"])
                        emp = data.get("employmentType")
                        if isinstance(emp, dict):
                            emp = emp.get("label") or emp.get("name") or emp.get("id") or ""
                        if emp:
                            emp_s = str(emp).strip()
                            meta["employment_type"] = _RIPPLING_EMP_MAP.get(emp_s.upper(), emp_s)
                        pay_rd = data.get("payRangeDetails")
                        if isinstance(pay_rd, list) and pay_rd and isinstance(pay_rd[0], dict):
                            pr0 = pay_rd[0]
                            lo = pr0.get("minValue") or pr0.get("min")
                            hi = pr0.get("maxValue") or pr0.get("max")
                            if lo is not None or hi is not None:
                                meta["salary_min"] = lo
                                meta["salary_max"] = hi
                                meta["salary_currency"] = str(pr0["currency"]).upper() if pr0.get("currency") else None
                                per = _norm_unit(pr0.get("frequency") or pr0.get("interval"))
                                if per:
                                    meta["salary_period"] = per
                        ts = parse_to_iso(data.get("createdOn") or data.get("createdAt") or data.get("updatedAt") or "")
                        if ts:
                            meta["posted_at"] = ts
                        raw_d = data.get("description")
                        if isinstance(raw_d, dict):
                            desc = "\n".join(str(raw_d.get(k) or "") for k in ("company", "role", "requirements", "benefits") if raw_d.get(k))
                        else:
                            desc = str(raw_d or "")
                        if len(desc) > 50:
                            return html.unescape(desc), meta
                        break

        if "app.dover.com/apply/" in url:
            m_dv = re.search(r"app\.dover\.com/apply/([^/]+)/([^/?#]+)", url)
            if m_dv:
                api = f"https://app.dover.com/api/v1/careers-page/{m_dv.group(1)}/jobs/{m_dv.group(2)}"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    if data.get("compensation"):
                        meta["salary"] = str(data["compensation"])
                    if data.get("workplace_type"):
                        meta["work_mode"] = str(data["workplace_type"])
                    if data.get("type"):
                        meta["employment_type"] = str(data["type"])
                    desc = str(data.get("description") or data.get("user_provided_description") or "")
                    if len(desc) > 50:
                        return html.unescape(desc), meta

        if "jobs.gem.com/" in url:
            m_gm = re.search(r"jobs\.gem\.com/([^/?#]+)/([^/?#]+)", url)
            if m_gm:
                payload = [{
                    "operationName": "ExternalJobPostingQuery",
                    "variables": {"boardId": m_gm.group(1), "extId": m_gm.group(2)},
                    "query": _GEM_DETAIL_QUERY,
                }]
                st, results = await http.post_json(
                    _GEM_GRAPHQL_URL, payload,
                    headers={"Origin": _GEM_BASE_URL, "Referer": url}, max_retries=1,
                )
                if st == 200 and isinstance(results, list) and results and isinstance(results[0], dict):
                    detail = (results[0].get("data") or {}).get("oatsExternalJobPosting")
                    if isinstance(detail, dict):
                        for key in ("firstPublishedTsSec", "startDateTs"):
                            iso = _gem_epoch_sec_to_iso(detail.get(key))
                            if iso:
                                meta["posted_at"] = iso
                                break
                        comp_html = detail.get("compensationHtml") or ""
                        if isinstance(comp_html, str) and comp_html.strip():
                            meta["salary"] = clean_html(comp_html)[:500]
                        d_job = detail.get("job") if isinstance(detail.get("job"), dict) else {}
                        if d_job.get("employmentType"):
                            meta["employment_type"] = _GEM_EMP_MAP.get(str(d_job["employmentType"]).upper(), str(d_job["employmentType"]))
                        if d_job.get("locationType"):
                            meta["work_mode"] = str(d_job["locationType"])
                        desc_html = detail.get("descriptionHtml") or ""
                        if len(desc_html) > 50:
                            return html.unescape(desc_html), meta

        if platform == "fountain" or "fountain.com/c/" in url:
            return "", meta

        fetch_url = url
        if "icims.com/" in fetch_url and "in_iframe=1" not in fetch_url:
            fetch_url = fetch_url + ("&" if "?" in fetch_url else "?") + "in_iframe=1"

        req_hdrs = {"Accept-Encoding": "identity"} if "taleo.net/" in fetch_url else None
        st, html_text = await http.get_text(fetch_url, headers=req_hdrs)
        if st != 200 or not html_text:
            return "", meta

        if "taleo.net/" in fetch_url and "tbe.taleo.net" not in fetch_url:
            te_desc = _te_extract_description(html_text)
            if len(te_desc) > 50:
                return te_desc, meta

        if "sfcareer/jobreqcareer" in fetch_url or "joqReqDescription" in html_text:
            leg_d = _sf_extract_element_inner(html_text, _SF_LEGACY_DESC_RE)
            m_pd = _SF_LEGACY_POSTED_RE.search(html_text)
            if m_pd:
                try:
                    meta["posted_at"] = datetime.fromtimestamp(int(m_pd.group(1)) / 1000.0, tz=timezone.utc).isoformat()
                except Exception:
                    pass
            if len(leg_d) > 50:
                return html.unescape(leg_d), meta

        if "jobDisplayShell" in html_text and 'itemprop="description"' in html_text:
            rmk_d = _sf_extract_element_inner(html_text, _SF_SITE_DESC_RE)
            m_dp = re.search(r'<meta\b(?=[^>]*\bitemprop="datePosted")[^>]*\bcontent="([^"]*)"', html_text, re.IGNORECASE)
            if m_dp:
                ts = _sf_parse_java_date(html.unescape(m_dp.group(1)))
                if ts:
                    meta["posted_at"] = ts
            if len(rmk_d) > 50:
                return html.unescape(rmk_d), meta

        if "CandidateOpportunityDetail" in html_text:
            m_ukg = re.search(r"new\s+US\.Opportunity\.CandidateOpportunityDetail\((.*?)\);", html_text, re.DOTALL)
            if m_ukg:
                try:
                    u_data = json.loads(m_ukg.group(1))
                    parts = [
                        str(u_data.get("Description") or "").strip(),
                        str(u_data.get("PayTransparencyPolicyStatement") or "").strip(),
                        str(u_data.get("TravelDescription") or "").strip(),
                    ]
                    desc = "\n".join(p for p in parts if p)
                    ts = parse_to_iso(u_data.get("PostedDate") or u_data.get("UpdatedDate") or "")
                    if ts:
                        meta["posted_at"] = ts
                    if u_data.get("CompensationAnnualMinimum") or u_data.get("CompensationAnnualMaximum"):
                        meta["salary_min"] = u_data.get("CompensationAnnualMinimum")
                        meta["salary_max"] = u_data.get("CompensationAnnualMaximum")
                        meta["salary_currency"] = u_data.get("CompensationCurrencyCode") or None
                        meta["salary_period"] = "year"
                    elif u_data.get("CompensationHourlyMinimum") or u_data.get("CompensationHourlyMaximum"):
                        meta["salary_min"] = u_data.get("CompensationHourlyMinimum")
                        meta["salary_max"] = u_data.get("CompensationHourlyMaximum")
                        meta["salary_currency"] = u_data.get("CompensationCurrencyCode") or None
                        meta["salary_period"] = "hour"
                    elif isinstance(u_data.get("PayRange"), dict):
                        pr = u_data["PayRange"]
                        pmin, pmax = pr.get("PayRangeMinimum"), pr.get("PayRangeMaximum")
                        if pmin is not None or pmax is not None:
                            meta["salary_min"] = pmin
                            meta["salary_max"] = pmax
                            meta["salary_currency"] = u_data.get("PayRangeCurrencyCode") or u_data.get("CompensationCurrencyCode") or None
                    elif isinstance(u_data.get("PayRange"), str) and u_data["PayRange"].strip():
                        meta["salary"] = u_data["PayRange"].strip()
                    if len(desc) > 50:
                        return html.unescape(desc), meta
                except Exception:
                    pass

        if "jobs.dayforcehcm.com/" in fetch_url or platform == "dayforce":
            m_df_nd = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', html_text, re.S)
            if m_df_nd and "disabledsite" not in html_text.lower():
                try:
                    nd = json.loads(m_df_nd.group(1))
                    pp = (nd.get("props") or {}).get("pageProps") or {}
                    posting = pp.get("jobPosting") or pp.get("posting") or {}
                    if isinstance(posting, dict):
                        p_status = posting.get("postingStatus")
                        if p_status in (2, 4, 5, 6):
                            return "", meta
                        exp_raw = posting.get("postingExpiryTimestampUTC")
                        if exp_raw:
                            exp_iso = parse_to_iso(exp_raw)
                            if exp_iso:
                                try:
                                    if datetime.fromisoformat(exp_iso.replace("Z", "+00:00")) < datetime.now(timezone.utc):
                                        return "", meta
                                except ValueError:
                                    pass
                        df_parts = [
                            str(posting.get(k) or "").strip()
                            for k in ("jobDescriptionHeader", "jobDescription", "jobDescriptionFooter")
                            if str(posting.get(k) or "").strip()
                        ]
                        if df_parts:
                            return html.unescape("\n\n".join(df_parts))[:25_000], meta
                except Exception:
                    pass

        if platform == "phenom" or "phApp.ddo" in html_text:
            m_ddo = re.search(r"phApp\.ddo\s*=\s*", html_text)
            if m_ddo:
                try:
                    ddo, _ = json.JSONDecoder().raw_decode(html_text, m_ddo.end())
                    if isinstance(ddo, dict):
                        jd_blk = ddo.get("jobDetail")
                        p_job = ((jd_blk.get("data") or {}).get("job")) if isinstance(jd_blk, dict) else None
                        if isinstance(p_job, dict):
                            p_status = str(p_job.get("postingStatus") or "").strip().lower()
                            if p_status in ("closed", "expired", "filled"):
                                return "", meta
                            if p_job.get("postedDate"):
                                ts = parse_to_iso(p_job["postedDate"])
                                if ts:
                                    meta["posted_at"] = ts
                            desc = str(p_job.get("description") or p_job.get("descriptionTeaser") or "").strip()
                            if len(desc) > 50:
                                return html.unescape(desc)[:25_000], meta
                except Exception:
                    pass

        if platform == "personio" or ".jobs.personio." in url:
            if HAS_BS4:
                soup_p = BeautifulSoup(html_text[:160000], "html.parser")
                blk = soup_p.find(class_=re.compile(r"page_jobDescription", re.I))
                if blk is not None:
                    p_body = blk.get_text(separator="\n", strip=True)
                    if len(p_body) > 50:
                        return html.unescape(p_body)[:25_000], meta

        for data in extract_jsonld_job_postings(html_text):
            desc = data.get("description") or ""
            raw_dp = str(data.get("datePosted") or "").strip()
            ts = parse_to_iso(re.sub(r"\.\d+$", "", raw_dp)) if raw_dp else ""
            if ts:
                meta["posted_at"] = ts
            if data.get("employmentType"):
                emp_v = data["employmentType"]
                meta["employment_type"] = str(emp_v[0] if isinstance(emp_v, list) and emp_v else emp_v)
            jlt = data.get("jobLocationType")
            jlt_list = jlt if isinstance(jlt, list) else ([jlt] if jlt else [])
            if any(isinstance(x, str) and x.strip().upper() == "TELECOMMUTE" for x in jlt_list):
                meta["work_mode"] = "remote"
            jloc = data.get("jobLocation")
            cands = jloc if isinstance(jloc, list) else [jloc]
            for c in cands:
                addr = c.get("address") if isinstance(c, dict) and isinstance(c.get("address"), dict) else None
                if addr:
                    lparts = []
                    for k in ("addressLocality", "addressRegion", "addressCountry"):
                        lv = addr.get(k)
                        if isinstance(lv, dict):
                            lv = lv.get("name")
                        if isinstance(lv, str) and lv.strip():
                            lparts.append(lv.strip())
                    if lparts:
                        meta["location"] = ", ".join(lparts)
                        break
            pay = _jsonld_base_salary(data.get("baseSalary"))
            if pay:
                meta["salary_min"], meta["salary_max"] = pay["min"], pay["max"]
                if pay["currency"]:
                    meta["salary_currency"] = pay["currency"]
                if pay["period"]:
                    meta["salary_period"] = pay["period"]
            if len(desc) > 50:
                return html.unescape(desc), meta

        if HAS_BS4:
            soup = BeautifulSoup(html_text[:160000], "html.parser")
            for tag in soup(["script", "style", "nav", "footer", "header", "noscript"]):
                tag.decompose()
            if "paylocity.com/" in fetch_url or platform == "paylocity":
                pl_sections = []
                for hdr in soup.select(".job-preview-details .job-listing-header"):
                    lbl_t = hdr.get_text(" ", strip=True)
                    nxt = hdr.find_next_sibling("div")
                    if lbl_t and nxt is not None and nxt.get_text(" ", strip=True):
                        pl_sections.append(f"{lbl_t}\n{nxt.get_text(separator=chr(10), strip=True)}")
                if pl_sections:
                    pl_body = "\n\n".join(pl_sections)
                    if len(pl_body) > 50:
                        return pl_body[:25_000], meta
            if "applytojob.com/" in fetch_url or platform == "jazzhr":
                jz_div = soup.find("div", class_="job_description")
                if jz_div is not None:
                    jz_body = jz_div.get_text(separator="\n", strip=True)
                    if len(jz_body) > 50:
                        return jz_body[:25_000], meta
            if "tbe.taleo.net" in fetch_url:
                box = soup.select_one(".well.oracletaleocwsv2-job-description")
                if box is not None and not meta.get("location"):
                    lbl = None
                    for el in box.descendants:
                        name = getattr(el, "name", None)
                        if name == "span" and "small" in (el.get("class") or []):
                            lbl = el.get_text(strip=True).rstrip(":").lower()
                        elif name == "strong" and lbl:
                            if lbl in ("location", "job location", "work location", "location search", "localisation", "lieu"):
                                val = el.get_text(strip=True)
                                if val:
                                    meta["location"] = val
                                    break
                            lbl = None
                col = soup.select_one(".col-md-8")
                if col is not None:
                    for nav_bar in col.select(".oracletaleocwsv2-button-navigation"):
                        nav_bar.decompose()
                    tbody = col.get_text(separator="\n", strip=True)
                    if len(tbody) > 100:
                        return tbody, meta
            icims_node = soup.select_one(".iCIMS_JobContent, .iCIMS_MainWrapper")
            if icims_node is not None:
                ibody = icims_node.get_text(separator="\n", strip=True)
                if len(ibody) > 150:
                    return ibody, meta
            body = soup.get_text(separator="\n", strip=True)
            return (body if len(body) > 200 else ""), meta
        plain = clean_html(html_text[:140000])
        return (plain if len(plain) > 200 else ""), meta
    except Exception:
        return "", meta


def enrich_job_record(raw: Dict[str, Any], enable_enrichment: bool = True) -> Dict[str, Any]:
    """Delegates to unified enrich_jobs.enrich_record() (zero fabrication)."""
    out = dict(raw)
    out.setdefault("job_id", "")
    out.setdefault("platform", "")
    out.setdefault("company_name", "")
    out.setdefault("company_slug", "")
    out.setdefault("title", "")
    out.setdefault("location", "")
    out.setdefault("is_us", 0)
    out.setdefault("apply_url", "")
    out.setdefault("department", "")
    out.setdefault("office", "")
    out.setdefault("employment_type", "")
    out.setdefault("posted_at", "")
    out.setdefault("updated_at", "")
    out.setdefault("raw_timestamp", "")
    out.setdefault("content", "")
    now_iso = datetime.now(timezone.utc).isoformat()
    out.setdefault("extracted_at", now_iso)
    out.setdefault("first_seen_at", now_iso)
    out.setdefault("last_seen_at", now_iso)
    if _is_empty_field(out.get("posted_at")):
        out["posted_at"] = out["first_seen_at"]
        out.setdefault("date_source", "first_seen")
    else:
        out.setdefault("date_source", "ats_api")
    if not enable_enrichment or not HAS_ENRICHMENT:
        for col in ("salary", "skills", "skills_required", "skills_preferred", "work_mode",
                    "experience", "education", "study_qualifications", "basic_qualifications",
                    "preferred_qualifications", "key_responsibilities", "sponsorship_evidence",
                    "reports_to", "reports_to_evidence", "industry", "industry_source",
                    "industry_evidence", "security_clearance", "clearance_evidence",
                    "certifications", "travel", "languages", "work_schedule",
                    "extraction_version", "extraction_json", "salary_currency", "salary_period"):
            out.setdefault(col, "")
        for col in ("salary_min", "salary_max", "experience_min", "experience_max",
                    "citizenship_required", "relocation_assistance"):
            out.setdefault(col, None)
        out.setdefault("h1b_status", "unknown")
        out.setdefault("visa_sponsorship_status", "unknown")
        out.setdefault("is_enriched", 0)
        return out
    _mark_board_salary(out)
    from enrich_jobs import enrich_record as _unified_enrich
    return _unified_enrich(out)


def _mark_board_salary(rec: Dict[str, Any]) -> None:
    """Hand the engine the pay an adapter read from the board's own fields.

    Every adapter here fills salary_min/salary_max from a structured API or JSON-LD
    field, never from description text. The engine ignores bare salary_min/max on
    board rows (a stored value may be an old text guess), so without this mark a
    board's pay (Lever salaryRange, Recruitee, Jobvite and UKG detail pages, ...)
    was wiped whenever the description did not repeat it. Only fresh adapter
    output passes here; rows read back from the database do not.
    """
    smin, smax = rec.get("salary_min"), rec.get("salary_max")
    if smin is None and smax is None:
        return
    # The engine already reads these as board pay; a second copy could only disagree.
    if any(not _is_empty_field(rec.get(k)) for k in ("salary", "compensation", "baseSalary", "salaryRange")):
        return
    fields = dict(rec["structured_fields"]) if isinstance(rec.get("structured_fields"), dict) else {}
    if fields.get("salary"):
        return
    fields["salary"] = {"min": smin, "max": smax,
                        "currency": rec.get("salary_currency") or None,
                        "period": rec.get("salary_period") or None}
    rec["structured_fields"] = fields

def init_db(db_path: str):
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode=WAL;")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS live_jobs (
            job_id TEXT PRIMARY KEY,
            platform TEXT NOT NULL,
            company_name TEXT,
            company_slug TEXT NOT NULL,
            title TEXT NOT NULL,
            location TEXT,
            is_us INTEGER DEFAULT 0,
            apply_url TEXT,
            department TEXT,
            office TEXT,
            employment_type TEXT,
            posted_at TEXT,
            updated_at TEXT,
            raw_timestamp TEXT,
            content TEXT,
            salary TEXT,
            salary_min REAL,
            salary_max REAL,
            salary_currency TEXT,
            salary_period TEXT,
            skills TEXT,
            skills_required TEXT,
            skills_preferred TEXT,
            work_mode TEXT,
            experience_min REAL,
            experience_max REAL,
            education TEXT,
            study_qualifications TEXT,
            h1b_status TEXT,
            visa_sponsorship_status TEXT,
            sponsorship_evidence TEXT,
            reports_to TEXT,
            is_enriched INTEGER DEFAULT 0,
            extracted_at TEXT NOT NULL,
            first_seen_at TEXT,
            last_seen_at TEXT,
            date_source TEXT
        );
    """)

    # Auto-migrate table if created under an older schema version
    cur.execute("PRAGMA table_info(live_jobs);")
    existing_cols = {r[1] for r in cur.fetchall()}
    columns_to_add = [
        ("is_india", "INTEGER DEFAULT 0"),
        ("salary", "TEXT"),
        ("salary_min", "REAL"),
        ("salary_max", "REAL"),
        ("salary_currency", "TEXT"),
        ("salary_period", "TEXT"),
        ("skills", "TEXT"),
        ("skills_required", "TEXT"),
        ("skills_preferred", "TEXT"),
        ("work_mode", "TEXT"),
        ("experience_min", "REAL"),
        ("experience_max", "REAL"),
        ("education", "TEXT"),
        ("study_qualifications", "TEXT"),
        ("h1b_status", "TEXT"),
        ("visa_sponsorship_status", "TEXT"),
        ("sponsorship_evidence", "TEXT"),
        ("reports_to", "TEXT"),
        ("is_enriched", "INTEGER DEFAULT 0"),
        ("first_seen_at", "TEXT"),
        ("last_seen_at", "TEXT"),
        ("date_source", "TEXT"),
        ("experience", "TEXT"),
        ("basic_qualifications", "TEXT"),
        ("preferred_qualifications", "TEXT"),
        ("key_responsibilities", "TEXT"),
        ("citizenship_required", "INTEGER"),
        ("security_clearance", "TEXT"),
        ("clearance_evidence", "TEXT"),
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
    ]
    for col_name, col_type in columns_to_add:
        if col_name not in existing_cols:
            cur.execute(f"ALTER TABLE live_jobs ADD COLUMN {col_name} {col_type};")

    cur.execute("""
        CREATE TABLE IF NOT EXISTS scanned_boards (
            platform TEXT NOT NULL,
            company_slug TEXT NOT NULL,
            http_status INTEGER NOT NULL,
            total_jobs INTEGER DEFAULT 0,
            us_jobs INTEGER DEFAULT 0,
            scanned_at TEXT NOT NULL,
            PRIMARY KEY (platform, company_slug)
        );
    """)
    cur.execute("CREATE INDEX IF NOT EXISTS idx_jobs_platform ON live_jobs(platform);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_jobs_company ON live_jobs(company_slug);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_jobs_posted ON live_jobs(posted_at);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_jobs_first_seen ON live_jobs(first_seen_at);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_jobs_us ON live_jobs(is_us);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_jobs_india ON live_jobs(is_india);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_jobs_sal ON live_jobs(salary_min);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_jobs_h1b ON live_jobs(h1b_status);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_boards_status ON scanned_boards(http_status);")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_boards_platform ON scanned_boards(platform);")
    conn.commit()
    conn.close()


def save_boards_batch(db_path: str, board_records: List[Tuple[str, str, int, int, int, str]]):
    if not board_records:
        return
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.executemany("""
        INSERT OR REPLACE INTO scanned_boards (
            platform, company_slug, http_status, total_jobs, us_jobs, scanned_at
        ) VALUES (?, ?, ?, ?, ?, ?)
    """, board_records)
    conn.commit()
    conn.close()


def sanitize_sqlite_value(val: Any) -> Any:
    """Ensures values bound to SQLite are primitive types (str, int, float, None) within 64-bit limits."""
    if val is None:
        return None
    if isinstance(val, bool):
        return int(val)
    if isinstance(val, int):
        if val > 9223372036854775807 or val < -9223372036854775808:
            return str(val)
        return val
    if isinstance(val, float):
        import math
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


def save_jobs_batch(db_path: str, jobs: List[Dict[str, Any]], enable_enrichment: bool = False, keep_content: bool = False, keep_content_mode: str = ""):
    if not jobs:
        return
    mode = keep_content_mode or ("full" if keep_content else "none")
    from enrich_jobs import cap_plain_text
    prepared = []
    for j in jobs:
        enr = enrich_job_record(j, enable_enrichment=enable_enrichment)
        if "is_india" not in enr:
            loc = enr.get("location") or ""
            title = enr.get("title") or ""
            enr["is_india"] = 1 if is_india_location(loc, extra_text=title) else 0
        if mode == "none":
            enr["content"] = ""
        elif mode == "capped":
            enr["content"] = cap_plain_text(str(enr.get("content") or ""), 6000)
        clean = {k: sanitize_sqlite_value(v) for k, v in enr.items()}
        prepared.append(clean)
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("PRAGMA synchronous = OFF;")
    cur.execute("PRAGMA journal_mode = WAL;")
    cur.executemany("""
        INSERT INTO live_jobs (
            job_id, platform, company_name, company_slug, title, location, is_us, is_india,
            apply_url, department, office, employment_type, posted_at, updated_at,
            raw_timestamp, content, salary, salary_min, salary_max, salary_currency,
            salary_period, skills, skills_required, skills_preferred, work_mode,
            experience, experience_min, experience_max, education, study_qualifications,
            basic_qualifications, preferred_qualifications, key_responsibilities,
            h1b_status, visa_sponsorship_status, citizenship_required, security_clearance,
            clearance_evidence, sponsorship_evidence, reports_to, reports_to_evidence,
            industry, industry_source, industry_evidence, certifications, travel,
            relocation_assistance, languages, work_schedule, extraction_version,
            extraction_json, is_enriched, extracted_at, first_seen_at, last_seen_at, date_source
        ) VALUES (
            :job_id, :platform, :company_name, :company_slug, :title, :location, :is_us, :is_india,
            :apply_url, :department, :office, :employment_type, :posted_at, :updated_at,
            :raw_timestamp, :content, :salary, :salary_min, :salary_max, :salary_currency,
            :salary_period, :skills, :skills_required, :skills_preferred, :work_mode,
            :experience, :experience_min, :experience_max, :education, :study_qualifications,
            :basic_qualifications, :preferred_qualifications, :key_responsibilities,
            :h1b_status, :visa_sponsorship_status, :citizenship_required, :security_clearance,
            :clearance_evidence, :sponsorship_evidence, :reports_to, :reports_to_evidence,
            :industry, :industry_source, :industry_evidence, :certifications, :travel,
            :relocation_assistance, :languages, :work_schedule, :extraction_version,
            :extraction_json, :is_enriched, :extracted_at, :first_seen_at, :last_seen_at, :date_source
        )
        ON CONFLICT(job_id) DO UPDATE SET
            platform = excluded.platform,
            company_name = excluded.company_name,
            company_slug = excluded.company_slug,
            title = excluded.title,
            location = excluded.location,
            is_us = excluded.is_us,
            is_india = excluded.is_india,
            apply_url = excluded.apply_url,
            department = excluded.department,
            office = excluded.office,
            employment_type = excluded.employment_type,
            posted_at = CASE
                WHEN live_jobs.date_source IN ('ats_api', 'json_ld') AND live_jobs.posted_at IS NOT NULL AND live_jobs.posted_at != ''
                    THEN live_jobs.posted_at
                WHEN excluded.date_source IN ('ats_api', 'json_ld') AND excluded.posted_at IS NOT NULL AND excluded.posted_at != ''
                    THEN excluded.posted_at
                ELSE COALESCE(NULLIF(live_jobs.posted_at, ''), excluded.posted_at)
            END,
            updated_at = excluded.updated_at,
            raw_timestamp = excluded.raw_timestamp,
            content = CASE WHEN length(excluded.content) > 0 THEN excluded.content ELSE live_jobs.content END,
            salary = COALESCE(NULLIF(excluded.salary, ''), live_jobs.salary),
            salary_min = COALESCE(excluded.salary_min, live_jobs.salary_min),
            salary_max = COALESCE(excluded.salary_max, live_jobs.salary_max),
            salary_currency = COALESCE(NULLIF(excluded.salary_currency, ''), live_jobs.salary_currency),
            salary_period = COALESCE(NULLIF(excluded.salary_period, ''), live_jobs.salary_period),
            skills = COALESCE(NULLIF(excluded.skills, ''), live_jobs.skills),
            skills_required = COALESCE(NULLIF(excluded.skills_required, ''), live_jobs.skills_required),
            skills_preferred = COALESCE(NULLIF(excluded.skills_preferred, ''), live_jobs.skills_preferred),
            work_mode = COALESCE(NULLIF(excluded.work_mode, ''), live_jobs.work_mode),
            experience_min = COALESCE(excluded.experience_min, live_jobs.experience_min),
            experience_max = COALESCE(excluded.experience_max, live_jobs.experience_max),
            education = COALESCE(NULLIF(excluded.education, ''), live_jobs.education),
            study_qualifications = COALESCE(NULLIF(excluded.study_qualifications, ''), live_jobs.study_qualifications),
            h1b_status = CASE WHEN excluded.h1b_status != 'unknown' THEN excluded.h1b_status ELSE live_jobs.h1b_status END,
            visa_sponsorship_status = CASE WHEN excluded.visa_sponsorship_status != 'unknown' THEN excluded.visa_sponsorship_status ELSE live_jobs.visa_sponsorship_status END,
            sponsorship_evidence = COALESCE(NULLIF(excluded.sponsorship_evidence, ''), live_jobs.sponsorship_evidence),
            experience = COALESCE(NULLIF(excluded.experience, ''), live_jobs.experience),
            basic_qualifications = COALESCE(NULLIF(excluded.basic_qualifications, ''), live_jobs.basic_qualifications),
            preferred_qualifications = COALESCE(NULLIF(excluded.preferred_qualifications, ''), live_jobs.preferred_qualifications),
            key_responsibilities = COALESCE(NULLIF(excluded.key_responsibilities, ''), live_jobs.key_responsibilities),
            citizenship_required = COALESCE(excluded.citizenship_required, live_jobs.citizenship_required),
            security_clearance = COALESCE(NULLIF(excluded.security_clearance, ''), live_jobs.security_clearance),
            clearance_evidence = COALESCE(NULLIF(excluded.clearance_evidence, ''), live_jobs.clearance_evidence),
            reports_to = COALESCE(NULLIF(excluded.reports_to, ''), live_jobs.reports_to),
            reports_to_evidence = COALESCE(NULLIF(excluded.reports_to_evidence, ''), live_jobs.reports_to_evidence),
            industry = COALESCE(NULLIF(excluded.industry, ''), live_jobs.industry),
            industry_source = COALESCE(NULLIF(excluded.industry_source, ''), live_jobs.industry_source),
            industry_evidence = COALESCE(NULLIF(excluded.industry_evidence, ''), live_jobs.industry_evidence),
            certifications = COALESCE(NULLIF(excluded.certifications, ''), live_jobs.certifications),
            travel = COALESCE(NULLIF(excluded.travel, ''), live_jobs.travel),
            relocation_assistance = COALESCE(excluded.relocation_assistance, live_jobs.relocation_assistance),
            languages = COALESCE(NULLIF(excluded.languages, ''), live_jobs.languages),
            work_schedule = COALESCE(NULLIF(excluded.work_schedule, ''), live_jobs.work_schedule),
            extraction_version = COALESCE(NULLIF(excluded.extraction_version, ''), live_jobs.extraction_version),
            extraction_json = COALESCE(NULLIF(excluded.extraction_json, ''), live_jobs.extraction_json),
            is_enriched = MAX(live_jobs.is_enriched, excluded.is_enriched),
            extracted_at = excluded.extracted_at,
            first_seen_at = COALESCE(NULLIF(live_jobs.first_seen_at, ''), excluded.first_seen_at),
            last_seen_at = excluded.last_seen_at,
            date_source = CASE
                WHEN live_jobs.date_source IN ('ats_api', 'json_ld') THEN live_jobs.date_source
                ELSE excluded.date_source
            END
    """, prepared)
    conn.commit()
    conn.close()


def export_sqlite_to_csv(db_path: str, csv_path: str, only_us: bool = False, country: str = "us", include_content: bool = False):
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(live_jobs);")
    cols = [r[1] for r in cur.fetchall()]
    if not include_content and "content" in cols:
        cols = [c for c in cols if c != "content"]
    col_str = ", ".join(f'"{c}"' for c in cols)
    query = f"SELECT {col_str} FROM live_jobs"
    where_parts = []
    if only_us or country == "us":
        where_parts.append("is_us = 1")
    elif country == "india":
        where_parts.append("is_india = 1")
    elif country == "us_and_india":
        where_parts.append("(is_us = 1 OR is_india = 1)")

    if where_parts:
        query += " WHERE " + " AND ".join(where_parts)
    query += " ORDER BY posted_at DESC"
    cur.execute(query)
    columns = [desc[0] for desc in cur.description]

    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        while True:
            rows = cur.fetchmany(5000)
            if not rows:
                break
            writer.writerows(rows)
            
    where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
    cur.execute(f"SELECT COUNT(*) FROM live_jobs {where_sql};")
    count = cur.fetchone()[0]
    conn.close()
    print(f"Exported {count:,} jobs to '{csv_path}' (country={country}, include_content={include_content}).")


def merge_databases(input_patterns: List[str], output_db: str, export_csv: Optional[str] = None, country: str = "us"):
    """Merges multiple shard SQLite databases into a unified database and optional CSV."""
    resolved_paths = []
    for pat in input_patterns:
        for p in pat.split(","):
            p = p.strip()
            if not p:
                continue
            matched = glob.glob(p)
            if matched:
                resolved_paths.extend(matched)
            elif os.path.exists(p):
                resolved_paths.append(p)

    resolved_paths = sorted(list(set(resolved_paths)))
    # Exclude output_db if it was matched in the glob
    out_abs = os.path.abspath(output_db)
    resolved_paths = [p for p in resolved_paths if os.path.abspath(p) != out_abs]

    if not resolved_paths:
        print(f"No valid shard database files found matching: {input_patterns}")
        return

    print(f"\nMerging {len(resolved_paths)} shard databases into '{output_db}':")
    for p in resolved_paths:
        print(f"  • {p}")

    init_db(output_db)
    conn_out = sqlite3.connect(output_db)
    cur_out = conn_out.cursor()

    total_merged_boards = 0
    total_merged_jobs = 0

    for path in resolved_paths:
        try:
            conn_in = sqlite3.connect(path)
            cur_in = conn_in.cursor()

            # Merge scanned_boards
            try:
                cur_in.execute("SELECT platform, company_slug, http_status, total_jobs, us_jobs, scanned_at FROM scanned_boards;")
                boards = cur_in.fetchall()
                if boards:
                    cur_out.executemany("""
                        INSERT OR REPLACE INTO scanned_boards (
                            platform, company_slug, http_status, total_jobs, us_jobs, scanned_at
                        ) VALUES (?, ?, ?, ?, ?, ?)
                    """, boards)
                    total_merged_boards += len(boards)
            except Exception as e:
                print(f"Notice on merging boards from {path}: {e}")

            # Merge live_jobs
            try:
                cur_in.execute("SELECT * FROM live_jobs;")
                cols = [d[0] for d in cur_in.description]
                jobs = cur_in.fetchall()
                if jobs:
                    placeholders = ", ".join(["?"] * len(cols))
                    col_names = ", ".join(cols)
                    cur_out.executemany(f"""
                        INSERT OR REPLACE INTO live_jobs ({col_names})
                        VALUES ({placeholders})
                    """, jobs)
                    total_merged_jobs += len(jobs)
            except Exception as e:
                print(f"Notice on merging jobs from {path}: {e}")

            conn_in.close()
        except Exception as e:
            print(f"Error reading shard database {path}: {e}")

    conn_out.commit()
    conn_out.close()
    print(f"\nMerge Complete! Unified database now contains:")
    print(f"  • Total Scanned Boards: {total_merged_boards:,}")
    print(f"  • Total Live Jobs: {total_merged_jobs:,}")

    if export_csv:
        export_sqlite_to_csv(output_db, export_csv, country=country)


def load_companies(input_path: str, default_platform: str) -> List[Tuple[str, str]]:
    """Loads list of (platform, slug) pairs from CSV or TXT file."""
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")

    pairs = []
    if input_path.endswith(".csv"):
        with open(input_path, "r", encoding="utf-8", errors="ignore") as f:
            reader = csv.DictReader(f)
            for row in reader:
                slug = (row.get("slug") or row.get("company_slug") or "").strip()
                ats = (row.get("ats_id") or row.get("platform") or default_platform).strip().lower()
                board_url = (row.get("board_url") or "").strip()
                if ats == "workday" and board_url:
                    slug = board_url
                if ats in ("adp", "ukg", "dayforce", "icims", "successfactors", "sapsuccessfactor", "sapsuccessfactors", "taleo", "oracletaleo", "cornerstone", "oracle", "oraclecloud", "eightfold", "phenom", "fountain", "avature") and board_url:
                    slug = board_url
                elif ats in _URL_ROUTED_PLATFORMS and board_url:
                    slug = board_url
                elif ats == "lever" and board_url and "eu.lever.co" in board_url.lower():
                    slug = board_url
                elif ats == "recruitee" and board_url:
                    r_host = (urlparse(board_url).hostname or "").lower()
                    if r_host and not r_host.endswith(".recruitee.com"):
                        slug = board_url
                if slug:
                    pairs.append((ats, slug))
    else:
        with open(input_path, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                s = line.strip().lower()
                if s and not s.startswith("#"):
                    # Check for "platform,slug" format
                    if "," in s:
                        p, sl = s.split(",", 1)
                        pairs.append((p.strip(), sl.strip()))
                    else:
                        pairs.append((default_platform, s))
    return pairs


async def run_extractor(
    targets: List[Tuple[str, str]],
    output_db: str,
    export_csv: Optional[str] = None,
    concurrency: int = 80,
    full_content: bool = False,
    only_us: bool = False,
    country: str = "us",
    days: int = 0,
    keyword: Optional[str] = None,
    batch_size: int = 100,
    enable_enrichment: bool = False,
    keep_content_mode: str = "",
):
    init_db(output_db)
    total_companies = len(targets)
    total_jobs_saved = 0
    jobs_with_post_time = 0
    boards_with_200 = 0
    boards_with_jobs = 0
    scanned_count = 0

    cutoff_dt = None
    if days > 0:
        cutoff_dt = datetime.now(timezone.utc) - timedelta(days=days)

    kw_clean = keyword.lower().strip() if keyword else ""

    print(f"Starting Hyper-Parallel job extraction across {total_companies:,} companies...")
    print(f"  • Concurrency: {concurrency} (Continuous Worker Pool, Zero-Head-of-Line-Blocking)")
    print(f"  • Database: {output_db}")
    print(f"  • Full Content (HTML): {full_content}")
    print(f"  • JD Enrichment (Salary, Skills, H-1B): {enable_enrichment and HAS_ENRICHMENT}")
    print(f"  • Only US Filter: {only_us}")
    if days > 0:
        print(f"  • Recency Filter: Last {days} days (>= {cutoff_dt.isoformat()})")
    if kw_clean:
        print(f"  • Keyword Filter: '{kw_clean}'")
    print()

    # 1. Round-robin interleave targets across ATS platforms to distribute network load across hosts
    by_plat = defaultdict(list)
    for p, s in targets:
        by_plat[p].append((p, s))

    interleaved_targets = []
    max_plat_len = max((len(lst) for lst in by_plat.values()), default=0)
    for i in range(max_plat_len):
        for p, lst in by_plat.items():
            if i < len(lst):
                interleaved_targets.append(lst[i])

    queue: asyncio.Queue[Tuple[str, str]] = asyncio.Queue()
    for t in interleaved_targets:
        queue.put_nowait(t)

    # 2. In-memory buffer for asynchronous batched SQLite writes
    board_buffer = []
    job_buffer = []
    buffer_lock = asyncio.Lock()
    is_done = False

    async def db_writer():
        nonlocal total_jobs_saved
        while not is_done or board_buffer or job_buffer:
            await asyncio.sleep(1.2)
            async with buffer_lock:
                if board_buffer:
                    to_write_boards = list(board_buffer)
                    board_buffer.clear()
                    save_boards_batch(output_db, to_write_boards)
                if job_buffer:
                    to_write_jobs = list(job_buffer)
                    job_buffer.clear()
                    save_jobs_batch(output_db, to_write_jobs, enable_enrichment=enable_enrichment, keep_content=full_content, keep_content_mode=keep_content_mode)
                    total_jobs_saved += len(to_write_jobs)

    # 3. Continuous worker pool with strict per-board timeout
    board_telemetry: Dict[str, Dict[str, int]] = defaultdict(lambda: {'jobs': 0, 'jd_ok': 0, 'jd_fail': 0, 'desc_chars': 0})
    async with AsyncHTTPClient(concurrency=concurrency, per_host_concurrency=15, min_host_interval=0.03, timeout=12.0) as http:
        db_task = asyncio.create_task(db_writer())

        async def worker():
            nonlocal boards_with_200, boards_with_jobs, jobs_with_post_time, scanned_count
            fetch_content = full_content or enable_enrichment
            while True:
                try:
                    platform, slug = queue.get_nowait()
                except asyncio.QueueEmpty:
                    break

                handler = PLATFORM_HANDLERS.get(platform)
                status_code, comp_jobs = 0, []
                if handler:
                    try:
                        board_timeout = 120.0 if platform in _SINGLE_SOURCE_PLATFORMS else (
                            _PAGED_BOARD_TIMEOUT if platform in _PAGED_BOARD_PLATFORMS else 16.0)
                        res = await asyncio.wait_for(handler(http, slug, fetch_content), timeout=board_timeout)
                        if isinstance(res, tuple):
                            status_code, comp_jobs = res
                        elif isinstance(res, list):
                            status_code, comp_jobs = 200, res
                    except Exception:
                        status_code, comp_jobs = 0, []

                now_iso = datetime.now(timezone.utc).isoformat()
                if status_code == 200:
                    boards_with_200 += 1

                valid_comp_jobs = []
                for j in comp_jobs:
                    # Country location filtering
                    is_us = bool(j.get("is_us"))
                    is_in = bool(j.get("is_india")) or is_india_location(j.get("location", ""), extra_text=j.get("title", ""))
                    if (only_us or country == "us") and not is_us:
                        continue
                    elif country == "india" and not is_in:
                        continue
                    elif country == "us_and_india" and not (is_us or is_in):
                        continue
                    if cutoff_dt and j.get("posted_at"):
                        try:
                            j_dt = datetime.fromisoformat(j["posted_at"].replace("Z", "+00:00"))
                            if j_dt < cutoff_dt:
                                continue
                        except Exception:
                            pass
                    if kw_clean:
                        search_corpus = f"{j.get('title', '')} {j.get('department', '')} {j.get('location', '')}".lower()
                        if kw_clean not in search_corpus:
                            continue
                    valid_comp_jobs.append(j)
                    if j.get("posted_at"):
                        jobs_with_post_time += 1

                if enable_enrichment and valid_comp_jobs:
                    # Throttle Workday gently to avoid 429 bursts; pass company_slug for short Workable URLs.
                    sem_size = 2 if platform == "workday" else 6
                    detail_sem = asyncio.Semaphore(sem_size)
                    async def _fill_jd(job_item: Dict[str, Any], req_timeout: float = 12.0):
                        has_desc = len(str(job_item.get("content") or job_item.get("description") or "")) >= 50
                        needs_exact_date = (not job_item.get("posted_at")) or job_item.get("date_source") == "workday_relative"
                        if not has_desc or needs_exact_date:
                            async with detail_sem:
                                try:
                                    jd_txt, extra_meta = await asyncio.wait_for(
                                        fetch_jd_content_on_demand(
                                            http, platform,
                                            job_item.get("apply_url") or "",
                                            company_slug=job_item.get("company_slug") or "",
                                        ),
                                        timeout=req_timeout,
                                    )
                                except Exception:
                                    jd_txt, extra_meta = "", {}
                            if jd_txt and not has_desc:
                                job_item["content"] = clean_html(jd_txt)
                            if extra_meta.get("posted_at") and needs_exact_date:
                                job_item["posted_at"] = extra_meta["posted_at"]
                                if extra_meta.get("raw_timestamp"):
                                    job_item["raw_timestamp"] = extra_meta["raw_timestamp"]
                                job_item["date_source"] = extra_meta.get("date_source") or "json_ld"
                            for mk in ("education", "employment_type", "work_mode", "department", "location", "salary"):
                                if extra_meta.get(mk) and not job_item.get(mk):
                                    job_item[mk] = extra_meta[mk]
                                    if mk == "location":
                                        job_item["is_us"] = 1 if _is_us_job(extra_meta[mk], extra_text=job_item.get("title") or "") else 0
                            if ((extra_meta.get("salary_min") is not None or extra_meta.get("salary_max") is not None)
                                    and job_item.get("salary_min") is None and job_item.get("salary_max") is None):
                                job_item["salary_min"] = extra_meta.get("salary_min")
                                job_item["salary_max"] = extra_meta.get("salary_max")
                                if extra_meta.get("salary_currency"):
                                    job_item["salary_currency"] = extra_meta["salary_currency"]
                                if extra_meta.get("salary_period"):
                                    job_item["salary_period"] = extra_meta["salary_period"]
                    await asyncio.gather(*(_fill_jd(j) for j in valid_comp_jobs[:250]), return_exceptions=True)
                    # Gentle second-pass retry for jobs still missing descriptions after transient 429s/timeouts.
                    missing_jds = [j for j in valid_comp_jobs[:250] if len(str(j.get("content") or j.get("description") or "")) < 50]
                    if missing_jds:
                        detail_sem = asyncio.Semaphore(2)
                        await asyncio.sleep(1.0)
                        await asyncio.gather(*(_fill_jd(j, req_timeout=18.0) for j in missing_jds), return_exceptions=True)
                    bt = board_telemetry[platform]
                    for j in valid_comp_jobs:
                        bt["jobs"] += 1
                        clen = len(str(j.get("content") or j.get("description") or ""))
                        if clen >= 50:
                            bt["jd_ok"] += 1
                            bt["desc_chars"] += clen
                        else:
                            bt["jd_fail"] += 1

                if len(comp_jobs) > 0:
                    boards_with_jobs += 1

                async with buffer_lock:
                    board_buffer.append((platform, slug, status_code, len(comp_jobs), len(valid_comp_jobs), now_iso))
                    if valid_comp_jobs:
                        job_buffer.extend(valid_comp_jobs)

                queue.task_done()
                scanned_count += 1
                if scanned_count % 100 == 0 or scanned_count == total_companies:
                    pct = (scanned_count / total_companies) * 100
                    rate_200 = (boards_with_200 / max(1, scanned_count)) * 100
                    current_jobs = total_jobs_saved + len(job_buffer)
                    ts_rate = (jobs_with_post_time / max(1, current_jobs)) * 100
                    print(
                        f"[{scanned_count:,}/{total_companies:,} ({pct:.1f}%)] Scanned | Boards 200 OK: {boards_with_200:,}/{scanned_count:,} ({rate_200:.1f}%) | Live Jobs: {current_jobs:,} | Timestamp Rate: {jobs_with_post_time}/{max(1, current_jobs)} ({ts_rate:.1f}%)",
                        flush=True,
                    )

        worker_count = min(concurrency, max(10, total_companies))
        workers = [asyncio.create_task(worker()) for _ in range(worker_count)]
        await asyncio.gather(*workers)

        is_done = True
        await db_task

    print(f"\nExtraction completed successfully!", flush=True)
    print(f"Total Boards Returning HTTP 200: {boards_with_200:,} / {total_companies:,} ({((boards_with_200 / max(1, total_companies)) * 100):.1f}%)", flush=True)
    print(f"Total live jobs in '{output_db}': {total_jobs_saved:,}", flush=True)
    if board_telemetry:
        print("\n=== Per-Board JD Fetch Telemetry ===", flush=True)
        for plat, bt in sorted(board_telemetry.items(), key=lambda kv: -kv[1]["jobs"]):
            tot_j = max(1, bt["jobs"])
            rate = bt["jd_ok"] * 100.0 / tot_j
            avg_c = bt["desc_chars"] // max(1, bt["jd_ok"])
            warn = "  [WARNING: <50% JD FETCH!]" if bt["jobs"] >= 20 and rate < 50.0 else ""
            print(f"  {plat:16s} | jobs={bt['jobs']:6,d} | jd_ok={bt['jd_ok']:6,d} ({rate:5.1f}%) | avg_chars={avg_c:5,d}{warn}", flush=True)
    if export_csv:
        export_sqlite_to_csv(output_db, export_csv, only_us=only_us, country=country)


def main():
    parser = argparse.ArgumentParser(description="Universal Multi-Platform ATS Job Extractor")
    parser.add_argument("--platform", default="greenhouse", choices=list(PLATFORM_HANDLERS.keys()) + ["all"],
                        help="ATS platform to target (or 'all' for auto-routing)")
    parser.add_argument("--slug", help="Single company slug to extract immediately")
    parser.add_argument("--input", "-i", help="Input file (CSV or TXT) containing companies/slugs")
    parser.add_argument("--output-db", default="all_ats_jobs.db", help="SQLite database output file")
    parser.add_argument("--export-csv", help="Optional CSV file to export extracted jobs to")
    parser.add_argument("--limit", type=int, default=0, help="Limit number of companies to scan (0 = all)")
    parser.add_argument("--offset", type=int, default=0, help="Offset index into input list")
    parser.add_argument("--shard-index", type=int, default=0, help="Zero-based index of this shard runner")
    parser.add_argument("--total-shards", type=int, default=1, help="Total number of parallel runner shards")
    parser.add_argument("--merge-dbs", nargs="+", help="Merge one or more shard databases into --output-db")
    parser.add_argument("--concurrency", type=int, default=80, help="Max async requests concurrency")
    parser.add_argument("--full-content", action="store_true", help="Download complete job descriptions")
    parser.add_argument("--keep-content-mode", default="", choices=["", "none", "capped", "full"], help="Description retention mode: none, capped (6k head+mid+tail), or full")
    parser.add_argument("--enrich", action="store_true", help="Run deep JD enrichment (salary, skills, H-1B, experience)")
    parser.add_argument("--only-us", action="store_true", help="Only save US / US-Remote jobs (alias for --country us)")
    parser.add_argument("--country", default="us", choices=["us", "india", "us_and_india", "all"],
                        help="Target country location filter: us, india, us_and_india, all")
    parser.add_argument("--only-india", action="store_true", help="Only save India / India-Remote jobs (alias for --country india)")
    parser.add_argument("--days", type=int, default=0, help="Filter jobs posted within last N days (0 = all time)")
    parser.add_argument("--keyword", type=str, default="", help="Filter job title/department/location by keyword")

    args = parser.parse_args()

    target_country = args.country
    if args.only_india:
        target_country = "india"
    elif args.only_us:
        target_country = "us"

    # Mode 0: Database merge mode
    if args.merge_dbs:
        merge_databases(args.merge_dbs, args.output_db, export_csv=args.export_csv, country=target_country)
        return

    enable_enrichment = args.enrich or args.full_content
    keep_content_mode = args.keep_content_mode or ("full" if args.full_content else ("capped" if args.enrich else "none"))

    # 1. Single slug mode
    if args.slug:
        platform = args.platform if args.platform != "all" else "greenhouse"
        handler = PLATFORM_HANDLERS.get(platform)
        if not handler:
            print(f"Unsupported platform: {platform}")
            sys.exit(1)

        async def run_single():
            async with AsyncHTTPClient(concurrency=10) as http:
                fetch_content = args.full_content or enable_enrichment
                status, jobs = await handler(http, args.slug, fetch_content)
                filtered = []
                cutoff_dt = datetime.now(timezone.utc) - timedelta(days=args.days) if args.days > 0 else None
                kw = args.keyword.lower().strip()

                for j in jobs:
                    is_us = bool(j.get("is_us"))
                    is_in = bool(j.get("is_india")) or is_india_location(j.get("location", ""), extra_text=j.get("title", ""))
                    if (args.only_us or target_country == "us") and not is_us:
                        continue
                    elif target_country == "india" and not is_in:
                        continue
                    elif target_country == "us_and_india" and not (is_us or is_in):
                        continue
                    if cutoff_dt and j.get("posted_at"):
                        try:
                            j_dt = datetime.fromisoformat(j["posted_at"].replace("Z", "+00:00"))
                            if j_dt < cutoff_dt:
                                continue
                        except Exception:
                            pass
                    if kw:
                        sc = f"{j.get('title', '')} {j.get('department', '')} {j.get('location', '')}".lower()
                        if kw not in sc:
                            continue
                    filtered.append(j)

                print(f"\nBoard HTTP Status: {status} (200 = Board Exists & Active)")
                print(f"Extracted {len(filtered)} matching live jobs for {platform.upper()}:{args.slug}")
                for j in filtered[:10]:
                    print(f"  • {j['title']} | Loc: {j['location']} (US={j['is_us']})")
                    print(f"    Posted: {j['posted_at'] or 'N/A'} | Apply: {j['apply_url']}")

                if args.output_db:
                    init_db(args.output_db)
                    save_boards_batch(args.output_db, [(platform, args.slug, status, len(jobs), len(filtered), datetime.now(timezone.utc).isoformat())])
                    save_jobs_batch(args.output_db, filtered, enable_enrichment=enable_enrichment, keep_content=args.full_content, keep_content_mode=keep_content_mode)
                    print(f"Saved to {args.output_db}")

                if args.export_csv:
                    export_sqlite_to_csv(args.output_db, args.export_csv, only_us=args.only_us, country=target_country)

        asyncio.run(run_single())
        return

    # 2. Batch input mode
    input_file = args.input
    if not input_file:
        # Default auto-selection
        if args.platform == "greenhouse" and os.path.exists("greenhouse_companies_us_active.txt"):
            input_file = "greenhouse_companies_us_active.txt"
        elif os.path.exists(f"exports/us_{args.platform}_companies.csv"):
            input_file = f"exports/us_{args.platform}_companies.csv"
        elif os.path.exists("exports/us_companies_by_ats_master.csv"):
            input_file = "exports/us_companies_by_ats_master.csv"
        else:
            print("Please specify an input file via --input <file.csv/txt>")
            sys.exit(1)

    print(f"Loading companies from: {input_file} (default platform: {args.platform})")
    targets = load_companies(input_file, default_platform=args.platform)

    # Filter by platform if specific platform requested
    if args.platform != "all":
        targets = [(p, s) for (p, s) in targets if p == args.platform]

    # Deduplicate while preserving order
    seen = set()
    unique_targets = []
    for p, s in targets:
        key = (p, s)
        if key not in seen:
            seen.add(key)
            unique_targets.append(key)

    if args.offset > 0:
        unique_targets = unique_targets[args.offset:]
    if args.limit > 0:
        unique_targets = unique_targets[:args.limit]

    # Multi-runner sharding: strided modulo partition
    if args.total_shards > 1:
        if args.shard_index < 0 or args.shard_index >= args.total_shards:
            print(f"Error: --shard-index ({args.shard_index}) must be between 0 and {args.total_shards - 1}")
            sys.exit(1)
        unique_targets = [t for i, t in enumerate(unique_targets) if i % args.total_shards == args.shard_index]
        print(f"Shard [{args.shard_index + 1}/{args.total_shards}]: Partitioned {len(unique_targets):,} target boards.")
        stagger = (args.shard_index * 1.5) + random.uniform(0.1, 0.5)
        print(f"Applying startup stagger: {stagger:.2f}s to avoid thundering herd...")
        time.sleep(stagger)

    print(f"Total unique target boards to scan: {len(unique_targets):,}")

    asyncio.run(
        run_extractor(
            targets=unique_targets,
            output_db=args.output_db,
            export_csv=args.export_csv,
            concurrency=args.concurrency,
            full_content=args.full_content,
            only_us=args.only_us,
            country=target_country,
            days=args.days,
            keyword=args.keyword,
            enable_enrichment=enable_enrichment,
            keep_content_mode=keep_content_mode,
        )
    )


if __name__ == "__main__":
    main()
