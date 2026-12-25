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
    # Epoch milliseconds (Lever style)
    if isinstance(val, (int, float)):
        try:
            return datetime.fromtimestamp(val / 1000.0, tz=timezone.utc).isoformat()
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

        # Relative dates (e.g. Workday "Posted Today", "Posted Yesterday", "Posted 3 Days Ago", "Posted 30+ Days Ago")
        low = s.lower()
        today_utc = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        if re.fullmatch(r"(?:posted\s+)?(?:today|just\s+now)", low):
            return today_utc.isoformat()
        if re.fullmatch(r"(?:posted\s+)?yesterday", low):
            return (today_utc - timedelta(days=1)).isoformat()
        m_days = re.match(r"^(?:posted\s+)?(\d+)\+?\s+days?\s+ago$", low)
        if m_days:
            return (today_utc - timedelta(days=int(m_days.group(1)))).isoformat()
        m_hours = re.match(r"^(?:posted\s+)?(\d+)\+?\s+hours?\s+ago$", low)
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

    company_name = data.get("name") or slug.title()
    jobs = data.get("jobs") or []
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in jobs:
        loc_obj = j.get("location") or {}
        loc_str = loc_obj.get("name", "") if isinstance(loc_obj, dict) else str(loc_obj)
        depts = [d.get("name") for d in (j.get("departments") or []) if d.get("name")]
        offices = [o.get("name") for o in (j.get("offices") or []) if o.get("name")]

        first_pub = j.get("first_published") or ""
        updated = j.get("updated_at") or ""
        raw_ts = first_pub or updated

        content_raw = j.get("content", "") if full_content else ""
        extracted.append({
            "job_id": f"greenhouse_{slug}_{j.get('id')}",
            "platform": "greenhouse",
            "company_name": company_name,
            "company_slug": slug,
            "title": j.get("title", "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if is_us_location(loc_str, extra_text=f"{j.get('title', '')} {' '.join(offices)}") else 0,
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


async def extract_lever(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://api.lever.co/v0/postings/{slug}?mode=json"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, list):
        return status, []

    company_name = slug.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in data:
        if not isinstance(j, dict):
            continue
        cats = j.get("categories") or {}
        loc_str = cats.get("location", "")
        country = j.get("country", "")
        if country.upper() == "US" or not loc_str:
            loc_str = f"{loc_str}, US".strip(", ") if loc_str else "United States"

        dept_val = cats.get("team") or cats.get("department", "")
        dept = dept_val.get("name", "") if isinstance(dept_val, dict) else str(dept_val)
        emp_val = cats.get("commitment", "")
        emp_type = emp_val.get("name", "") if isinstance(emp_val, dict) else str(emp_val)
        workplace_val = j.get("workplaceType", "")
        workplace = workplace_val.get("name", "") if isinstance(workplace_val, dict) else str(workplace_val)

        created_ms = j.get("createdAt")
        posted_iso = parse_to_iso(created_ms)

        content_raw = (j.get("descriptionPlain") or j.get("description", "")) if full_content else ""
        extracted.append({
            "job_id": f"lever_{slug}_{j.get('id')}",
            "platform": "lever",
            "company_name": company_name,
            "company_slug": slug,
            "title": j.get("text", "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if (country.upper() == "US" or is_us_location(loc_str, extra_text=j.get("text", "")) or workplace == "remote") else 0,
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
        })
    return status, extracted


async def extract_ashby(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, dict):
        return status, []

    company_name = data.get("organizationName") or slug.replace("-", " ").title()
    if isinstance(company_name, dict):
        company_name = company_name.get("name") or slug.replace("-", " ").title()

    jobs = data.get("jobs") or data.get("jobPostings") or []
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in jobs:
        loc_val = j.get("location") or j.get("locationName") or ""
        loc_str = loc_val.get("name", "") if isinstance(loc_val, dict) else str(loc_val)
        addr_val = j.get("address") or ""
        addr = addr_val.get("addressLocality", "") if isinstance(addr_val, dict) else str(addr_val)
        is_remote = bool(j.get("isRemote"))
        workplace = "Remote" if is_remote else (j.get("workplaceType") or "")

        dept_val = j.get("department") or j.get("team") or ""
        dept_str = dept_val.get("name", "") if isinstance(dept_val, dict) else str(dept_val)
        emp_val = j.get("employmentType", "")
        emp_str = emp_val.get("name", "") if isinstance(emp_val, dict) else str(emp_val)

        pub_at = j.get("publishedAt") or ""
        content_raw = (j.get("descriptionPlain") or j.get("descriptionHtml", "")) if full_content else ""

        extracted.append({
            "job_id": f"ashby_{slug}_{j.get('id')}",
            "platform": "ashby",
            "company_name": company_name,
            "company_slug": slug,
            "title": j.get("title", "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if (is_us_location(loc_str, extra_text=j.get("title", "")) or is_us_location(addr, extra_text=j.get("title", "")) or is_remote) else 0,
            "apply_url": j.get("applyUrl") or j.get("jobUrl", ""),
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
        })
    return status, extracted


async def extract_smartrecruiters(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://api.smartrecruiters.com/v1/companies/{slug}/postings"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, dict):
        return status, []

    jobs = data.get("content") or []
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in jobs:
        loc_obj = j.get("location") or {}
        c_code = (loc_obj.get("country") or "").upper()
        loc_str = ", ".join(filter(None, [loc_obj.get("city"), loc_obj.get("region"), c_code]))

        comp_name = (j.get("company") or {}).get("name") or slug.replace("-", " ").title()
        rel_date = j.get("releasedDate") or ""
        job_id = j.get("id") or j.get("uuid")

        extracted.append({
            "job_id": f"smartrecruiters_{slug}_{job_id}",
            "platform": "smartrecruiters",
            "company_name": comp_name,
            "company_slug": slug,
            "title": j.get("name", "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if (c_code == "US" or is_us_location(loc_str, extra_text=j.get("name", ""))) else 0,
            "apply_url": f"https://jobs.smartrecruiters.com/{slug}/{job_id}",
            "department": (j.get("department") or {}).get("label", ""),
            "office": "",
            "employment_type": (j.get("typeOfEmployment") or {}).get("label", ""),
            "posted_at": parse_to_iso(rel_date),
            "updated_at": parse_to_iso(rel_date),
            "raw_timestamp": str(rel_date),
            "content": "",
            "extracted_at": now_iso,
        })
    return status, extracted


async def extract_workable(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://apply.workable.com/api/v1/widget/accounts/{slug}"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, dict):
        return status, []

    company_name = data.get("name") or slug.replace("-", " ").title()
    jobs = data.get("jobs") or []
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in jobs:
        loc_str = ", ".join(filter(None, [j.get("city"), j.get("state"), j.get("country")]))
        is_tele = bool(j.get("telecommuting"))
        shortcode = j.get("shortcode") or j.get("code") or j.get("id")

        pub_on = j.get("published_on") or j.get("created_at") or ""
        extracted.append({
            "job_id": f"workable_{slug}_{shortcode}",
            "platform": "workable",
            "company_name": company_name,
            "company_slug": slug,
            "title": j.get("title", "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if (j.get("country") in ("United States", "US") or is_us_location(loc_str, extra_text=j.get("title", "")) or is_tele) else 0,
            "apply_url": j.get("application_url") or j.get("url") or f"https://apply.workable.com/{slug}/j/{shortcode}/",
            "department": j.get("department", ""),
            "office": "Remote" if is_tele else "",
            "employment_type": j.get("employment_type", ""),
            "posted_at": parse_to_iso(pub_on),
            "updated_at": parse_to_iso(pub_on),
            "raw_timestamp": str(pub_on),
            "content": "",
            "extracted_at": now_iso,
        })
    return status, extracted


async def extract_recruitee(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://{slug}.recruitee.com/api/offers"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, dict):
        return status, []

    offers = data.get("offers") or []
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for o in offers:
        loc_str = ", ".join(filter(None, [o.get("city"), o.get("country_code")])) or o.get("location", "")
        comp_name = o.get("company_name") or slug.replace("-", " ").title()
        is_remote = bool(o.get("remote"))
        workplace = "Remote" if is_remote else ("Hybrid" if o.get("hybrid") else "")

        pub_at = o.get("published_at") or o.get("created_at") or ""
        updated_at = o.get("updated_at") or ""
        content_raw = o.get("description", "") if full_content else ""

        extracted.append({
            "job_id": f"recruitee_{slug}_{o.get('id')}",
            "platform": "recruitee",
            "company_name": comp_name,
            "company_slug": slug,
            "title": o.get("title", "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if (is_us_location(loc_str, extra_text=o.get("title", "")) or o.get("country_code") in ("US", "USA") or is_remote) else 0,
            "apply_url": o.get("careers_apply_url") or o.get("careers_url", ""),
            "department": o.get("department", ""),
            "office": workplace,
            "employment_type": o.get("employment_type_code", ""),
            "posted_at": parse_to_iso(pub_at),
            "updated_at": parse_to_iso(updated_at),
            "raw_timestamp": str(pub_at),
            "content": clean_html(content_raw) if full_content else "",
            "extracted_at": now_iso,
        })
    return status, extracted


async def extract_breezy(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://{slug}.breezy.hr/json"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, list):
        return status, []

    company_name = slug.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in data:
        if not isinstance(j, dict):
            continue
        loc_obj = j.get("location") or {}
        loc_str = loc_obj.get("name", "") if isinstance(loc_obj, dict) else str(loc_obj)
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

        extracted.append({
            "job_id": f"breezy_{slug}_{job_id}",
            "platform": "breezy",
            "company_name": comp_name,
            "company_slug": slug,
            "title": j.get("name", "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if is_us_location(loc_str, extra_text=j.get("name", "")) else 0,
            "apply_url": j.get("url", ""),
            "department": dept_str,
            "office": "",
            "employment_type": emp_type,
            "posted_at": parse_to_iso(pub_date),
            "updated_at": parse_to_iso(pub_date),
            "raw_timestamp": str(pub_date),
            "content": clean_html(content_raw) if full_content else "",
            "extracted_at": now_iso,
        })
    return status, extracted


async def extract_rippling(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    company_name = slug.replace("-", " ").title()
    extracted: List[Dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat()
    seen_ids = set()

    # Primary: Rippling public ATS v2 API (ats.rippling.com is Cloudflare-blocked; api.rippling.com works cleanly).
    page = 0
    v2_status = 0
    while page < 10:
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
            cc_us = any(str(l.get("countryCode") or "").upper() == "US" for l in locs if isinstance(l, dict))
            wt_raw = next((str(l.get("workplaceType") or "").upper() for l in locs if isinstance(l, dict) and l.get("workplaceType")), "")
            office = {"REMOTE": "Remote", "HYBRID": "Hybrid", "ON_SITE": "Onsite", "ONSITE": "Onsite"}.get(wt_raw, "")
            dept_obj = j.get("department") or {}
            dept = (dept_obj.get("displayName") or dept_obj.get("name") or dept_obj.get("label") or "") if isinstance(dept_obj, dict) else ""
            title = (j.get("name") or "").strip()
            extracted.append({
                "job_id": f"rippling_{slug}_{jid}",
                "platform": "rippling",
                "company_name": company_name,
                "company_slug": slug,
                "title": title,
                "location": loc_str,
                "is_us": 1 if (cc_us or is_us_location(loc_str, extra_text=title)) else 0,
                "apply_url": j.get("url") or f"https://ats.rippling.com/{slug}/jobs/{jid}",
                "department": dept,
                "office": office,
                "employment_type": "",
                "posted_at": "",
                "updated_at": "",
                "raw_timestamp": "",
                "content": "",
                "extracted_at": now_iso,
            })
        total_pages = int(data.get("totalPages") or 1)
        page += 1
        if page >= total_pages:
            break

    if v2_status == 200:
        return 200, extracted

    # Fallback: Rippling public ATS v1 API on api.rippling.com (returns full list in one call).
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
        title = (j.get("name") or "").strip()
        extracted.append({
            "job_id": f"rippling_{slug}_{jid}",
            "platform": "rippling",
            "company_name": company_name,
            "company_slug": slug,
            "title": title,
            "location": work_loc.strip(),
            "is_us": 1 if is_us_location(work_loc, extra_text=title) else 0,
            "apply_url": j.get("url") or f"https://ats.rippling.com/{slug}/jobs/{jid}",
            "department": dept,
            "office": "",
            "employment_type": "",
            "posted_at": "",
            "updated_at": "",
            "raw_timestamp": "",
            "content": "",
            "extracted_at": now_iso,
        })
    return status, extracted


async def extract_bamboohr(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://{slug}.bamboohr.com/careers/list"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, dict):
        return status, []

    jobs = data.get("result") or []
    company_name = slug.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in jobs:
        loc_obj = j.get("location") or {}
        loc_str = ", ".join(filter(None, [loc_obj.get("city"), loc_obj.get("state")]))
        is_remote = bool(j.get("isRemote"))
        job_id = j.get("id")

        extracted.append({
            "job_id": f"bamboohr_{slug}_{job_id}",
            "platform": "bamboohr",
            "company_name": company_name,
            "company_slug": slug,
            "title": j.get("jobOpeningName", "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if (is_us_location(loc_str, extra_text=j.get("jobOpeningName", "")) or is_remote) else 0,
            "apply_url": f"https://{slug}.bamboohr.com/careers/{job_id}",
            "department": j.get("departmentLabel", ""),
            "office": "Remote" if is_remote else "",
            "employment_type": j.get("employmentType", ""),
            "posted_at": "",
            "updated_at": "",
            "raw_timestamp": "",
            "content": "",
            "extracted_at": now_iso,
        })
    return status, extracted


async def extract_pinpoint(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://{slug}.pinpointhq.com/postings.json"
    status, data = await http.get_json(url)
    if status != 200 or not isinstance(data, dict):
        return status, []

    jobs = data.get("data") or []
    company_name = slug.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for j in jobs:
        loc_obj = j.get("location") or {}
        loc_str = loc_obj.get("name", "") if isinstance(loc_obj, dict) else str(loc_obj)
        dept = ((j.get("job") or {}).get("department") or {}).get("name", "")
        deadline = j.get("deadline_at") or ""

        extracted.append({
            "job_id": f"pinpoint_{slug}_{j.get('id')}",
            "platform": "pinpoint",
            "company_name": company_name,
            "company_slug": slug,
            "title": j.get("title", "").strip(),
            "location": loc_str.strip(),
            "is_us": 1 if is_us_location(loc_str, extra_text=j.get("title", "")) else 0,
            "apply_url": j.get("url", ""),
            "department": dept,
            "office": j.get("workplace_type_text", ""),
            "employment_type": j.get("employment_type_text", ""),
            "posted_at": "",
            "updated_at": "",
            "raw_timestamp": str(deadline),
            "content": clean_html(j.get("description", "")) if full_content else "",
            "extracted_at": now_iso,
        })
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


def extract_jsonld_job_postings(html: str) -> List[Dict[str, Any]]:
    """Helper to extract schema.org JobPosting objects from HTML script tags."""
    jobs = []
    if not html:
        return jobs
    scripts = re.findall(r'<script[^>]*type=[\"\']application/ld\+json[\"\'][^>]*>(.*?)</script>', html, re.DOTALL | re.I)
    for s in scripts:
        try:
            parsed = json.loads(s.strip())
            items = parsed if isinstance(parsed, list) else [parsed]
            for item in items:
                if isinstance(item, dict) and item.get("@type") in ("JobPosting", "jobPosting"):
                    jobs.append(item)
                elif isinstance(item, dict) and "@graph" in item:
                    for g in item["@graph"]:
                        if isinstance(g, dict) and g.get("@type") in ("JobPosting", "jobPosting"):
                            jobs.append(g)
        except Exception:
            pass
    return jobs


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


def _gem_format_locations(locations: Any) -> Tuple[str, bool]:
    if not isinstance(locations, list) or not locations:
        return "", False
    is_rem = any(isinstance(loc, dict) and loc.get("isRemote") is True for loc in locations)
    first = next((loc for loc in locations if isinstance(loc, dict)), {})
    parts = [str(first.get("city") or "").strip(), str(first.get("isoCountry") or "").strip()]
    loc_str = ", ".join(p for p in parts if p) or str(first.get("name") or "").strip()
    if not loc_str and is_rem:
        loc_str = "Remote"
    return loc_str, is_rem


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
        extracted: List[Dict[str, Any]] = []
        id_to_job: Dict[str, Dict[str, Any]] = {}
        for p in postings:
            if not isinstance(p, dict):
                continue
            ext_id = str(p.get("extId") or p.get("id") or "").strip()
            title = str(p.get("title") or "").strip()
            if not ext_id or not title:
                continue
            loc_str, is_rem = _gem_format_locations(p.get("locations"))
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
                "is_us": 1 if (is_rem or is_us_location(loc_str, extra_text=title)) else 0,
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
            "is_us": 1 if (j.get("is_remote") or is_us_location(loc, extra_text=j.get("title", ""))) else 0,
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
                "is_us": 1 if (is_rem or is_us_location(loc_str, extra_text=j.get("title", ""))) else 0,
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


async def extract_jobvite(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://jobs.jobvite.com/{slug}"
    status, html = await http.get_text(url)
    if status != 200 or not html:
        return status, []
    company_name = slug.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()
    ld_jobs = extract_jsonld_job_postings(html)
    if ld_jobs:
        for j in ld_jobs:
            title = j.get("title", "").strip()
            loc_obj = j.get("jobLocation", {}).get("address", {}) if isinstance(j.get("jobLocation"), dict) else {}
            loc = f"{loc_obj.get('addressLocality', '')}, {loc_obj.get('addressRegion', '')}".strip(", ")
            u = j.get("url") or ""
            jid = u.rstrip("/").split("/")[-1] if u else str(hash(title))
            date_p = j.get("datePosted") or ""
            extracted.append({
                "job_id": f"jobvite_{slug}_{jid}",
                "platform": "jobvite",
                "company_name": company_name,
                "company_slug": slug,
                "title": title,
                "location": loc,
                "is_us": 1 if is_us_location(loc, extra_text=title) else 0,
                "apply_url": u if u.startswith("http") else f"https://jobs.jobvite.com{u}",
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
        r'<td[^>]*class=[\"\']jv-job-list-name[\"\'][^>]*>\s*<a[^>]*href=[\"\'](/[^/]+/job/([^\"?#]+))[\"\'][^>]*>([^<]+)</a>(?:.*?<td[^>]*class=[\"\']jv-job-list-location[\"\'][^>]*>\s*([^<]+))?',
        html, re.DOTALL | re.I
    )
    for path, jid, title, loc in matches:
        loc_str = re.sub(r"\s+", " ", (loc or "")).strip()
        t_clean = title.strip()
        extracted.append({
            "job_id": f"jobvite_{slug}_{jid}",
            "platform": "jobvite",
            "company_name": company_name,
            "company_slug": slug,
            "title": t_clean,
            "location": loc_str,
            "is_us": 1 if is_us_location(loc_str, extra_text=t_clean) else 0,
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
    return 200, extracted


async def extract_jazzhr(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://{slug}.applytojob.com/apply"
    status, html = await http.get_text(url)
    if status != 200 or not html:
        return status, []
    company_name = slug.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()
    matches = re.findall(
        r'<a[^>]*href=[\"\'](https?://[^/]+/apply/([a-zA-Z0-9_-]+)/[^\"]+)[\"\'][^>]*>([^<]+)</a>(?:.*?<ul class=[\"\']list-inline[\"\']><li>(?:<i[^>]*></i>\s*)?([^<]+))?',
        html, re.DOTALL | re.I
    )
    for a_url, jid, title, loc in matches:
        loc_str = re.sub(r"\s+", " ", (loc or "")).strip()
        t_clean = title.strip()
        extracted.append({
            "job_id": f"jazzhr_{slug}_{jid}",
            "platform": "jazzhr",
            "company_name": company_name,
            "company_slug": slug,
            "title": t_clean,
            "location": loc_str,
            "is_us": 1 if is_us_location(loc_str, extra_text=t_clean) else 0,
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


async def extract_trakstar(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    company_name = slug.replace("-", " ").title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted = []

    # 1. Native RSS Feed (100% full board coverage with location & description)
    url_feed = f"https://{slug}.hire.trakstar.com/jobfeeds/{slug}"
    st, xml_text = await http.get_text(url_feed)
    if st == 200 and xml_text and "<item>" in xml_text:
        items = re.findall(r'<item>(.*?)</item>', xml_text, re.DOTALL)
        for it in items:
            t_m = re.search(r'<title>(.*?)</title>', it)
            l_m = re.search(r'<link>(.*?)</link>', it)
            d_m = re.search(r'<pubDate>(.*?)</pubDate>', it)
            desc_m = re.search(r'<description>(.*?)</description>', it, re.DOTALL)
            c_m = re.search(r'<[^>]*locationCity>(.*?)</[^>]*locationCity>', it)
            s_m = re.search(r'<[^>]*locationState>(.*?)</[^>]*locationState>', it)
            co_m = re.search(r'<[^>]*locationCountry>(.*?)</[^>]*locationCountry>', it)

            title = t_m.group(1).strip() if t_m else ""
            link = l_m.group(1).strip() if l_m else ""
            pub_d = d_m.group(1).strip() if d_m else ""
            desc = desc_m.group(1).strip() if desc_m else ""
            city = c_m.group(1).strip() if c_m else ""
            state = s_m.group(1).strip() if s_m else ""
            country = co_m.group(1).strip() if co_m else ""

            loc = f"{city}, {state}".strip(", ")
            if not loc:
                loc = country
            jid = link.rstrip("/").split("/")[-1] if link else str(hash(title))
            is_rem = "remote" in city.lower() or "remote" in title.lower() or is_us_location(loc, extra_text=title)
            extracted.append({
                "job_id": f"trakstar_{slug}_{jid}",
                "platform": "trakstar",
                "company_name": company_name,
                "company_slug": slug,
                "title": title,
                "location": loc,
                "is_us": 1 if is_rem else 0,
                "apply_url": link or f"https://{slug}.hire.trakstar.com/jobs/{jid}/",
                "department": "",
                "office": "Remote" if "remote" in city.lower() else "",
                "employment_type": "",
                "posted_at": parse_to_iso(pub_d),
                "updated_at": "",
                "raw_timestamp": pub_d,
                "content": clean_html(desc) if full_content else "",
                "extracted_at": now_iso,
            })
        if extracted:
            return 200, extracted

    # 2. Recruiterbox API fallback
    url_api = f"https://js.recruiterbox.com/v1/openings?client_name={slug}"
    status, data = await http.get_json(url_api)
    if status == 200 and isinstance(data, dict):
        openings = data.get("objects") or []
        for o in openings:
            jid = str(o.get("id") or "")
            title = (o.get("title") or "").strip()
            loc_obj = o.get("location") or {}
            loc = loc_obj.get("city", "") if isinstance(loc_obj, dict) else str(loc_obj)
            remote = o.get("allows_remote")
            created = o.get("created_on") or ""
            extracted.append({
                "job_id": f"trakstar_{slug}_{jid}",
                "platform": "trakstar",
                "company_name": company_name,
                "company_slug": slug,
                "title": title,
                "location": loc.strip(),
                "is_us": 1 if (remote or is_us_location(loc, extra_text=title)) else 0,
                "apply_url": o.get("hosted_url") or f"https://{slug}.hire.trakstar.com/jobs/fk0{jid}/",
                "department": (o.get("team") or {}).get("name", "") if isinstance(o.get("team"), dict) else "",
                "office": "Remote" if remote else "",
                "employment_type": o.get("position_type") or "",
                "posted_at": parse_to_iso(created),
                "updated_at": "",
                "raw_timestamp": str(created),
                "content": clean_html(o.get("description", "")) if full_content else "",
                "extracted_at": now_iso,
            })
        if extracted:
            return 200, extracted

    # 3. HTML parsing fallback
    url_html = f"https://{slug}.hire.trakstar.com"
    st, html = await http.get_text(url_html)
    if st == 200 and html:
        matches = re.findall(
            r'<a[^>]*href=[\"\'](/jobs/fk0([a-zA-Z0-9]+)/?)[\"\'][^>]*>([^<]+)</a>(?:.*?<span[^>]*class=[\"\']meta-item[^\"\']*location[^\"]*[\"\'][^>]*>([^<]+))?',
            html, re.DOTALL | re.I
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
                "is_us": 1 if is_us_location(loc_str, extra_text=t_clean) else 0,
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
        return 200, extracted
    return status if status else st, []


async def extract_fountain(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    url = f"https://apply.fountain.com/{slug}"
    status, html = await http.get_text(url)
    if status != 200 or not html:
        return status, []
    company_name = slug.replace("-", " ").title()
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()
    ld_jobs = extract_jsonld_job_postings(html)
    for j in ld_jobs:
        title = j.get("title", "").strip()
        loc_obj = j.get("jobLocation", {}).get("address", {}) if isinstance(j.get("jobLocation"), dict) else {}
        loc = f"{loc_obj.get('addressLocality', '')}, {loc_obj.get('addressRegion', '')}".strip(", ")
        u = j.get("url") or f"https://apply.fountain.com/{slug}"
        date_p = j.get("datePosted") or ""
        extracted.append({
            "job_id": f"fountain_{slug}_{hash(title + u)}",
            "platform": "fountain",
            "company_name": company_name,
            "company_slug": slug,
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
    return 200, extracted


_ICIMS_PASSWORD_FIELD = 'name="loginToAccessPortalPassword"'
_ICIMS_MAX_PAGES = 15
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
_TBE_MAX_PAGES = 25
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
_TE_MAX_PAGES = 20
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


async def extract_paycom(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    company_name = slug[:8].title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted = []

    # 1. SSR Portal shell embedding session JWT & regional Mantle host
    url_portal = f"https://www.paycomonline.net/v4/ats/web.php/portal/{slug}/jobs/1"
    st, html = await http.get_text(url_portal)
    if st == 200 and html and "Job board does not exist" not in html:
        jwt_m = re.search(r'"sessionJWT":"([^"]+)"', html)
        host_m = re.search(r'portal-applicant-tracking\.[a-z0-9-]+\.paycomonline\.net', html)
        if jwt_m and host_m:
            jwt = jwt_m.group(1)
            host = "https://" + host_m.group(0)
            search_url = f"{host}/api/ats/job-posting-previews/search"
            auth_hdrs = {"Authorization": jwt, "Locale": "en-US", "Content-Type": "application/json"}
            search_body = {
                "skip": 0,
                "take": 50,
                "filtersForQuery": {
                    "distanceFrom": 0,
                    "workEnvironments": [],
                    "positionTypes": [],
                    "educationLevels": [],
                    "categories": [],
                    "travelTypes": [],
                    "shiftTypes": [],
                    "otherFilters": [],
                    "keywordSearchText": "",
                    "location": "",
                    "sortOption": ""
                }
            }
            p_st, p_data = await http.post_json(search_url, search_body, headers=auth_hdrs)
            if p_st == 200 and isinstance(p_data, dict):
                previews = p_data.get("jobPostingPreviews") or []
                for p in previews:
                    jid = str(p.get("jobId") or "")
                    title = (p.get("jobTitle") or "").strip()
                    loc = (p.get("location") or "").strip()
                    rem_type = (p.get("remoteType") or "").strip()
                    is_rem = rem_type.lower() == "remote" or is_us_location(loc, extra_text=title)
                    created = p.get("startDate") or ""
                    extracted.append({
                        "job_id": f"paycom_{slug}_{jid}",
                        "platform": "paycom",
                        "company_name": company_name,
                        "company_slug": slug,
                        "title": title,
                        "location": loc,
                        "is_us": 1 if is_rem else 0,
                        "apply_url": f"https://www.paycomonline.net/v4/ats/web.php/portal/{slug}/jobs/{jid}",
                        "department": p.get("department") or "",
                        "office": "Remote" if rem_type.lower() == "remote" else "",
                        "employment_type": p.get("positionType") or "",
                        "posted_at": parse_to_iso(created),
                        "updated_at": "",
                        "raw_timestamp": str(created),
                        "content": clean_html(p.get("description", "")) if full_content else "",
                        "extracted_at": now_iso,
                    })
                if extracted:
                    if _is_garbage_company_name(company_name):
                        resolved_name = await _resolve_paycom_company_name(http, extracted[0].get("apply_url", ""), "")
                        if resolved_name:
                            for rec in extracted:
                                rec["company_name"] = resolved_name
                    return 200, extracted

    # 2. Legacy / fallback URL
    url_leg = f"https://www.paycomonline.net/v4/ats/web.php/jobs?clientkey={slug}"
    status, html_leg = await http.get_text(url_leg)
    if status == 200 and html_leg:
        ld_jobs = extract_jsonld_job_postings(html_leg)
        if ld_jobs:
            for j in ld_jobs:
                title = j.get("title", "").strip()
                loc_obj = j.get("jobLocation", {}).get("address", {}) if isinstance(j.get("jobLocation"), dict) else {}
                loc = f"{loc_obj.get('addressLocality', '')}, {loc_obj.get('addressRegion', '')}".strip(", ")
                u = j.get("url") or ""
                jid = u.split("jobs/")[1].split("?")[0] if "jobs/" in u else str(hash(title))
                date_p = j.get("datePosted") or ""
                extracted.append({
                    "job_id": f"paycom_{slug}_{jid}",
                    "platform": "paycom",
                    "company_name": company_name,
                    "company_slug": slug,
                    "title": title,
                    "location": loc,
                    "is_us": 1 if is_us_location(loc, extra_text=title) else 0,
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
            html_leg, re.DOTALL | re.I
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
                "job_id": f"paycom_{slug}_{jid}",
                "platform": "paycom",
                "company_name": company_name,
                "company_slug": slug,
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
        if extracted:
            return 200, extracted
    return 200 if extracted else (st or status), extracted


async def extract_paylocity(http: AsyncHTTPClient, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    company_name = slug[:8].title()
    now_iso = datetime.now(timezone.utc).isoformat()
    extracted = []

    # 1. Native All page embedding window.pageData Jobs array
    url_html = f"https://recruiting.paylocity.com/recruiting/jobs/All/{slug}"
    st, html = await http.get_text(url_html)
    if st == 200 and html:
        company_name = _paylocity_company_name(html, company_name)
        # Check window.pageData Jobs array
        m = re.search(r'"Jobs":\s*(\[.*?\])\s*,\s*"', html, re.DOTALL)
        if not m:
            m = re.search(r'window\.pageData\s*=\s*(\{.*?\});', html, re.DOTALL)
        if m:
            try:
                blob = json.loads(m.group(1))
                raw_jobs = blob if isinstance(blob, list) else (blob.get("Jobs") or [])
                for j in raw_jobs:
                    jid = str(j.get("JobId") or j.get("id") or "")
                    title = (j.get("JobTitle") or j.get("title") or "").strip()
                    loc_obj = j.get("JobLocation") or {} if isinstance(j.get("JobLocation"), dict) else {}
                    city = loc_obj.get("City") or ""
                    state = loc_obj.get("State") or ""
                    country = loc_obj.get("Country") or ""
                    loc_name = (j.get("LocationName") or "").strip()
                    loc = f"{city}, {state}".strip(", ") or loc_name or country
                    is_rem = bool(j.get("IsRemote")) or (j.get("IndeedRemoteType") in (1, 2)) or "remote" in loc_name.lower() or "remote" in title.lower()
                    pub_d = j.get("PublishedDate") or j.get("postedDate") or ""
                    extracted.append({
                        "job_id": f"paylocity_{slug}_{jid}",
                        "platform": "paylocity",
                        "company_name": company_name,
                        "company_slug": slug,
                        "title": title,
                        "location": loc,
                        "is_us": 1 if (is_rem or country in ("USA", "US", "United States") or is_us_location(loc, extra_text=title)) else 0,
                        "apply_url": f"https://recruiting.paylocity.com/recruiting/jobs/Details/{jid}/{slug}",
                        "department": j.get("Department") or j.get("department") or "",
                        "office": "Remote" if is_rem else "",
                        "employment_type": j.get("EmploymentType") or j.get("employmentType") or "",
                        "posted_at": parse_to_iso(pub_d),
                        "updated_at": "",
                        "raw_timestamp": str(pub_d),
                        "content": clean_html(j.get("Description", "")) if full_content else "",
                        "extracted_at": now_iso,
                    })
                if extracted:
                    return 200, extracted
            except Exception:
                pass

        # Fallback to jsonld if present
        ld_jobs = extract_jsonld_job_postings(html)
        for j in ld_jobs:
            title = j.get("title", "").strip()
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

    # 1. Dayforce Geo Search API with CSRF token (paginated)
    csrf_st, csrf_data = await http.get_json("https://jobs.dayforcehcm.com/api/auth/csrf")
    csrf_token = csrf_data.get("csrfToken") if (csrf_st == 200 and isinstance(csrf_data, dict)) else ""

    headers = {"X-CSRF-TOKEN": csrf_token, "Content-Type": "application/json"} if csrf_token else {"Content-Type": "application/json"}
    search_url = f"https://jobs.dayforcehcm.com/api/geo/{tenant}/jobposting/search"
    st = 0
    offset = 0
    max_pages = 20  # up to 500 postings per board
    for _ in range(max_pages):
        body = {
            "clientNamespace": tenant,
            "jobBoardCode": site,
            "cultureCode": culture,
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
            has_us = False
            for a in loc_list:
                if isinstance(a, dict):
                    cc = str(a.get("isoCountryCode") or "").upper()
                    if cc == "US":
                        has_us = True
                    parts = [a.get("cityName", ""), a.get("stateCode", ""), a.get("isoCountryCode", "")]
                    loc_strs.append(", ".join([pt for pt in parts if pt]))
            loc = "; ".join(loc_strs)
            is_us = has_us or is_us_location(loc, extra_text=title)
            created = p.get("postingStartTimestampUTC") or ""
            apply_u = f"https://jobs.dayforcehcm.com/{culture}/{tenant}/{site}/jobs/{jid}"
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
                "employment_type": "",
                "posted_at": parse_to_iso(created),
                "updated_at": "",
                "raw_timestamp": str(created),
                "content": clean_html(p.get("jobDescription", ""))[:12000],
                "extracted_at": now_iso,
            })
        max_count = int(res.get("maxCount") or 0)
        offset += len(postings)
        if offset >= max_count:
            break
    if extracted or st == 200:
        return 200, extracted

    # 2. HTML scraping fallback
    url_html = f"https://jobs.dayforcehcm.com/{culture}/{tenant}/{site}"
    st_h, html = await http.get_text(url_html)
    if st_h == 200 and html:
        matches = re.findall(
            r'href=[\"\'](/[^/]+/[^/]+/[^/]+/jobs/(\d+))[\"\'][^>]*>([^<]+)</a>',
            html, re.I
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
    extracted = []

    # If guid is missing, try discovering from tenant page
    if not guid:
        for try_host in (host, "recruiting.ultipro.com"):
            st, html = await http.get_text(f"https://{try_host}/{tenant}")
            if st == 200 and html:
                m = re.search(r'/JobBoard/([a-zA-Z0-9-]+)', html)
                if m:
                    guid = m.group(1)
                    host = try_host
                    break

    # If we have guid, use LoadSearchResults JSON API
    if guid:
        search_url = f"https://{host}/{tenant}/JobBoard/{guid}/JobBoardView/LoadSearchResults"
        body = {"opportunitySearch": {"Top": 50, "Skip": 0}}
        st, data = await http.post_json(search_url, body)
        if st == 200 and isinstance(data, dict):
            opps = data.get("opportunities") or []
            for o in opps:
                jid = str(o.get("Id") or "")
                title = (o.get("Title") or "").strip()
                locs = o.get("Locations") or []
                loc_str = ""
                if locs and isinstance(locs, list):
                    l_first = locs[0] if isinstance(locs[0], dict) else {}
                    addr = l_first.get("Address") or {} if isinstance(l_first.get("Address"), dict) else {}
                    city = addr.get("City") or ""
                    state = (addr.get("State") or {}).get("Name", "") if isinstance(addr.get("State"), dict) else ""
                    country = (addr.get("Country") or {}).get("Name", "") if isinstance(addr.get("Country"), dict) else ""
                    parts = [city, state, country]
                    loc_str = ", ".join([p for p in parts if p]) or (l_first.get("LocalizedName") or "")
                created = o.get("PostedDate") or ""
                desc = o.get("BriefDescription") or ""
                apply_u = f"https://{host}/{tenant}/JobBoard/{guid}/OpportunityDetail?opportunityId={jid}"
                is_rem = "remote" in title.lower() or "remote" in loc_str.lower() or is_us_location(loc_str, extra_text=title)
                extracted.append({
                    "job_id": f"ukg_{tenant}_{jid}",
                    "platform": "ukg",
                    "company_name": company_name,
                    "company_slug": tenant,
                    "title": title,
                    "location": loc_str,
                    "is_us": 1 if is_rem else 0,
                    "apply_url": apply_u,
                    "department": "",
                    "office": "Remote" if "remote" in loc_str.lower() else "",
                    "employment_type": "",
                    "posted_at": parse_to_iso(created),
                    "updated_at": "",
                    "raw_timestamp": str(created),
                    "content": clean_html(desc) if full_content else "",
                    "extracted_at": now_iso,
                })
            if extracted:
                if _is_garbage_company_name(company_name):
                    for o in opps[:3]:
                        org = _extract_org_from_text(o.get("BriefDescription") or "")
                        if org:
                            for rec in extracted:
                                rec["company_name"] = org
                            break
                return 200, extracted

    # Fallback to HTML scraping
    url_html = f"https://{host}/{tenant}/JobBoard"
    st_h, html = await http.get_text(url_html)
    if st_h == 200 and html:
        matches = re.findall(
            r'href=[\"\'](/[^/]+/JobBoard/[^/]+/OpportunityDetail\?opportunityId=([a-zA-Z0-9_-]+))[\"\'][^>]*>([^<]+)</a>',
            html, re.I
        )
        seen = set()
        for path, jid, title in matches:
            if jid in seen:
                continue
            seen.add(jid)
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


_SF_MAX_JOBS = 500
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


async def extract_workday(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """
    Extracts live jobs from Workday via CXS REST API (https://{host}/wday/cxs/{company}/{site}/jobs).
    Supports either full board_url or tenant/instance/site slug formats.
    """
    api_url = None
    company_slug = slug_or_url
    host = ""
    site = ""
    company_name = slug_or_url.split("/")[0].title()

    if slug_or_url.startswith("http"):
        parsed = urlparse(slug_or_url)
        host = parsed.netloc
        site = parsed.path.strip("/")
        company = host.split(".")[0]
        company_slug = company
        company_name = company.replace("-", " ").title()
        api_url = f"https://{host}/wday/cxs/{company}/{site}/jobs"
    elif "/" in slug_or_url:
        parts = slug_or_url.strip("/").split("/")
        if len(parts) >= 3:
            company, instance, site = parts[0], parts[1], parts[2]
            host = f"{company}.{instance}.myworkdayjobs.com"
            company_slug = company
            company_name = company.replace("-", " ").title()
            api_url = f"https://{host}/wday/cxs/{company}/{site}/jobs"
        elif len(parts) == 2:
            company, site = parts[0], parts[1]
            host = f"{company}.myworkdayjobs.com"
            company_slug = company
            company_name = company.replace("-", " ").title()
            api_url = f"https://{host}/wday/cxs/{company}/{site}/jobs"
    else:
        company = slug_or_url
        site = "external"
        host = f"{company}.myworkdayjobs.com"
        company_slug = company
        company_name = company.replace("-", " ").title()
        api_url = f"https://{host}/wday/cxs/{company}/{site}/jobs"

    status, data = await http.post_json(api_url, {"appliedFacets": {}, "limit": 20, "offset": 0})
    if status != 200 or not isinstance(data, dict):
        return status, []

    postings = data.get("jobPostings") or []
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for p in postings:
        title = p.get("title", "").strip()
        loc = p.get("locationsText") or ""
        bullets = p.get("bulletFields") or []
        if not loc and len(bullets) > 1:
            loc = bullets[1]
        ext_path = p.get("externalPath") or ""
        job_id = ext_path.split("_")[-1] if "_" in ext_path else str(hash(title))
        apply_url = f"https://{host}/{site}{ext_path}" if host and site else ext_path
        date_p = p.get("postedOn") or ""

        extracted.append({
            "job_id": f"workday_{company_slug}_{job_id}",
            "platform": "workday",
            "company_name": company_name,
            "company_slug": company_slug,
            "title": title,
            "location": loc,
            "is_us": 1 if is_us_location(loc, extra_text=title) else 0,
            "apply_url": apply_url,
            "department": "",
            "office": "",
            "employment_type": "",
            "posted_at": parse_to_iso(date_p),
            "updated_at": "",
            "raw_timestamp": str(date_p),
            "content": "",
            "extracted_at": now_iso,
        })

    return 200, extracted


async def extract_adp(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """
    Extracts live jobs from ADP Workforce Now public recruitment API.
    Handles slug as cid, cid/ccId, or full recruitment board URL.
    """
    raw = slug_or_url.strip()
    cid = raw
    ccid = None
    if "cid=" in raw:
        qs = parse_qs(urlparse(raw).query)
        cid = qs.get("cid", [raw])[0]
        ccid = qs.get("ccId", [None])[0]
    elif "/" in raw:
        parts = raw.split("/", 1)
        cid = parts[0]
        ccid = parts[1]

    api_url = f"https://workforcenow.adp.com/mascsr/default/careercenter/public/events/staffing/v1/job-requisitions?cid={cid}&lang=en_US&$top=100&$skip=0"
    if ccid:
        api_url += f"&ccId={ccid}"

    status, data = await http.get_json(api_url)
    if status != 200 or not isinstance(data, dict):
        return status, []

    items = data.get("jobRequisitions") or []
    extracted = []
    now_iso = datetime.now(timezone.utc).isoformat()
    first_item_id = str(items[0].get("itemID") or "") if items else ""
    company_name = await _resolve_adp_company_name(http, cid, ccid, first_item_id) if items else cid

    for item in items:
        item_id = str(item.get("itemID") or "")
        title = (item.get("requisitionTitle") or "").strip()
        locations = [
            loc.get("nameCode", {}).get("shortName", "")
            for loc in item.get("requisitionLocations", [])
            if isinstance(loc, dict)
        ]
        loc_str = "; ".join(filter(None, locations))
        post_date = item.get("postDate") or ""

        pay = item.get("payGradeRange") or {}
        min_rate = (pay.get("minimumRate") or {}).get("amountValue")
        max_rate = (pay.get("maximumRate") or {}).get("amountValue")
        curr = (pay.get("minimumRate") or {}).get("currencyCode") or (pay.get("maximumRate") or {}).get("currencyCode") or "USD"

        job_url = f"https://workforcenow.adp.com/mascsr/default/mdf/recruitment/recruitment.html?cid={cid}&jobId={item_id}&lang=en_US"
        if ccid:
            job_url += f"&ccId={ccid}"

        content_raw = ""
        if full_content and item_id:
            detail_url = f"https://workforcenow.adp.com/mascsr/default/careercenter/public/events/staffing/v1/job-requisitions/{item_id}?cid={cid}&lang=en_US"
            d_status, d_data = await http.get_json(detail_url)
            if d_status == 200 and isinstance(d_data, dict):
                content_raw = d_data.get("requisitionDescription") or ""

        job_rec = {
            "job_id": f"adp_{cid}_{item_id}",
            "platform": "adp",
            "company_name": company_name,
            "company_slug": cid,
            "title": title,
            "location": loc_str,
            "is_us": 1 if is_us_location(loc_str, extra_text=title) else 0,
            "apply_url": job_url,
            "department": "",
            "office": "",
            "employment_type": "",
            "posted_at": parse_to_iso(post_date),
            "updated_at": parse_to_iso(post_date),
            "raw_timestamp": str(post_date),
            "content": clean_html(content_raw) if full_content else "",
            "extracted_at": now_iso,
        }
        if min_rate is not None or max_rate is not None:
            job_rec["salary_min"] = min_rate
            job_rec["salary_max"] = max_rate
            job_rec["salary_currency"] = curr

        extracted.append(job_rec)

    return status, extracted


async def extract_oracle_cloud(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract jobs from Oracle Cloud HCM (recruitingCEJobRequisitions) or Taleo fallback."""
    if "taleo.net" in slug_or_url.lower():
        return await extract_taleo(http, slug_or_url, full_content)
    clean = slug_or_url.strip().rstrip("/")
    if clean.startswith("http"):
        m = re.match(r"https?://([^/]+)/hcmUI/CandidateExperience/(?:[a-z-]+/)?sites/([^/?#]+)", clean, re.I)
        if not m:
            return 0, []
        host, site = m.group(1), m.group(2)
    elif "/" in clean:
        host, _, site = clean.partition("/")
    else:
        return 0, []

    extracted: List[Dict[str, Any]] = []
    offset = 0
    total = 0
    last_status = 200
    while offset <= 2000:
        url = (
            f"https://{host}/hcmRestApi/resources/latest/recruitingCEJobRequisitions"
            f"?onlyData=true&expand=requisitionList.secondaryLocations,requisitionList.workLocation"
            f"&finder=findReqs;siteNumber={site},limit=100,offset={offset},sortBy=POSTING_DATES_DESC"
        )
        status, text = await http.fetch_text(url, accept="application/json")
        last_status = status
        if status != 200 or not text:
            break
        try:
            data = json.loads(text)
        except Exception:
            break
        items = data.get("items") or []
        if not items:
            break
        page = items[0]
        total = int(page.get("TotalJobsCount") or total or 0)
        batch = page.get("requisitionList") or []
        if not batch:
            break
        for p in batch:
            jid = str(p.get("Id") or "")
            title = (p.get("Title") or "").strip()
            if not jid or not title:
                continue
            loc = (p.get("PrimaryLocation") or "").strip()
            posted_iso = parse_to_iso(p.get("PostedDate"))
            raw_ts = str(p.get("PostedDate") or "")
            extracted.append({
                "job_id": f"oracle:{host}/{site}:{jid}",
                "platform": "oracle",
                "company_slug": f"{host}/{site}",
                "title": title,
                "location": loc,
                "apply_url": f"https://{host}/hcmUI/CandidateExperience/en/sites/{site}/job/{jid}",
                "department": p.get("JobFamily") or "",
                "office": loc,
                "employment_type": "",
                "posted_at": posted_iso,
                "updated_at": posted_iso,
                "raw_timestamp": raw_ts,
                "content": p.get("ShortDescriptionStr") or "",
                "date_source": "oracle_hcm_api",
            })
        offset += len(batch)
        if total and offset >= total:
            break
    return last_status, extracted


async def extract_eightfold(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract jobs from Eightfold AI (/api/apply/v2/jobs)."""
    host = urlparse(slug_or_url).netloc if slug_or_url.startswith("http") else slug_or_url.strip().rstrip("/")
    if not host:
        return 0, []
    extracted: List[Dict[str, Any]] = []
    start = 0
    last_status = 200
    domain_param = host.split(".")[0]
    while start < 1000:
        url = f"https://{host}/api/apply/v2/jobs?domain={domain_param}&start={start}&num=50&sort_by=newest"
        status, text = await http.fetch_text(url, accept="application/json")
        last_status = status
        if status != 200 or not text:
            break
        try:
            data = json.loads(text)
        except Exception:
            break
        positions = data.get("positions") or []
        if not positions:
            break
        for p in positions:
            jid = str(p.get("id") or "")
            title = (p.get("name") or "").strip()
            if not jid or not title:
                continue
            loc = ", ".join(p.get("locations") or []) if isinstance(p.get("locations"), list) else str(p.get("location") or "")
            posted_iso = parse_to_iso(p.get("t_create") or p.get("posted_ts"))
            raw_ts = str(p.get("t_create") or p.get("posted_ts") or "")
            extracted.append({
                "job_id": f"eightfold:{host}:{jid}",
                "platform": "eightfold",
                "company_slug": host,
                "title": title,
                "location": loc,
                "apply_url": p.get("canonicalPositionUrl") or f"https://{host}/careers/job/{jid}",
                "department": p.get("department") or "",
                "office": loc,
                "employment_type": p.get("type") or "",
                "posted_at": posted_iso,
                "updated_at": posted_iso,
                "raw_timestamp": raw_ts,
                "content": p.get("job_description") or "",
                "date_source": "eightfold_api",
            })
        start += len(positions)
        if len(positions) < 50:
            break
    return last_status, extracted


async def extract_phenom(http: AsyncHTTPClient, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract jobs from Phenom People career sites via phApp.ddo or JSON-LD."""
    url = slug_or_url if slug_or_url.startswith("http") else f"https://{slug_or_url}/global/en/search-results"
    host = urlparse(url).netloc
    status, text = await http.fetch_text(url)
    if status != 200 or not text:
        return status, []
    extracted: List[Dict[str, Any]] = []
    for jld in extract_jsonld_job_postings(text):
        title = (jld.get("title") or "").strip()
        if not title:
            continue
        loc = ""
        jl = jld.get("jobLocation")
        if isinstance(jl, dict):
            addr = jl.get("address") or {}
            loc = ", ".join(str(addr.get(k) or "") for k in ("addressLocality", "addressRegion", "addressCountry") if addr.get(k))
        posted_iso = parse_to_iso(jld.get("datePosted"))
        raw_ts = str(jld.get("datePosted") or "")
        job_url = jld.get("url") or url
        extracted.append({
            "job_id": f"phenom:{host}:{hash(job_url) & 0xffffffff}",
            "platform": "phenom",
            "company_slug": host,
            "title": title,
            "location": loc,
            "apply_url": job_url,
            "department": "",
            "office": loc,
            "employment_type": str(jld.get("employmentType") or ""),
            "posted_at": posted_iso,
            "updated_at": posted_iso,
            "raw_timestamp": raw_ts,
            "content": jld.get("description") or "",
            "date_source": "phenom_jsonld",
        })
    return status, extracted


PLATFORM_HANDLERS = {
    # Tier 1 & 2 Modern ATS
    "adp": extract_adp,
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
            m = re.search(r"lever\.co/([^/]+)/([a-f0-9-]+)", url)
            if m:
                api = f"https://api.lever.co/v0/postings/{m.group(1)}/{m.group(2)}"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    ts = parse_to_iso(data.get("createdAt") or "")
                    if ts:
                        meta["posted_at"] = ts
                    desc = data.get("descriptionPlain") or data.get("description", "")
                    for lst in data.get("lists", []):
                        desc += "\n" + (lst.get("text", "") or "") + "\n" + (lst.get("content", "") or "")
                    if len(desc) > 50:
                        return html.unescape(desc), meta

        if "smartrecruiters.com" in url:
            m = re.search(r"smartrecruiters\.com/([^/]+)/(\d+)", url)
            if m:
                api = f"https://api.smartrecruiters.com/v1/companies/{m.group(1)}/postings/{m.group(2)}"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    ts = parse_to_iso(data.get("releasedDate") or "")
                    if ts:
                        meta["posted_at"] = ts
                    sec = data.get("jobAd", {}).get("sections", {})
                    desc = (sec.get("jobDescription", {}).get("text", "") or "") + "\n" + (sec.get("qualifications", {}).get("text", "") or "")
                    if len(desc) > 50:
                        return html.unescape(desc), meta

        if "workforcenow.adp.com" in url:
            m_cid = re.search(r"cid=([^&]+)", url)
            m_jid = re.search(r"jobId=([^&]+)", url)
            if m_cid and m_jid:
                api = f"https://workforcenow.adp.com/mascsr/default/careercenter/public/events/staffing/v1/job-requisitions/{m_jid.group(1)}?cid={m_cid.group(1)}&lang=en_US"
                st, data = await http.get_json(api)
                if st == 200 and isinstance(data, dict):
                    ts = parse_to_iso(data.get("postDate") or data.get("postedDate") or "")
                    if ts:
                        meta["posted_at"] = ts
                    desc = data.get("requisitionDescription") or ""
                    if len(desc) > 50:
                        return html.unescape(desc), meta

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
                    if info.get("startDate") or info.get("postedOn"):
                        ts = parse_to_iso(info.get("startDate") or info.get("postedOn") or "")
                        if ts:
                            meta["posted_at"] = ts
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
                        meta["salary_currency"] = data.get("salary_currency_iso_code") or "USD"
                        per = _norm_unit(data.get("salary_frequency"))
                        if per:
                            meta["salary_period"] = per
                    ts = parse_to_iso(data.get("published") or "")
                    if ts:
                        meta["posted_at"] = ts
                    desc = "\n".join(str(data.get(k) or "") for k in ("description", "requirements", "benefits"))
                    if len(desc) > 50:
                        return html.unescape(desc), meta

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
                            emp = emp.get("label") or emp.get("name") or ""
                        if emp:
                            meta["employment_type"] = str(emp)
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
                        meta["salary_currency"] = u_data.get("CompensationCurrencyCode") or "USD"
                        meta["salary_period"] = "year"
                    elif u_data.get("CompensationHourlyMinimum") or u_data.get("CompensationHourlyMaximum"):
                        meta["salary_min"] = u_data.get("CompensationHourlyMinimum")
                        meta["salary_max"] = u_data.get("CompensationHourlyMaximum")
                        meta["salary_currency"] = u_data.get("CompensationCurrencyCode") or "USD"
                        meta["salary_period"] = "hour"
                    elif isinstance(u_data.get("PayRange"), dict):
                        pr = u_data["PayRange"]
                        pmin, pmax = pr.get("PayRangeMinimum"), pr.get("PayRangeMaximum")
                        if pmin is not None or pmax is not None:
                            meta["salary_min"] = pmin
                            meta["salary_max"] = pmax
                            meta["salary_currency"] = u_data.get("PayRangeCurrencyCode") or u_data.get("CompensationCurrencyCode") or "USD"
                    elif isinstance(u_data.get("PayRange"), str) and u_data["PayRange"].strip():
                        meta["salary"] = u_data["PayRange"].strip()
                    if len(desc) > 50:
                        return html.unescape(desc), meta
                except Exception:
                    pass

        for m in re.finditer(r"<script[^>]*>(.*?)</script>", html_text, re.DOTALL | re.IGNORECASE):
            s_body = m.group(1).strip()
            if "JobPosting" in s_body and ("@context" in s_body or "schema.org" in s_body):
                try:
                    data = json.loads(s_body)
                    if isinstance(data, list):
                        data = data[0]
                    if isinstance(data, dict):
                        if "@graph" in data and isinstance(data["@graph"], list):
                            for node in data["@graph"]:
                                if isinstance(node, dict) and node.get("@type") == "JobPosting":
                                    data = node
                                    break
                        if data.get("@type") == "JobPosting":
                            desc = data.get("description") or ""
                            raw_dp = str(data.get("datePosted") or "").strip()
                            ts = parse_to_iso(re.sub(r"\.\d+$", "", raw_dp)) if raw_dp else ""
                            if ts:
                                meta["posted_at"] = ts
                            if data.get("employmentType"):
                                emp_v = data["employmentType"]
                                meta["employment_type"] = str(emp_v[0] if isinstance(emp_v, list) and emp_v else emp_v)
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
                            bs = data.get("baseSalary")
                            if isinstance(bs, dict) and isinstance(bs.get("value"), dict):
                                val = bs["value"]
                                meta["salary_min"] = val.get("minValue")
                                meta["salary_max"] = val.get("maxValue")
                                meta["salary_currency"] = bs.get("currency", "USD")
                                per = _norm_unit(val.get("unitText"))
                                if per:
                                    meta["salary_period"] = per
                            if len(desc) > 50:
                                return html.unescape(desc), meta
                except Exception:
                    pass

        if HAS_BS4:
            soup = BeautifulSoup(html_text[:160000], "html.parser")
            for tag in soup(["script", "style", "nav", "footer", "header", "noscript"]):
                tag.decompose()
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
    """Delegates to unified enrich_jobs.enrich_record() (jd-v10, zero fabrication)."""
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
    from enrich_jobs import enrich_record as _unified_enrich
    return _unified_enrich(out)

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
                if ats in ("adp", "ukg", "dayforce", "icims", "successfactors", "sapsuccessfactor", "sapsuccessfactors", "taleo", "oracletaleo") and board_url:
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
                        res = await asyncio.wait_for(handler(http, slug, fetch_content), timeout=16.0)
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
                        if not has_desc or not job_item.get("posted_at"):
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
                            if extra_meta.get("posted_at") and not job_item.get("posted_at"):
                                job_item["posted_at"] = extra_meta["posted_at"]
                                job_item["date_source"] = "json_ld"
                            for mk in ("education", "employment_type", "work_mode", "department", "location", "salary"):
                                if extra_meta.get(mk) and not job_item.get(mk):
                                    job_item[mk] = extra_meta[mk]
                                    if mk == "location":
                                        job_item["is_us"] = 1 if is_us_location(extra_meta[mk], extra_text=job_item.get("title") or "") else 0
                            if extra_meta.get("salary_min") and not job_item.get("salary_min"):
                                job_item["salary_min"] = extra_meta["salary_min"]
                                job_item["salary_max"] = extra_meta["salary_max"]
                                job_item["salary_currency"] = extra_meta.get("salary_currency", "USD")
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
