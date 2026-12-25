"""Mocked unit tests for upgraded ATS extractors and shared helpers in extract_live_jobs.py."""
import base64
import csv
import json
import os
import tempfile
import unittest
from urllib.parse import parse_qs, urlparse

import extract_live_jobs as elj


class FakeHTTP:
    """Deterministic async mock matching AsyncHTTPClient's interface."""

    def __init__(self, routes=None):
        self.routes = routes or []
        self.calls = []

    def _match(self, method, url, json_data=None):
        self.calls.append((method.upper(), url, json_data))
        for handler in self.routes:
            res = handler(method.upper(), url, json_data)
            if res is not None:
                return res
        return None

    async def get_json(self, url, headers=None, max_retries=2):
        res = self._match("GET", url)
        if res is None:
            return 404, None
        st, body, _ = res
        if isinstance(body, (dict, list)):
            return st, body
        if st == 200 and isinstance(body, str) and body:
            return 200, json.loads(body)
        return st, None

    async def get_text(self, url, headers=None, max_retries=2):
        res = self._match("GET", url)
        if res is None:
            return 404, None
        st, body, _ = res
        return st, (json.dumps(body) if isinstance(body, (dict, list)) else body)

    async def post_json(self, url, json_data, headers=None, max_retries=2):
        res = self._match("POST", url, json_data=json_data)
        if res is None:
            return 404, None
        st, body, _ = res
        if isinstance(body, (dict, list)):
            return st, body
        if st == 200 and isinstance(body, str) and body:
            return 200, json.loads(body)
        return st, None

    async def request_raw(self, method, url, *, headers=None, json_data=None, follow_redirects=True, max_bytes=4_000_000):
        res = self._match(method, url, json_data=json_data)
        if res is None:
            return 404, "", {}
        st, body, hdrs = res
        text = json.dumps(body) if isinstance(body, (dict, list)) else (body or "")
        return st, text, {k.lower(): v for k, v in (hdrs or {}).items()}

    async def get_with_cookies(self, url, headers=None):
        st, body, hdrs = await self.request_raw("GET", url, headers=headers)
        cookies = {}
        raw_sc = hdrs.get("set-cookie", "")
        if raw_sc:
            for part in raw_sc.split(";"):
                if "=" in part and part.split("=", 1)[0].strip().lower() not in ("path", "httponly", "secure"):
                    k, v = part.split("=", 1)
                    cookies[k.strip()] = v.strip()
        return st, body, hdrs, cookies


def _make_jwt(payload):
    hdr = base64.urlsafe_b64encode(b'{"alg":"none"}').rstrip(b"=").decode()
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=").decode()
    return f"{hdr}.{body}.sig"


class TestSharedHelpers(unittest.TestCase):
    def test_parse_to_iso_epoch_sec_and_ms_and_buckets(self):
        iso_sec = elj.parse_to_iso(1700000000)
        iso_ms = elj.parse_to_iso(1700000000000)
        self.assertTrue(iso_sec.startswith("2023-11-14T22:13:20"), iso_sec)
        self.assertTrue(iso_ms.startswith("2023-11-14T22:13:20"), iso_ms)
        self.assertEqual(elj.parse_to_iso("Posted 30+ Days Ago"), "")
        self.assertTrue(elj.parse_to_iso("2026-10-01 12:00:00 UTC").startswith("2026-10-01T12:00:00"))

    def test_is_us_job_blocks_foreign_remote(self):
        self.assertFalse(elj._is_us_job("Remote, Germany"))
        self.assertFalse(elj._is_us_job("Remote - London, UK"))
        self.assertFalse(elj._is_us_job("Remote", country_code="DE"))
        self.assertTrue(elj._is_us_job("Austin, TX"))
        self.assertTrue(elj._is_us_job("Remote, United States"))
        self.assertTrue(elj._is_us_job("Remote", country_code="US"))

    def test_load_companies_preserves_board_urls(self):
        rows = [
            {"ats_id": "cornerstone", "slug": "acme", "board_url": "https://acme.csod.com/ux/ats/careersite/5/home"},
            {"ats_id": "lever", "slug": "eu-co", "board_url": "https://jobs.eu.lever.co/eu-co"},
            {"ats_id": "lever", "slug": "us-co", "board_url": "https://jobs.lever.co/us-co"},
            {"ats_id": "recruitee", "slug": "custom", "board_url": "https://careers.custom.io/"},
            {"ats_id": "recruitee", "slug": "std", "board_url": "https://std.recruitee.com"},
            {"ats_id": "oracle", "slug": "h.fa.us2.oraclecloud.com/CX_1", "board_url": "https://h.fa.us2.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1/requisitions"},
            {"ats_id": "eightfold", "slug": "paypal.eightfold.ai", "board_url": "https://paypal.eightfold.ai"},
            {"ats_id": "phenom", "slug": "jobs.arla.com", "board_url": "https://jobs.arla.com"},
        ]
        with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, newline="") as tf:
            writer = csv.DictWriter(tf, fieldnames=["ats_id", "slug", "board_url"])
            writer.writeheader()
            writer.writerows(rows)
            path = tf.name
        try:
            loaded = dict((f"{p}:{i}", s) for i, (p, s) in enumerate(elj.load_companies(path, "greenhouse")))
            self.assertEqual(loaded["cornerstone:0"], "https://acme.csod.com/ux/ats/careersite/5/home")
            self.assertEqual(loaded["lever:1"], "https://jobs.eu.lever.co/eu-co")
            self.assertEqual(loaded["lever:2"], "us-co")
            self.assertEqual(loaded["recruitee:3"], "https://careers.custom.io/")
            self.assertEqual(loaded["recruitee:4"], "std")
            self.assertTrue(loaded["oracle:5"].startswith("https://"))
            self.assertEqual(loaded["eightfold:6"], "https://paypal.eightfold.ai")
            self.assertEqual(loaded["phenom:7"], "https://jobs.arla.com")
        finally:
            os.unlink(path)


class TestATSExtractors(unittest.IsolatedAsyncioTestCase):
    async def test_bamboohr_json_embed2_and_detail(self):
        def route(method, url, data):
            if url.endswith("/jobs/embed2.php"):
                return (200, {
                    "departments": [{
                        "label": "Engineering",
                        "positions": [{
                            "id": "42",
                            "name": "Backend Engineer",
                            "location": "Austin, Texas, United States",
                        }],
                    }]
                }, {"content-type": "application/json"})
            if url.endswith("/careers/42/detail"):
                return (200, {"result": {"jobOpening": {"description": "<p>Build distributed systems in Python.</p>", "datePosted": "2026-10-01"}}}, {})
            return None

        st, jobs = await elj.extract_bamboohr(FakeHTTP([route]), "acme", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["title"], "Backend Engineer")
        self.assertEqual(jobs[0]["department"], "Engineering")
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertIn("Build distributed systems", jobs[0]["content"])

    async def test_bamboohr_html_embed2(self):
        html_body = (
            '<div id="bhrDepartmentID_1" class="BambooHR-ATS-Department-Item">'
            '<div class="BambooHR-ATS-Department-Header">Sales</div>'
            '<li id="bhrPositionID_99" class="BambooHR-ATS-Jobs-Item">'
            '<a href="https://acme.bamboohr.com/careers/99">Account Executive</a>'
            '<span class="BambooHR-ATS-Location">Chicago, IL</span>'
            '</li></div>'
        )
        st, jobs = await elj.extract_bamboohr(FakeHTTP([lambda m, u, d: (200, html_body, {"content-type": "text/html"}) if "embed2.php" in u else None]), "acme", False)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["title"], "Account Executive")
        self.assertIn("Chicago", jobs[0]["location"])

    async def test_lever_eu_lists_and_salary_range(self):
        def route(method, url, data):
            if method == "HEAD" and "jobs.eu.lever.co/eu-co" in url:
                return (200, "", {})
            if "api.eu.lever.co/v0/postings/eu-co" in url:
                return (200, [{
                    "id": "abc-123",
                    "text": "Staff Engineer",
                    "description": "<p>Intro section.</p>",
                    "descriptionPlain": "Intro only",
                    "lists": [{"text": "Requirements", "content": "<li>Python expertise</li>"}],
                    "categories": {"team": "Core", "location": "Berlin", "allLocations": ["Berlin", "Munich"], "commitment": "Full-time"},
                    "salaryRange": {"min": 90000, "max": 120000, "currency": "EUR", "interval": "per-year-salary"},
                    "hostedUrl": "https://jobs.eu.lever.co/eu-co/abc-123",
                    "createdAt": 1700000000000,
                    "country": "DE",
                }], {})
            return None

        st, jobs = await elj.extract_lever(FakeHTTP([route]), "https://jobs.eu.lever.co/eu-co", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        j = jobs[0]
        self.assertIn("Requirements", j["content"])
        self.assertIn("Python expertise", j["content"])
        self.assertEqual((j["salary_min"], j["salary_max"], j["salary_currency"], j["salary_period"]), (90000, 120000, "EUR", "year"))
        self.assertEqual(j["is_us"], 0)
        self.assertIn("Munich", j["location"])

        # Dead board: API serves postings, HEAD board page returns 404
        def dead_route(method, url, data):
            if method == "HEAD" and "jobs.eu.lever.co/eu-co" in url:
                return (404, "", {})
            if "api.eu.lever.co/v0/postings/eu-co" in url:
                return (200, [{"id": "x", "text": "Ghost"}], {})
            return None
        st_d, jobs_d = await elj.extract_lever(FakeHTTP([dead_route]), "https://jobs.eu.lever.co/eu-co", False)
        self.assertEqual((st_d, jobs_d), (404, []))

    async def test_ashby_embed_fallback_and_comp_tiers(self):
        app_data = {
            "organization": {"name": "Acme AI"},
            "jobBoard": {
                "jobPostings": [{
                    "id": "p1",
                    "title": "ML Engineer",
                    "locationName": "Remote",
                    "secondaryLocations": [{"locationName": "Berlin, Germany"}],
                    "compensationTierSummary": "$150K - $200K",
                    "isRemote": True,
                }],
            }
        }
        def route(method, url, data):
            if "api.ashbyhq.com" in url:
                return (404, "Not found", {})
            if "jobs.ashbyhq.com/acme?embed=js" in url:
                return (200, f"window.__appData = {json.dumps(app_data)};", {})
            return None

        st, jobs = await elj.extract_ashby(FakeHTTP([route]), "acme", False)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["company_name"], "Acme AI")
        self.assertEqual(jobs[0]["is_us"], 0)

    async def test_smartrecruiters_pagination_and_function(self):
        def route(method, url, data):
            qs = parse_qs(urlparse(url).query)
            off = int(qs.get("offset", ["0"])[0])
            if off == 0:
                return (200, {
                    "totalFound": 101,
                    "content": [{
                        "id": str(i),
                        "name": f"Role {i}",
                        "location": {"city": "New York", "region": "NY", "country": "us", "remote": (i == 0)},
                        "function": {"label": "Engineering"},
                        "releasedDate": "2026-10-01T00:00:00Z",
                    } for i in range(100)],
                }, {})
            return (200, {
                "totalFound": 101,
                "content": [{
                    "id": "100",
                    "name": "Role 100",
                    "location": {"city": "Austin", "region": "TX", "country": "us", "hybrid": True},
                    "function": {"label": "Product"},
                    "releasedDate": "2026-10-02T00:00:00Z",
                }],
            }, {})

        st, jobs = await elj.extract_smartrecruiters(FakeHTTP([route]), "acme", False)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 101)
        self.assertEqual(jobs[0]["department"], "Engineering")
        self.assertEqual(jobs[0]["work_mode"], "Remote")
        self.assertEqual(jobs[100]["work_mode"], "Hybrid")

    async def test_workable_details_and_dedup_merge(self):
        payload = {
            "name": "Workable Co",
            "jobs": [
                {"shortcode": "ABC", "title": "Engineer", "city": "NYC", "country": "United States", "workplace": "remote", "description": "<p>Desc</p>", "requirements": "<p>Req</p>", "benefits": "<p>Ben</p>"},
                {"shortcode": "ABC", "title": "Engineer", "city": "Austin", "country": "United States", "workplace": "on-site"},
            ],
        }
        st, jobs = await elj.extract_workable(FakeHTTP([lambda m, u, d: (200, payload, {}) if "details=true" in u else None]), "workableco", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertIn("Austin", jobs[0]["location"])
        self.assertIn("NYC", jobs[0]["location"])
        self.assertIn("Req", jobs[0]["content"])
        self.assertEqual(jobs[0]["work_mode"], "")  # conflicting remote vs onsite cleared

    async def test_recruitee_custom_domain_and_requirements(self):
        payload = {"offers": [{
            "id": 7, "title": "Designer", "city": "Amsterdam", "country_code": "NL",
            "description": "<p>Design UX</p>", "requirements": "<p>Figma</p>",
            "salary": {"min": 60000, "max": 80000, "currency": "EUR"},
            "careers_url": "https://careers.custom.io/o/designer",
        }]}
        st, jobs = await elj.extract_recruitee(FakeHTTP([lambda m, u, d: (200, payload, {}) if "careers.custom.io/api/offers" in u else None]), "https://careers.custom.io/", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertIn("Figma", jobs[0]["content"])
        self.assertEqual((jobs[0]["salary_min"], jobs[0]["salary_max"], jobs[0]["salary_currency"]), (60000, 80000, "EUR"))
        self.assertEqual(jobs[0]["is_us"], 0)

    async def test_workday_pagination_and_facet_subdivision(self):
        def route(method, url, data):
            if method != "POST":
                return None
            facets = data.get("appliedFacets") or {}
            off = data.get("offset", 0)
            if not facets:
                return (200, {
                    "total": 2000,
                    "jobPostings": [{"title": "Root", "externalPath": "/job/NYC/Root_R0", "locationsText": "2 Locations", "postedOn": "Posted 30+ Days Ago"}],
                    "facets": [{"facetParameter": "jobFamilyGroup", "values": [{"id": "eng", "count": 1000}, {"id": "sales", "count": 1000}]}],
                }, {})
            if facets == {"jobFamilyGroup": ["eng"]}:
                if off == 0:
                    return (200, {
                        "total": 25,
                        "jobPostings": [{"title": f"Eng {i}", "externalPath": f"/job/Austin/Eng-{i}_E{i}", "locationsText": "Austin, TX", "timeType": "Full time", "remoteType": "Remote", "jobFamilyGroup": "Engineering"} for i in range(20)],
                    }, {})
                return (200, {
                    "total": 25,
                    "jobPostings": [{"title": f"Eng {i}", "externalPath": f"/job/Austin/Eng-{i}_E{i}", "locationsText": "Austin, TX", "timeType": "Full time"} for i in range(20, 25)],
                }, {})
            if facets == {"jobFamilyGroup": ["sales"]}:
                return (200, {
                    "total": 2,
                    "jobPostings": [{"title": "AE", "externalPath": "/job/London/AE_S1", "locationsText": "London, UK", "timeType": "Part time"}],
                }, {})
            return None

        st, jobs = await elj.extract_workday(FakeHTTP([route]), "https://acme.wd5.myworkdayjobs.com/careers", False)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 27)
        eng0 = next(j for j in jobs if j["title"] == "Eng 0")
        self.assertEqual(eng0["employment_type"], "FULL_TIME")
        self.assertEqual(eng0["work_mode"], "remote")
        self.assertEqual(eng0["is_us"], 1)
        ae = next(j for j in jobs if j["title"] == "AE")
        self.assertEqual(ae["is_us"], 0)
        self.assertEqual(ae["employment_type"], "PART_TIME")

    async def test_workday_detail_start_date_priority_and_on_demand(self):
        detail_calls = []
        def route(method, url, data):
            if method == "POST":
                return (200, {
                    "total": 42,
                    "jobPostings": [
                        {"title": f"Old {i}", "externalPath": f"/job/NYC/Old-{i}_O{i}", "locationsText": "New York, NY", "postedOn": "Posted 30+ Days Ago"}
                        for i in range(40)
                    ] + [
                        {"title": "Relative 5d", "externalPath": "/job/NYC/Rel_R5", "locationsText": "New York, NY", "postedOn": "Posted 5 Days Ago"},
                        {"title": "Newest Today", "externalPath": "/job/NYC/New_N1", "locationsText": "New York, NY", "postedOn": "Posted Today"},
                    ],
                }, {})
            if method == "GET" and "/wday/cxs/" in url:
                detail_calls.append(url)
                if url.endswith("New_N1"):
                    return (200, {"jobPostingInfo": {"startDate": "2026-12-25", "jobDescription": "<p>Exact today job description text here.</p>"}}, {})
                if url.endswith("Rel_R5"):
                    return (200, {"jobPostingInfo": {"startDate": "2026-12-20", "jobDescription": "<p>Exact five day job description text with enough length to pass threshold.</p>"}}, {})
                return (200, {"jobPostingInfo": {"startDate": "2026-10-01", "jobDescription": "<p>Older description text.</p>"}}, {})
            return None

        fake = FakeHTTP([route])
        st, jobs = await elj.extract_workday(fake, "https://acme.wd12.myworkdayjobs.com/careers", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 42)
        self.assertEqual(len(detail_calls), 40)
        self.assertTrue(detail_calls[0].endswith("New_N1"))
        self.assertTrue(detail_calls[1].endswith("Rel_R5"))
        newest = next(j for j in jobs if j["title"] == "Newest Today")
        rel5 = next(j for j in jobs if j["title"] == "Relative 5d")
        self.assertEqual((newest["raw_timestamp"], newest["date_source"]), ("2026-12-25", "ats_api"))
        self.assertEqual((rel5["raw_timestamp"], rel5["date_source"]), ("2026-12-20", "ats_api"))

        jd_txt, meta = await elj.fetch_jd_content_on_demand(
            fake, "workday", "https://acme.wd12.myworkdayjobs.com/careers/job/NYC/Rel_R5", "acme"
        )
        self.assertIn("five day", jd_txt)
        self.assertEqual(meta["raw_timestamp"], "2026-12-20")
        self.assertEqual(meta["date_source"], "ats_api")
        self.assertTrue(meta["posted_at"].startswith("2026-12-20"))

    async def test_adp_cloud_pagination_and_pay_cleanup(self):
        def route(method, url, data):
            if "workforcenow.cloud.adp.com" not in url:
                return None
            if "/job-requisitions/" in url:
                return (200, {"itemID": "101", "requisitionDescription": "<p>Full ADP JD</p>"}, {})
            qs = parse_qs(urlparse(url).query)
            skip = int(qs.get("$skip", ["0"])[0])
            if skip == 0:
                items = [{
                    "itemID": str(i),
                    "requisitionTitle": f"Role {i}",
                    "postDate": "2026-10-01T00:00:00Z",
                    "requisitionLocations": [{"nameCode": {"shortName": "Austin, TX, US"}, "address": {"countryCode": {"codeValue": "US"}}}],
                    "workLevelCode": {"shortName": "Full-Time"},
                    "payGradeRange": {"minimumRate": {"amountValue": 70000, "currencyCode": "USD"}, "maximumRate": {"amountValue": 65000, "currencyCode": "USD"}} if i == 0 else {"minimumRate": {"amountValue": 60000, "currencyCode": "USD"}, "maximumRate": {"amountValue": 28.85, "currencyCode": "USD"}},
                    "customFieldGroup": {
                        "stringFields": [
                            {"nameCode": {"codeValue": "HomeDepartment"}, "stringValue": "Finance"},
                            {"nameCode": {"codeValue": "ExternalJobID"}, "stringValue": f"EXT-{i}"},
                        ],
                        "codeFields": [{"nameCode": {"codeValue": "SalaryType"}, "codeValue": "AN", "shortName": "Annual"}],
                    },
                } for i in range(100)]
                return (200, {"jobRequisitions": items, "meta": {"totalNumber": 102}}, {})
            return (200, {"jobRequisitions": [
                {"itemID": "101", "requisitionTitle": "Role 101", "postDate": "2026-10-02", "requisitionLocations": [{"nameCode": {"shortName": "Berlin, DE"}}], "payGradeRange": {"minimumRate": {"amountValue": 0, "currencyCode": "EUR"}, "maximumRate": {"amountValue": 55000, "currencyCode": "EUR"}}},
            ], "meta": {"totalNumber": 102}}, {})

        url = "https://workforcenow.cloud.adp.com/mascsr/default/mdf/recruitment/recruitment.html?cid=c1&ccId=cc1&lang=en_US"
        st, jobs = await elj.extract_adp(FakeHTTP([route]), url, False)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 101)
        self.assertEqual((jobs[0]["salary_min"], jobs[0]["salary_max"], jobs[0]["salary_period"]), (65000.0, 70000.0, "year"))
        self.assertEqual(jobs[0]["department"], "Finance")
        self.assertNotIn("salary_min", jobs[1])  # impossible ratio > 2x dropped
        self.assertNotIn("salary_min", jobs[100])  # zero treated as None
        self.assertEqual(jobs[100]["salary_max"], 55000.0)

    async def test_paycom_session_pagination_and_detail(self):
        jwt = _make_jwt({"clientcode": "ACME"})
        cfg = json.dumps({"sessionJWT": jwt, "libConfig": json.dumps({"atsPortalMantleServiceUrl": "https://portal-applicant-tracking.us.paycomonline.net", "locale": "en-US"})})
        portal_html = f"var configsFromHost = {cfg}; var Mountable = 1;"
        def route(method, url, data):
            if "career-page" in url:
                return (200, portal_html, {})
            if "/api/ats/job-postings/555" in url:
                return (200, {"jobPosting": {
                    "description": "<p>Paycom description</p>",
                    "qualifications": "<p>BS degree</p>",
                    "location": "Dallas, TX",
                    "secondaryLocations": ["Remote, US"],
                    "salaryRange": "$90k-$110k",
                    "googleJobJson": json.dumps({"hiringOrganization": {"name": "Acme Corp"}, "datePosted": "2026-10-05"}),
                }}, {})
            if "/api/ats/job-posting-previews/search" in url and method == "POST":
                return (200, {"jobPostingPreviews": [{"jobId": 555, "jobTitle": "HR Analyst", "locations": "Dallas, TX", "postedOn": "2026-10-04"}], "jobPostingPreviewsCount": 1}, {})
            return None

        st, jobs = await elj.extract_paycom(FakeHTTP([route]), "https://www.paycomonline.net/v4/ats/web.php/portal/abc/career-page", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertIn("Paycom description", jobs[0]["content"])
        self.assertIn("BS degree", jobs[0]["content"])
        self.assertEqual(jobs[0]["company_name"], "Acme Corp")
        self.assertEqual(jobs[0]["is_us"], 1)

    async def test_paylocity_filters_internal_and_handles_raw_decode(self):
        pd = json.dumps({"Jobs": [
            {"JobId": 1, "JobTitle": "Public Role", "IsInternal": False, "HiringDepartment": "Ops", "JobLocation": {"City": "Austin", "State": "TX"}},
            {"JobId": 2, "JobTitle": "Internal Only", "IsInternal": True, "JobLocation": {"City": "Austin", "State": "TX"}},
        ]})
        html_body = f"<script>window.pageData = {pd}; window.other = 1;</script>"
        st, jobs = await elj.extract_paylocity(FakeHTTP([lambda m, u, d: (200, html_body, {})]), "https://recruiting.paylocity.com/recruiting/jobs/All/123/Acme", False)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["title"], "Public Role")
        self.assertEqual(jobs[0]["department"], "Ops")

    async def test_ukg_discovery_and_location_type(self):
        html_body = 'var cfg = { loadUrl: "/ACME/JobBoard/123/JobBoardView/LoadSearchResults" };'
        def route(method, url, data):
            if "LoadSearchResults" in url and method == "POST":
                return (200, {"opportunities": [
                    {"Id": "u1", "Title": "Remote Dev", "JobLocationType": 2, "FullTime": True, "JobCategoryName": "IT", "Locations": [{"LocalizedName": "Austin", "Address": {"State": {"Code": "TX"}, "Country": {"Code": "USA"}}}]},
                    {"Id": "u2", "Title": "Hybrid PM", "JobLocationType": 0, "FullTime": False, "Locations": [{"LocalizedName": "NYC", "Address": {"State": {"Code": "NY"}, "Country": {"Code": "USA"}}}]},
                ], "totalCount": 2}, {})
            if method == "GET":
                return (200, html_body, {})
            return None

        st, jobs = await elj.extract_ukg(FakeHTTP([route]), "https://recruiting.ultipro.com/ACME/JobBoard/123/", False)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 2)
        self.assertEqual(jobs[0]["work_mode"], "Remote")
        self.assertEqual(jobs[1]["work_mode"], "Hybrid")

    async def test_oracle_expand_fallback_and_detail_and_suspension(self):
        def route(method, url, data):
            if "suspended.fa.us2" in url:
                return (503, "Subscription Suspension Outage", {"x-oracle-rats-data": "suspension"})
            if "recruitingCEJobRequisitionDetails" in url:
                return (200, {"items": [{"Id": "900", "ExternalDescriptionStr": "<p>Oracle role</p>", "ExternalQualificationsStr": "<p>SQL</p>"}]}, {})
            if "expand=requisitionList.secondaryLocations" in url:
                return (400, "parameter expand with value requisitionList.secondaryLocations is not valid", {})
            if "expand=requisitionList" in url:
                return (200, {"items": [{"TotalJobsCount": 1, "requisitionList": [{
                    "Id": "900", "Title": "Data Eng", "PrimaryLocation": "Seattle, WA, United States",
                    "PrimaryLocationCountry": "US", "WorkplaceTypeCode": "ORA_REMOTE",
                    "Department": "Data", "WorkerType": "Full-time", "PostedDate": "2026-10-10",
                }]}]}, {})
            return None

        st_s, jobs_s = await elj.extract_oracle_cloud(FakeHTTP([route]), "https://suspended.fa.us2.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1", False)
        self.assertEqual(st_s, 503)
        self.assertEqual(jobs_s, [])

        st, jobs = await elj.extract_oracle_cloud(FakeHTTP([route]), "https://acme.fa.us2.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["work_mode"], "remote")
        self.assertEqual(jobs[0]["department"], "Data")
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertIn("Oracle role", jobs[0]["content"])
        self.assertIn("SQL", jobs[0]["content"])

    async def test_eightfold_smartapply_fallback_and_group_gone(self):
        def route(method, url, data):
            if "gone.eightfold.ai" in url:
                return (404, "Group ID not found", {})
            if "/api/pcsx/search" in url:
                return (403, {"message": "pcsx is not enabled"}, {})
            if "/api/apply/v2/jobs" in url:
                return (200, {"count": 1, "positions": [{
                    "id": 77, "name": "Security Eng", "locations": ["San Jose, CA, USA"],
                    "t_create": 1700000000, "work_location_option": "hybrid", "department": "SecOps",
                }]}, {})
            return None

        st_g, jobs_g = await elj.extract_eightfold(FakeHTTP([route]), "gone.eightfold.ai", False)
        self.assertEqual(st_g, 404)
        self.assertEqual(jobs_g, [])

        st, jobs = await elj.extract_eightfold(FakeHTTP([route]), "acme.eightfold.ai", False)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["work_mode"], "hybrid")
        self.assertTrue(jobs[0]["posted_at"].startswith("2023-11-14"))
        self.assertEqual(jobs[0]["is_us"], 1)

    async def test_phenom_csrf_and_teaser_fallback(self):
        def route(method, url, data):
            if "/search-results" in url:
                return (200, '<html>phApp.init()</html>', {"set-cookie": "csrf_token=tok123; Path=/"})
            if "/widgets" in url and data.get("ddoKey") == "refineSearch":
                return (200, {"refineSearch": {"totalHits": 1, "data": {"jobs": [{
                    "jobId": "P1", "title": "Cloud Architect", "city": "Boston", "state": "MA", "country": "US",
                    "jobType": "Full Time", "remoteType": "Remote", "category": "Cloud",
                    "descriptionTeaser": "Lead cloud architecture.", "postedDate": "2026-10-12",
                }]}}}, {})
            if "/widgets" in url and data.get("ddoKey") == "jobDetail":
                return (403, "blocked", {})
            return None

        st, jobs = await elj.extract_phenom(FakeHTTP([route]), "https://jobs.acme.com", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["work_mode"], "remote")
        self.assertEqual(jobs[0]["content"], "Lead cloud architecture.")
        self.assertEqual(jobs[0]["is_us"], 1)

    async def test_cornerstone_jwt_culture_fallback_placeholder_and_dates(self):
        html_body = '<script>csod.context.token = "tok"; var meta = {"cultureID":2,"cultureName":"en-GB","api":"https://eu-fra.api.csod.com"};</script>'
        def route(method, url, data):
            if "careersite/1/home" in url:
                return (200, html_body, {})
            if "eu-fra.api.csod.com/rec-job-search/external/jobs" in url:
                if data.get("cultureName") == "en-GB":
                    return (200, {"data": {"totalCount": 2, "requisitions": [
                        {"requisitionId": "1", "displayJobTitle": "<<ENTER DISPLAY JOB TITLE>>", "postingEffectiveDate": "14/10/2026", "locations": [{"city": "London", "country": "UK"}]},
                        {"requisitionId": "2", "displayJobTitle": "Valid Title", "postingEffectiveDate": "05/10/2026", "externalDescription": "Please upload the job description", "locations": [{"city": "Austin", "state": "TX", "country": "USA"}]},
                    ]}}, {})
                return (200, {"data": {"totalCount": 1, "requisitions": [
                    {"requisitionId": "1", "displayJobTitle": "US English Filled", "postingEffectiveDate": "10/14/2026", "externalDescription": "<p>Real body text</p>", "locations": [{"city": "NYC", "state": "NY", "country": "USA"}]},
                ]}}, {})
            return None

        st, jobs = await elj.extract_cornerstone(FakeHTTP([route]), "acme", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 2)
        j1 = next(j for j in jobs if j["job_id"].endswith(":1"))
        j2 = next(j for j in jobs if j["job_id"].endswith(":2"))
        self.assertEqual(j1["title"], "US English Filled")
        self.assertIn("Real body text", j1["content"])
        self.assertEqual(j2["content"], "")  # placeholder stripped
        self.assertTrue(j2["posted_at"].startswith("2026-10-05"))  # day-first inferred from 14/10/2026

    async def test_trakstar_pagination_and_closed_probe(self):
        def route(method, url, data):
            if "jsapi.recruiterbox.com" in url:
                qs = parse_qs(urlparse(url).query)
                off = int(qs.get("offset", ["0"])[0])
                if off == 0:
                    return (200, {"meta": {"total": 101}, "objects": [{"id": i, "title": f"Job {i}", "location": {"city": "Boston", "state": "MA", "country": "United States"}, "hosted_url": f"https://acme.hire.trakstar.com/jobs/{i}"} for i in range(100)]}, {})
                return (200, {"meta": {"total": 101}, "objects": [{"id": 100, "title": "Job 100", "location": {"city": "Boston", "state": "MA", "country": "United States"}, "hosted_url": "https://acme.hire.trakstar.com/jobs/100"}]}, {})
            if "hire.trakstar.com/jobs/0" in url:
                return (404, "This company is no longer using Trakstar Hire", {})
            return None

        st, jobs = await elj.extract_trakstar(FakeHTTP([route]), "acme", False)
        self.assertEqual(st, 404)
        self.assertEqual(jobs, [])


if __name__ == "__main__":
    unittest.main()
