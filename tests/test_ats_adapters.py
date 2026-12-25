"""Mocked unit tests for modular Wave 0 + Wave 1 ATS adapters."""
from __future__ import annotations

import csv
import json
import os
import tempfile
import unittest
from urllib.parse import parse_qs, urlparse

import enrich_jobs
import extract_live_jobs as elj
from scrapers.ats_adapters import (
    ADAPTER_HANDLERS,
    URL_ROUTED_PLATFORMS,
    wave0_local,
    wave1_us_api,
)
from tests.test_ats_extractors import FakeHTTP


class TestAdapterRegistryAndLoader(unittest.TestCase):
    def test_all_expected_keys_registered(self):
        expected = {
            "join", "join_com", "personio", "teamtailor",
            "hireology", "applicantpro", "isolved_hire", "paycor",
            "neogov", "clearcompany", "comeet", "recruiterflow",
            "jibe", "jobscore", "crelate",
        }
        self.assertEqual(set(ADAPTER_HANDLERS), expected)
        self.assertTrue(expected.issubset(set(elj.PLATFORM_HANDLERS)))
        self.assertEqual(elj.PLATFORM_HANDLERS["join_com"], elj.PLATFORM_HANDLERS["join"])

    def test_load_companies_routes_urls_for_url_routed_platforms(self):
        rows = [
            {"ats_id": "personio", "slug": "acme", "board_url": "https://acme.jobs.personio.de"},
            {"ats_id": "teamtailor", "slug": "beta", "board_url": "https://careers.beta.io"},
            {"ats_id": "paycor", "slug": "123", "board_url": "https://recruitingbypaycor.com/career/CareerHome.action?clientId=abc123"},
            {"ats_id": "neogov", "slug": "la", "board_url": "https://www.governmentjobs.com/careers/la"},
            {"ats_id": "clearcompany", "slug": "cc", "board_url": "https://apply.clearcompany.com/cc"},
            {"ats_id": "comeet", "slug": "co", "board_url": "https://www.comeet.com/jobs/co/AB.123"},
            {"ats_id": "jibe", "slug": "jb", "board_url": "https://careers.example.com"},
            {"ats_id": "applicantpro", "slug": "ap", "board_url": "https://ap.applicantpro.com/jobs/"},
            {"ats_id": "isolved_hire", "slug": "ih", "board_url": "https://ih.isolvedhire.com/jobs/"},
            {"ats_id": "hireology", "slug": "hy", "board_url": "https://careers.hireology.com/hy"},
        ]
        with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, newline="") as tf:
            w = csv.DictWriter(tf, fieldnames=["ats_id", "slug", "board_url"])
            w.writeheader()
            w.writerows(rows)
            path = tf.name
        try:
            loaded = dict(elj.load_companies(path, "greenhouse"))
            for row in rows:
                ats = row["ats_id"]
                if ats in URL_ROUTED_PLATFORMS:
                    self.assertEqual(loaded[ats], row["board_url"])
                else:
                    self.assertEqual(loaded[ats], row["slug"])
        finally:
            os.unlink(path)

    def test_enrich_record_accepts_adapter_output(self):
        rec = {
            "job_id": "hireology:acme:42",
            "platform": "hireology",
            "company_name": "Acme Corp",
            "company_slug": "acme",
            "title": "Senior Software Engineer",
            "location": "Austin, TX, 78701",
            "is_us": 1,
            "apply_url": "https://careers.hireology.com/acme/42/description",
            "department": "Engineering",
            "office": "",
            "employment_type": "FULL_TIME",
            "work_mode": "Remote",
            "posted_at": "2026-10-01T12:00:00+00:00",
            "updated_at": "",
            "raw_timestamp": "2026-10-01T12:00:00Z",
            "content": "We are looking for a Python and PostgreSQL engineer. Salary: $150,000 - $180,000 per year.",
            "extracted_at": "2026-10-02T00:00:00+00:00",
            "date_source": "hireology_api",
            "salary_min": 150000.0,
            "salary_max": 180000.0,
            "salary_currency": "USD",
            "salary_period": "year",
        }
        enriched = enrich_jobs.enrich_record(rec)
        self.assertEqual(enriched["platform"], "hireology")
        self.assertEqual(enriched["is_us"], 1)
        self.assertTrue(enriched["extraction_version"].startswith("jd-v"))


class TestWave0Adapters(unittest.IsolatedAsyncioTestCase):
    async def test_join_domain_guard_pagination_and_jsonld_detail(self):
        # 1. Placeholder domain mismatch -> 404
        def mismatch_route(method, url, data):
            if url == "https://join.com/companies/ghost":
                return (200, '<script>{"company":{"id":99,"name":"Other Co","domain":"other-co"}}</script>', {})
            return None

        st, jobs = await wave0_local.extract_join(FakeHTTP([mismatch_route]), "ghost", False)
        self.assertEqual(st, 404)
        self.assertEqual(jobs, [])

        # 2. Normal 2-page GraphQL + JSON-LD detail enrichment
        def ok_route(method, url, data):
            if url == "https://join.com/companies/acme":
                return (200, '<script>{"company":{"id":7,"name":"Acme &amp; Co","domain":"acme"}}</script>', {})
            if url == "https://join.com/candidate-api/graphql":
                pg = data["variables"]["input"]["paginationPage"]["page"]
                if pg == 1:
                    return (200, {"data": {"publicJobs": {
                        "items": [{
                            "id": 101, "idParam": "101-backend-dev", "title": "Backend Engineer",
                            "createdAt": "2026-10-10T09:00:00Z", "workplaceType": "REMOTE",
                            "city": {"cityName": "Austin", "countryName": "United States"},
                            "category": {"name": "Engineering"}, "employmentType": {"name": "Full-time"},
                        }],
                        "pageInfo": {"pageCount": 2, "rowCount": 2},
                    }}}, {})
                return (200, {"data": {"publicJobs": {
                    "items": [{
                        "id": 102, "idParam": "102-designer", "title": "Designer",
                        "createdAt": "2026-10-11T09:00:00Z", "workplaceType": "ONSITE",
                        "city": {"cityName": "Berlin", "countryName": "Germany"},
                        "category": {"name": "Design"}, "employmentType": {"name": "Part-time"},
                    }],
                    "pageInfo": {"pageCount": 2, "rowCount": 2},
                }}}, {})
            if url == "https://join.com/companies/acme/101-backend-dev":
                ld = json.dumps({
                    "@context": "https://schema.org", "@type": "JobPosting",
                    "description": "<p>Build distributed Python services.</p>",
                    "baseSalary": {"currency": "USD", "value": {"minValue": 140000, "maxValue": 170000, "unitText": "YEAR"}},
                })
                return (200, f'<script type="application/ld+json">{ld}</script>', {})
            return None

        st, jobs = await wave0_local.extract_join(FakeHTTP([ok_route]), "https://join.com/companies/acme", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 2)
        j1 = next(j for j in jobs if j["job_id"] == "join:acme:101")
        j2 = next(j for j in jobs if j["job_id"] == "join:acme:102")
        self.assertEqual(j1["company_name"], "Acme & Co")
        self.assertEqual(j1["is_us"], 1)
        self.assertEqual(j1["work_mode"], "Remote")
        self.assertEqual(j1["employment_type"], "FULL_TIME")
        self.assertIn("Build distributed Python services", j1["content"])
        self.assertEqual(j1["salary_min"], 140000.0)
        self.assertEqual(j1["salary_period"], "year")
        self.assertEqual(j2["is_us"], 0)
        self.assertEqual(j2["employment_type"], "PART_TIME")

        # 3. Closed board -> 410
        st410, j410 = await wave0_local.extract_join(
            FakeHTTP([lambda m, u, d: (410, "", {})]), "closed-co", False
        )
        self.assertEqual(st410, 410)
        self.assertEqual(j410, [])

    async def test_personio_xml_and_json_fallback(self):
        xml = """<?xml version="1.0" encoding="UTF-8"?>
        <workzag-jobs><position>
          <id>555</id><name>Data Engineer</name><department>Data</department>
          <office>New York</office><office>Austin</office><schedule>full-time</schedule>
          <employmentType>permanent</employmentType><createdAt>2026-10-05T08:00:00+00:00</createdAt>
          <jobDescriptions><jobDescription><name>About</name><value>&lt;p&gt;Build ETL pipelines.&lt;/p&gt;</value></jobDescription></jobDescriptions>
        </position></workzag-jobs>"""
        st, jobs = await wave0_local.extract_personio(
            FakeHTTP([lambda m, u, d: (200, xml, {}) if u.endswith("/xml") else None]),
            "https://acme.jobs.personio.de", True,
        )
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["job_id"], "personio:acme.jobs.personio.de:555")
        self.assertEqual(jobs[0]["office"], "New York, Austin")
        self.assertIn("Build ETL pipelines.", jobs[0]["content"])

        def json_fallback(method, url, data):
            if url.endswith("/xml"):
                return (404, "", {})
            if url.endswith("/search.json"):
                return (200, [{"id": 77, "name": "Ops Lead", "office": "Munich", "department": "Ops", "created_at": "2026-10-01"}], {})
            if url.endswith("/job/77"):
                return (200, '<div class="page_jobDescription">Lead operations across EU.</div>', {})
            return None

        st2, jobs2 = await wave0_local.extract_personio(FakeHTTP([json_fallback]), "beta", True)
        self.assertEqual(st2, 200)
        self.assertEqual(len(jobs2), 1)
        self.assertIn("Lead operations across EU.", jobs2[0]["content"])

    async def test_teamtailor_rss_namespaces(self):
        rss = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0" xmlns:tt="https://teamtailor.com/locations"><channel>
          <title>Acme Corp - Jobs</title>
          <item>
            <title>Staff Engineer</title>
            <link>https://acme.teamtailor.com/jobs/12345-staff-engineer</link>
            <pubDate>Tue, 13 Oct 2026 10:00:00 +0000</pubDate>
            <description>&lt;p&gt;Scale our backend.&lt;/p&gt;</description>
            <remoteStatus>hybrid</remoteStatus>
            <tt:department>Engineering</tt:department>
            <tt:locations><tt:location><tt:city>Boston</tt:city><tt:country>United States</tt:country></tt:location></tt:locations>
          </item>
        </channel></rss>"""
        st, jobs = await wave0_local.extract_teamtailor(
            FakeHTTP([lambda m, u, d: (200, rss, {}) if u.endswith("/jobs.rss") else None]),
            "https://careers.acme.io/jobs", True,
        )
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["company_name"], "Acme Corp")
        self.assertEqual(jobs[0]["job_id"], "teamtailor:careers.acme.io:12345")
        self.assertEqual(jobs[0]["work_mode"], "Hybrid")
        self.assertEqual(jobs[0]["department"], "Engineering")
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertIn("Scale our backend.", jobs[0]["content"])
        self.assertTrue(jobs[0]["posted_at"].startswith("2026-10-13T10:00:00"))


class TestWave1Adapters(unittest.IsolatedAsyncioTestCase):
    async def test_hireology_range_single_and_encoded_slash(self):
        def route(method, url, data):
            if "api.hireology.com/v2/public/careers/group%2Fchild" in url:
                return (200, {"count": 2, "data": [
                    {
                        "id": "a1", "name": "Tech", "status": "open", "remote": False,
                        "organization": {"name": "Auto Group"},
                        "locations": [{"city": "Chicago", "state": "IL", "zip_code": "60601"}],
                        "compensation": {"is_comp_range": True, "comp_range_min": "25", "comp_range_max": "35", "comp_period": "hourly"},
                        "job_family": {"name": "Service"}, "employment_status": "Full Time",
                        "created_at": "2026-10-02T15:00:00Z", "job_description": "<p>Fix vehicles.</p>",
                    },
                    {
                        "id": "a2", "name": "Manager", "status": "open", "remote": True,
                        "organization": {"name": "Auto Group"},
                        "locations": [{"city": "Toronto", "state": "ON"}],
                        "compensation": {"is_comp_range": False, "comp_single_amount": "90000", "comp_period": "annual"},
                        "created_at": "2026-10-03T15:00:00Z", "job_description": "<p>Manage team.</p>",
                    },
                ]}, {})
            return None

        st, jobs = await wave1_us_api.extract_hireology(FakeHTTP([route]), "group%2Fchild", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 2)
        j1, j2 = jobs[0], jobs[1]
        self.assertEqual(j1["salary_min"], 25.0)
        self.assertEqual(j1["salary_max"], 35.0)
        self.assertEqual(j1["salary_currency"], "USD")
        self.assertEqual(j1["salary_period"], "hour")
        self.assertEqual(j1["is_us"], 1)
        self.assertEqual(j2["salary_min"], 90000.0)
        self.assertEqual(j2["salary_max"], 90000.0)
        self.assertEqual(j2["salary_currency"], "CAD")
        self.assertEqual(j2["is_us"], 0)
        self.assertEqual(j2["work_mode"], "Remote")

    async def test_applicantpro_and_isolved_state_split_and_detail(self):
        def route(method, url, data):
            if url == "https://acme.applicantpro.com/jobs/":
                return (200, "<title>Job Listings - Acme Inc Jobs</title><script>var cfg={domainId: 4242};</script>", {})
            if "search-filters/all" in url:
                return (200, {"data": {"stateId": [{"id": 10}, {"id": 20}]}}, {})
            if "/core/jobs/4242/999/job-details" in url:
                return (200, {"success": True, "data": {"advertisingDescriptionHtml": "<p>Full JD details.</p>"}}, {})
            if "/core/jobs/4242?" in url:
                gp = json.loads(parse_qs(urlparse(url).query)["getParams"][0])
                if not gp:
                    batch = [{"id": str(i), "title": f"Role {i}", "city": "Denver", "state": "CO", "iso3": "USA", "startDateRef": "2026-10-01"} for i in range(300)]
                    batch[0].update({"id": "999", "minSalary": "50000", "maxSalary": "70000", "payTypeFrame": "year"})
                    return (200, {"success": True, "data": {"jobCount": 301, "jobs": batch}}, {})
                if gp.get("stateId") == 10:
                    return (200, {"success": True, "data": {"jobs": [{"id": "301", "title": "Split Role", "city": "Austin", "state": "TX", "iso3": "USA", "workplaceType": "remote"}]}}, {})
            return None

        st, jobs = await wave1_us_api.extract_applicantpro(FakeHTTP([route]), "https://acme.applicantpro.com/jobs/", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 301)
        j999 = next(j for j in jobs if j["job_id"] == "applicantpro:acme:999")
        self.assertIn("Full JD details.", j999["content"])
        self.assertEqual(j999["salary_currency"], "USD")
        self.assertEqual(j999["is_us"], 1)
        j301 = next(j for j in jobs if j["job_id"] == "applicantpro:acme:301")
        self.assertEqual(j301["work_mode"], "Remote")

        # isolved_hire uses same family with isolvedhire.com default host
        def iso_route(method, url, data):
            if url == "https://co.isolvedhire.com/jobs/":
                return (200, "<script>domainId: 77</script>", {})
            if "/core/jobs/77?" in url:
                return (200, {"success": True, "data": {"jobCount": 1, "jobs": [{"id": "5", "title": "Nurse", "city": "Toronto", "state": "ON", "iso3": "CAN", "minSalary": "40", "payTypeFrame": "hourly"}]}}, {})
            return None

        st_i, jobs_i = await wave1_us_api.extract_isolved_hire(FakeHTTP([iso_route]), "co", False)
        self.assertEqual(st_i, 200)
        self.assertEqual(jobs_i[0]["platform"], "isolved_hire")
        self.assertEqual(jobs_i[0]["salary_currency"], "CAD")
        self.assertEqual(jobs_i[0]["is_us"], 0)

    async def test_paycor_atom_feed(self):
        atom = """<?xml version="1.0" encoding="UTF-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom" xmlns:n="http://www.newtonsoftware.com">
          <generator>Paycor Client Co</generator>
          <entry>
            <id>job-9</id><title>Accountant</title>
            <published>2026-10-08T12:00:00Z</published>
            <summary>&lt;p&gt;Manage ledgers.&lt;/p&gt;</summary>
            <n:location>Columbus</n:location><n:state>OH</n:state><n:country>United States</n:country>
            <n:department>Finance</n:department><n:salary>$75,000</n:salary>
          </entry>
        </feed>"""
        st, jobs = await wave1_us_api.extract_paycor(
            FakeHTTP([lambda m, u, d: (200, atom, {}) if "clientId=CID123" in u else None]),
            "https://recruitingbypaycor.com/career/CareerHome.action?clientId=CID123", True,
        )
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["company_name"], "Paycor Client Co")
        self.assertEqual(jobs[0]["department"], "Finance")
        self.assertEqual(jobs[0]["salary"], "$75,000")
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertIn("Manage ledgers.", jobs[0]["content"])

    async def test_neogov_rss_swapped_salary_and_error_xml(self):
        rss = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0" xmlns:j="http://www.neogov.com/namespaces/JobListing"><channel>
          <title>City of Test Jobs</title>
          <item>
            <title>Planner</title>
            <link>https://www.governmentjobs.com/careers/testcity/jobs/4444</link>
            <pubDate>Mon, 05 Oct 2026 08:00:00 GMT</pubDate>
            <description>Urban planning.</description>
            <j:jobId>4444</j:jobId><j:location>Test City, CA</j:location>
            <j:department>Planning</j:department><j:jobType>Full-Time</j:jobType>
            <j:minimumSalary>95000</j:minimumSalary><j:maximumSalary>80000</j:maximumSalary>
            <j:salaryInterval>Annually</j:salaryInterval><j:examplesofduties>Draft zoning plans.</j:examplesofduties>
          </item>
        </channel></rss>"""
        st, jobs = await wave1_us_api.extract_neogov(
            FakeHTTP([lambda m, u, d: (200, rss, {})]), "https://www.governmentjobs.com/careers/testcity", True
        )
        self.assertEqual(st, 200)
        self.assertEqual(jobs[0]["salary_min"], 80000.0)
        self.assertEqual(jobs[0]["salary_max"], 95000.0)
        self.assertEqual(jobs[0]["salary_period"], "year")
        self.assertTrue(jobs[0]["posted_at"].startswith("2026-10-05T08:00:00"))
        self.assertIn("Draft zoning plans.", jobs[0]["content"])

        st_e, j_e = await wave1_us_api.extract_neogov(
            FakeHTTP([lambda m, u, d: (200, "<Error>Invalid agency</Error>", {})]), "bad", False
        )
        self.assertEqual(st_e, 404)
        self.assertEqual(j_e, [])

    async def test_clearcompany_uuid_api(self):
        uid = "12345678-1234-1234-1234-123456789abc"
        def route(method, url, data):
            if url == "https://apply.clearcompany.com/acme":
                return (200, f'<div data-site-id="{uid}"></div>', {})
            if f"careers-api.clearcompany.com/v1/{uid}" in url:
                return (200, {"totalCount": 1, "results": [{
                    "id": "JOB-1", "positionTitle": "Analyst", "brandName": "Acme Co",
                    "departmentName": "Ops", "postedDate": "2026-10-01T00:00:00Z",
                    "salaryRangeLow": 70000, "salaryRangeHigh": 90000, "salaryType": "annual",
                    "locations": [{"city": "Dallas", "subdivision": "TX", "country": "US", "isRemote": True}],
                    "description": "<p>Analyze metrics.</p>",
                }]}, {})
            return None

        st, jobs = await wave1_us_api.extract_clearcompany(FakeHTTP([route]), "https://apply.clearcompany.com/acme", True)
        self.assertEqual(st, 200)
        self.assertEqual(jobs[0]["work_mode"], "Remote")
        self.assertEqual(jobs[0]["salary_currency"], "USD")
        self.assertEqual(jobs[0]["is_us"], 1)

    async def test_comeet_skips_internal_and_302_404(self):
        page = (
            'COMPANY_DATA = {"name": "Comeet Co"};\n'
            'COMPANY_POSITIONS_DATA = ['
            '{"uid":"p1","name":"External Eng","is_internal":false,"url_active_page":"https://www.comeet.com/jobs/co/A1.001/p1",'
            '"location":{"city":"NYC","state":"NY","country":"US","is_remote":false},"department":"R&D","employment_type":"Full-time",'
            '"time_updated":"2026-10-09T10:00:00Z","custom_fields":{"details":[{"order":1,"name":"Desc","value":"<p>Ship code.</p>"}]}},'
            '{"uid":"p2","name":"Internal Only","is_internal":true,"url_active_page":"https://www.comeet.com/jobs/co/A1.001/p2"}'
            '];'
        )
        st, jobs = await wave1_us_api.extract_comeet(
            FakeHTTP([lambda m, u, d: (200, page, {})]), "https://www.comeet.com/jobs/co/A1.001", True
        )
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["title"], "External Eng")
        self.assertIn("Ship code.", jobs[0]["content"])

        st302, j302 = await wave1_us_api.extract_comeet(
            FakeHTTP([lambda m, u, d: (302, "", {})]), "co/A1.001", False
        )
        self.assertEqual(st302, 404)
        self.assertEqual(j302, [])

    async def test_recruiterflow_raw_decode_and_jsonld(self):
        page = (
            '<meta property="twitter:data2" content="RF Agency">'
            '<script>var jobsList = {"department": [["Sales", [{"job_id":"88","job_name":"AE","details":"Remote","last_opened":"2026-10-01","employment_type":"Full Time"}]]]} ;</script>'
        )
        ld = json.dumps({"@context": "https://schema.org", "@type": "JobPosting", "description": "<p>Close enterprise deals.</p>"})
        def route(method, url, data):
            if url == "https://recruiterflow.com/rf/jobs":
                return (200, page, {})
            if url == "https://recruiterflow.com/rf/jobs/88":
                return (200, f'<script type="application/ld+json">{ld}</script>', {})
            return None

        st, jobs = await wave1_us_api.extract_recruiterflow(FakeHTTP([route]), "rf", True)
        self.assertEqual(st, 200)
        self.assertEqual(jobs[0]["company_name"], "RF Agency")
        self.assertEqual(jobs[0]["department"], "Sales")
        self.assertEqual(jobs[0]["work_mode"], "Remote")
        self.assertIn("Close enterprise deals.", jobs[0]["content"])

    async def test_jibe_dup_title_and_paging_cap_retry(self):
        calls = []
        def route(method, url, data):
            qs = parse_qs(urlparse(url).query)
            pg = int(qs.get("page", ["1"])[0])
            desc = qs.get("descending", ["false"])[0]
            calls.append((pg, desc))
            if desc == "true":
                return (200, {"totalCount": 3, "jobs": [
                    {"data": {"slug": "z-role", "title": "Z Role; Z Role", "city": "Miami", "state": "FL", "country_code": "US", "posted_date": "2026-10-02", "description": "<p>Z job.</p>"}}
                ]}, {})
            if pg == 1:
                batch = [{"data": {"slug": f"r-{i}", "title": "Engineer; Engineer", "city": "Seattle", "state": "WA", "country_code": "US"}} for i in range(100)]
                return (200, {"totalCount": 150, "jobs": batch}, {})
            # Repeated page triggers cap detection -> retry descending=true
            batch = [{"data": {"slug": f"r-{i}", "title": "Engineer", "city": "Seattle", "state": "WA", "country_code": "US"}} for i in range(100)]
            return (200, {"totalCount": 150, "jobs": batch}, {})

        st, jobs = await wave1_us_api.extract_jibe(FakeHTTP([route]), "https://careers.example.com", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 101)
        z = next(j for j in jobs if j["job_id"].endswith(":z-role"))
        self.assertEqual(z["title"], "Z Role")
        self.assertTrue(any(d == "true" for _, d in calls))

    async def test_jobscore_cents_to_major_conversion(self):
        payload = {
            "name": "Score Co",
            "jobs": [{
                "id": "js1", "title": "QA Engineer", "city": "Denver", "state": "CO", "country": "US",
                "department": "Quality", "job_type": "Full-Time", "remote": "Hybrid",
                "public_salary_minimum": 10000050, "public_salary_maximum": 12500000,
                "currency_code": "USD", "public_compensation_interval": "year",
                "opened_date": "2026-10-04T00:00:00Z", "description": "<p>Test apps.</p>",
            }],
        }
        st, jobs = await wave1_us_api.extract_jobscore(
            FakeHTTP([lambda m, u, d: (200, payload, {}) if u.endswith("/feed.json") else None]),
            "scoreco", True,
        )
        self.assertEqual(st, 200)
        self.assertEqual(jobs[0]["salary_min"], 100000.5)
        self.assertEqual(jobs[0]["salary_max"], 125000.0)
        self.assertEqual(jobs[0]["salary_currency"], "USD")
        self.assertEqual(jobs[0]["work_mode"], "Hybrid")

    async def test_crelate_rss_local_tags(self):
        rss = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0" xmlns:crelate="https://crelate.com/rss"><channel>
          <title>Crelate Org Jobs Feed</title>
          <item>
            <title>Recruiter</title>
            <link>https://jobs.crelate.com/portal/org1/job/abc-123</link>
            <pubDate>Wed, 07 Oct 2026 12:00:00 GMT</pubDate>
            <category>Talent</category>
            <crelate:location>Atlanta, GA</crelate:location>
            <description>&lt;p&gt;Source candidates.&lt;/p&gt;</description>
          </item>
        </channel></rss>"""
        st, jobs = await wave1_us_api.extract_crelate(
            FakeHTTP([lambda m, u, d: (200, rss, {}) if u.endswith("/rss") else None]),
            "org1", True,
        )
        self.assertEqual(st, 200)
        self.assertEqual(jobs[0]["job_id"], "crelate:org1:abc-123")
        self.assertEqual(jobs[0]["company_name"], "Crelate Org")
        self.assertEqual(jobs[0]["department"], "Talent")
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertTrue(jobs[0]["posted_at"].startswith("2026-10-07T12:00:00"))
        self.assertIn("Source candidates.", jobs[0]["content"])

    async def test_on_demand_jd_fetch_personio_and_applicantpro(self):
        def p_route(method, url, data):
            if "acme.jobs.personio.com/job/9" in url:
                return (200, '<div class="page_jobDescription">' + ('A' * 80) + '</div>', {})
            return None

        desc, _ = await elj.fetch_jd_content_on_demand(FakeHTTP([p_route]), "personio", "https://acme.jobs.personio.com/job/9")
        self.assertGreater(len(desc), 50)

        def ap_route(method, url, data):
            if url == "https://acme.isolvedhire.com/jobs/":
                return (200, "<script>domainId: 123</script>", {})
            if url == "https://acme.isolvedhire.com/core/jobs/123/456/job-details":
                return (200, {"success": True, "data": {"startDateRef": "2026-10-05", "advertisingDescriptionHtml": "<p>" + ("B" * 80) + "</p>"}}, {})
            return None

        desc2, meta2 = await elj.fetch_jd_content_on_demand(FakeHTTP([ap_route]), "isolved_hire", "https://acme.isolvedhire.com/jobs/456")
        self.assertGreater(len(desc2), 50)
        self.assertTrue(meta2["posted_at"].startswith("2026-10-05"))

    async def test_parse_to_iso_human_and_rfc2822_dates(self):
        self.assertEqual(elj.parse_to_iso("Aug 04, 2026"), "2026-08-04T00:00:00+00:00")
        self.assertEqual(elj.parse_to_iso("September 6, 2023"), "2023-09-06T00:00:00+00:00")
        self.assertEqual(elj.parse_to_iso("04-Aug-2026"), "2026-08-04T00:00:00+00:00")
        self.assertEqual(elj.parse_to_iso("6 Sep 2023"), "2023-09-06T00:00:00+00:00")
        self.assertEqual(elj.parse_to_iso("Tue, 13 Oct 2026 10:00:00 +0000"), "2026-10-13T10:00:00+00:00")
        self.assertEqual(elj.parse_to_iso("Mon, 05 Oct 2026 08:00:00 GMT"), "2026-10-05T08:00:00+00:00")

    async def test_request_raw_reads_all_chunks_up_to_max_bytes(self):
        class FakeContent:
            def __init__(self, chunks):
                self._chunks = chunks

            async def iter_chunked(self, size):
                for ch in self._chunks:
                    yield ch

        class FakeResp:
            status = 200
            headers = {"Content-Type": "text/xml"}
            content = FakeContent([b"<rss>", b"<channel>" * 5000, b"</rss>"])

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        class FakeSession:
            def request(self, *args, **kwargs):
                return FakeResp()

        client = elj.AsyncHTTPClient(concurrency=2, timeout=5.0)
        client._session = FakeSession()
        st, body, _ = await client.request_raw("GET", "https://example.com/feed.xml")
        self.assertEqual(st, 200)
        self.assertTrue(body.startswith("<rss>"))
        self.assertTrue(body.endswith("</rss>"))
        self.assertGreater(len(body), 40000)

    def test_common_resolves_helpers_when_cli_runs_as_main(self):
        import sys
        import types
        from unittest.mock import patch
        from scrapers.ats_adapters import _common

        fake_main = types.SimpleNamespace(
            parse_to_iso=lambda v: "MAIN_ISO:" + str(v),
            _is_us_job=lambda loc, extra_text="", country_code="": True,
        )
        fake_mods = {k: v for k, v in sys.modules.items() if k != "extract_live_jobs"}
        fake_mods["__main__"] = fake_main
        with patch.dict(sys.modules, fake_mods, clear=True):
            self.assertEqual(_common.parse_to_iso("Aug 04, 2026"), "MAIN_ISO:Aug 04, 2026")
            self.assertTrue(_common.is_us_job("Any"))

    async def test_jd_v13_on_demand_jsonld_and_adapter_currency_rules(self):
        # 1. fetch_jd_content_on_demand parses encoded ld&#x2B;json, @type list, flat baseSalary, no guessed USD
        page = (
            '<script type="application/ld&#x2B;json">'
            '[{&quot;@graph&quot;:[{&quot;@type&quot;:[&quot;JobPosting&quot;],'
            '&quot;description&quot;:&quot;&lt;p&gt;' + ('D' * 80) + '&lt;/p&gt;&quot;,'
            '&quot;baseSalary&quot;:{&quot;minValue&quot;:&quot;70,000&quot;,&quot;maxValue&quot;:90000,&quot;value&quot;:{&quot;unitText&quot;:&quot;YEAR&quot;}}}]}]'
            '</script>'
        )
        desc, meta = await elj.fetch_jd_content_on_demand(
            FakeHTTP([lambda m, u, d: (200, page, {})]), "generic", "https://example.com/job/1"
        )
        self.assertGreater(len(desc), 50)
        self.assertEqual((meta["salary_min"], meta["salary_max"], meta["salary_period"]), (70000, 90000, "year"))
        self.assertNotIn("salary_currency", meta)

        # 2. _common.apply_jsonld_to_record rejects 0 / inverted / non-ISO currency via jd-v13 fallback
        from scrapers.ats_adapters import _common
        bad_page = '<script type="application/ld+json">{"@type":"JobPosting","baseSalary":{"currency":"Dollars","value":{"minValue":0,"maxValue":0}}}</script>'
        rec = {"content": "", "posted_at": "", "employment_type": "", "work_mode": ""}
        self.assertFalse(_common.apply_jsonld_to_record(rec, bad_page))
        self.assertNotIn("salary_min", rec)

        # 3. neogov omits currency when feed omits j:salaryCurrency; enrich_job_record resolves USD from US location
        rss = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0" xmlns:j="http://www.neogov.com/namespaces/JobListing"><channel>
          <title>City Jobs</title>
          <item><title>Analyst</title><link>https://www.governmentjobs.com/careers/c/jobs/9</link>
            <j:jobId>9</j:jobId><j:location>Austin, TX</j:location>
            <j:minimumSalary>80000</j:minimumSalary><j:maximumSalary>100000</j:maximumSalary>
            <j:salaryInterval>Annually</j:salaryInterval></item>
        </channel></rss>"""
        _, jobs = await wave1_us_api.extract_neogov(FakeHTTP([lambda m, u, d: (200, rss, {})]), "c", False)
        self.assertEqual(jobs[0].get("salary_currency", ""), "")
        enriched = elj.enrich_job_record(jobs[0])
        self.assertEqual((enriched["salary_min"], enriched["salary_max"], enriched["salary_currency"], enriched["salary_period"]),
                         (80000, 100000, "USD", "year"))

    async def test_jd_v13_linkedin_jsonld_salary(self):
        import sys
        from unittest.mock import patch
        li_dir = os.path.join(os.path.dirname(os.path.dirname(__file__)), "scrapers", "linkedin")
        with patch.object(sys, "path", [li_dir, *sys.path]):
            import linkedin_68_roles as li
        self.assertEqual(li._json_ld_salary({"baseSalary": {"currency": "usd", "minValue": "90,000", "maxValue": 120000, "value": {"unitText": "YEAR"}}})["salary_currency"], "USD")
        self.assertEqual(li._json_ld_salary({"baseSalary": {"currency": "Dollars", "value": {"value": 50000, "unitText": "YEAR"}}})["salary_currency"], None)
        self.assertEqual(li._json_ld_salary({"baseSalary": {"currency": "USD", "value": {"minValue": 0, "maxValue": 0}}}), {})
        self.assertEqual(li._json_ld_salary({"baseSalary": {"currency": "USD", "value": {"minValue": 9, "maxValue": 5}}}), {})
        self.assertEqual(li._json_ld_salary({"baseSalary": {"currency": "EUR", "minValue": "60,000", "maxValue": "80,000", "value": {"unitText": "YEAR"}}})["salary_min"], 60000)


if __name__ == "__main__":
    unittest.main()
