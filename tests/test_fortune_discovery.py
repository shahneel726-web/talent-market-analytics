"""Unit tests for the 11k Fortune Company ATS Discovery & Custom Page pipeline."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fortune_discovery.ats_fingerprinter import detect_ats_in_text, looks_like_spa_or_waf
from fortune_discovery.custom_page_extractor import _extract_jobs_from_generic_json, _extract_jsonld_records
from fortune_discovery.ledger import DiscoveryLedger, load_company_rows, normalize_company_name, normalize_domain


class TestLedgerAndNormalization(unittest.TestCase):
    def test_normalize_company_name(self):
        self.assertEqual(normalize_company_name("Stripe, Inc."), "stripe")
        self.assertEqual(normalize_company_name("JPMorgan Chase & Co."), "jpmorgan chase and")
        self.assertEqual(normalize_company_name("Acme Global Holdings LLC"), "acme")

    def test_normalize_domain(self):
        self.assertEqual(normalize_domain("https://www.apple.com/careers"), "apple.com")
        self.assertEqual(normalize_domain("careers.microsoft.com"), "careers.microsoft.com")
        self.assertEqual(normalize_domain("N/A"), "")

    def test_ingest_csv_and_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "companies.csv"
            csv_path.write_text("company_name,website\nStripe Inc,https://stripe.com\nApple Inc,apple.com\n", encoding="utf-8")
            rows = load_company_rows(csv_path)
            self.assertEqual(len(rows), 2)
            ledger = DiscoveryLedger(Path(tmp) / "ledger.db")
            inserted = ledger.ingest(rows)
            self.assertEqual(inserted, 2)
            self.assertEqual(ledger.summary()["total"], 2)


class TestATSFingerprinter(unittest.TestCase):
    def test_detect_major_ats(self):
        cases = [
            ("https://boards.greenhouse.io/stripe/jobs/123", "greenhouse", "stripe"),
            ("https://jobs.lever.co/netflix/abc", "lever", "netflix"),
            ("https://jobs.ashbyhq.com/openai", "ashby", "openai"),
            ("https://salesforce.wd12.myworkdayjobs.com/External_Career_Site", "workday", "salesforce.wd12.myworkdayjobs.com/External_Career_Site"),
            ("https://jpmc.fa.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1001/requisitions", "oracle", "jpmc.fa.oraclecloud.com/CX_1001"),
            ("https://nvidia.eightfold.ai/careers", "eightfold", "nvidia.eightfold.ai"),
            ("https://careers.jnj.com/global/en/search-results <script>phApp.ddo={};</script>", "phenom", "careers.jnj.com"),
            ("https://jobs.smartrecruiters.com/Visa/1234", "smartrecruiters", "Visa"),
            ("https://workforcenow.adp.com/mascsr/default/mdf/recruitment/recruitment.html?cid=abcd-1234", "adp", "abcd-1234"),
            ("https://sjobs.brassring.com/TGnewUI/Search/Home/Home?partnerid=25008&siteid=5012", "brassring", "sjobs.brassring.com/TGnewUI/Search/Home/Home?partnerid=25008&siteid=5012"),
        ]
        for text, expected_ats, expected_slug in cases:
            m = detect_ats_in_text(text, base_url="https://careers.jnj.com")
            self.assertIsNotNone(m, f"Failed to detect {expected_ats} in {text}")
            self.assertEqual(m.ats_id, expected_ats)
            self.assertEqual(m.slug, expected_slug)

    def test_looks_like_spa_or_waf(self):
        self.assertTrue(looks_like_spa_or_waf("<html><body>Just a moment...</body></html>", 403))
        self.assertTrue(looks_like_spa_or_waf('<html><body><div id="root"></div></body></html>', 200))
        self.assertFalse(looks_like_spa_or_waf("<html><body><h1>Careers</h1><p>" + "hello " * 80 + "</p></body></html>", 200))


class TestCustomPageExtractors(unittest.TestCase):
    def test_jsonld_extraction(self):
        html = """
        <html><head><script type="application/ld+json">
        {
          "@context": "https://schema.org/",
          "@type": "JobPosting",
          "title": "Senior Backend Engineer",
          "datePosted": "2026-12-01",
          "url": "https://example.com/jobs/101",
          "jobLocation": {"@type": "Place", "address": {"addressLocality": "Austin", "addressRegion": "TX", "addressCountry": "US"}}
        }
        </script></head></html>
        """
        recs = _extract_jsonld_records(html, "https://example.com/careers", "Example Corp", "example.com")
        self.assertEqual(len(recs), 1)
        self.assertEqual(recs[0]["title"], "Senior Backend Engineer")
        self.assertEqual(recs[0]["is_us"], 1)

    def test_generic_xhr_json_extraction(self):
        payload = {
            "jobs": [
                {"title": "Staff ML Engineer", "location": "San Francisco, CA", "url": "/jobs/ml-1", "postedDate": "2026-12-10"}
            ]
        }
        recs = _extract_jobs_from_generic_json(payload, "https://example.com/careers", "Example Corp", "example.com")
        self.assertEqual(len(recs), 1)
        self.assertEqual(recs[0]["apply_url"], "https://example.com/jobs/ml-1")
        self.assertEqual(recs[0]["is_us"], 1)


if __name__ == "__main__":
    unittest.main()
