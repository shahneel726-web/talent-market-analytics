"""End-to-end checks at the same enrichment entry point used by harvesters."""
import unittest

from enrich_jobs import enrich_record


def extract(description):
    return enrich_record({"title": "Analyst", "location": "Austin, TX", "description": description})


class TestExtractionV12(unittest.TestCase):
    def test_pay_ranges_need_compatible_endpoints(self):
        for text in ("Salary: $20/hr - $60,000/year.", "Salary: USD 80,000–CAD 120,000 per year.",
                     "Professional development: $1500 per year professional development budget.",
                     "Manage procurement risks for $100M+ capital projects.",
                     "The facility encompasses 1.2m sq. ft."):
            with self.subTest(text=text):
                row = extract(text)
                self.assertIsNone(row["salary_min"])
                self.assertIsNone(row["salary_max"])

    def test_board_salary_reaches_enrichment_without_description(self):
        salary = {"currency": "CAD", "value": {"minValue": 25, "maxValue": 35, "unitText": "HOUR"}}
        for fields in ({"baseSalary": salary}, {"salaryRange": salary}, {"structured_fields": {"salary": salary}}):
            with self.subTest(fields=fields):
                row = enrich_record({"title": "Analyst", **fields})
                self.assertEqual((row["salary_min"], row["salary_max"], row["salary_currency"], row["salary_period"]),
                                 (25, 35, "CAD", "hour"))

    def test_valid_pay(self):
        for text, expected in [
            ("Salary range: $90-110K", (90000, 110000, "year")),
            ("Pay: $20/hr - $60/hr", (20, 60, "hour")),
            ("Pay: Up to $29/hr", (None, 29, "hour")),
            ("Salary starts here: from $80,000 per year", (80000, None, "year")),
        ]:
            with self.subTest(text=text):
                row = extract(text)
                self.assertEqual(tuple(row[k] for k in ("salary_min", "salary_max", "salary_period")), expected)
                if None in expected:
                    self.assertTrue(row["salary"].startswith("Up to" if expected[0] is None else "From"))

    def test_fractional_hourly_rates_keep_precision(self):
        self.assertEqual(extract("Pay range: $40.323 to $50.391 per hour")["salary"],
                         "$40.323 - $50.391 per hour")

    def test_requirement_scope(self):
        for text in ("SQL required, Python preferred.", "Python preferred, SQL required.", "SQL required and Python preferred.",
                     "<p>Latency target &lt;50 ms. SQL required, Python preferred. Target &gt;95%.</p>",
                     "Latency <50 ms. SQL required, Python preferred. Target >95%."):
            with self.subTest(text=text):
                row = extract(text)
                self.assertEqual(row["skills_required"], "SQL")
                self.assertEqual(row["skills_preferred"], "Python")
        row = extract("SQL, Python and Excel required.")
        self.assertIn("SQL", row["skills_required"])

    def test_degree_boundaries(self):
        for text, labels in [
            ("Qualifications: B.S. in mechanical engineering.", ["Bachelor's Degree"]),
            ("M.S. in computer science.", ["Master's Degree"]),
            ("BS/MS in Engineering.", ["Bachelor's Degree", "Master's Degree"]),
        ]:
            with self.subTest(text=text):
                row = extract(text)
                for label in labels:
                    self.assertIn(label, row["education"])

    def test_travel_limits(self):
        for text, expected in [("Travel: 150%", ""), ("125% travel required", ""),
                               ("Travel: 25.5%", "Travel: 25.5%"), ("Up to 100% travel", "Up to 100% travel")]:
            with self.subTest(text=text):
                self.assertEqual(extract(text)["travel"], expected)

    def test_infer_country_and_local_currency_precision(self):
        from scrapers.job_extraction.jd_enricher import infer_country
        from scrapers.job_extraction.engine import local_currency

        cases = [
            ("Berlin, DE", "DE", "EUR"),
            ("Mumbai, IN", "IN", "INR"),
            ("London or Remote", "GB", "GBP"),
            ("Tbilisi, Georgia", "GE", None),
            ("Savannah, Georgia", "US", "USD"),
            ("Austin, TX", "US", "USD"),
            ("New York, NY, USA", "US", "USD"),
            ("Portland, OR", "US", "USD"),
            ("Atlanta, GA", "US", "USD"),
            ("São Paulo, Brazil", "BR", "BRL"),
            ("Remote in Europe", None, None),
            ("3 Locations", None, None),
            ("Remote", None, None),
        ]
        for loc, exp_country, exp_curr in cases:
            with self.subTest(loc=loc):
                self.assertEqual(infer_country(loc), exp_country)
                self.assertEqual(local_currency(loc), exp_curr)

    def test_work_mode_no_loose_false_positives(self):
        from scrapers.job_extraction.jd_enricher import detect_work_mode

        for title, desc in [
            ("Distributed Systems Engineer", "Build distributed databases and virtual machines."),
            ("Remote Sensing Scientist", "Analyze satellite remote sensing imagery."),
            ("Analyst", "We offer travel anywhere and remote work reimbursement."),
            ("Analyst", "This is a remote role with mandatory in-office attendance."),
        ]:
            with self.subTest(title=title, desc=desc):
                row = enrich_record({"title": title, "location": "Austin, TX", "description": desc})
                self.assertEqual(row["work_mode"], "")
                self.assertIsNone(detect_work_mode({"title": title, "location": "Austin, TX", "description": desc}))

    def test_salary_tilde_brl_and_spelled_units(self):
        r1 = extract("Salary: $100K ~ $120K per year")
        self.assertEqual((r1["salary_min"], r1["salary_max"], r1["salary_currency"], r1["salary_period"]), (100000, 120000, "USD", "year"))
        r2 = enrich_record({"title": "Analyst", "location": "São Paulo, Brazil", "description": "Salary: R$12,000 - R$15,000 per month"})
        self.assertEqual((r2["salary_min"], r2["salary_max"], r2["salary_currency"], r2["salary_period"]), (12000, 15000, "BRL", "month"))
        r3 = extract("Base salary: $120 thousand - $150 thousand per year")
        self.assertEqual((r3["salary_min"], r3["salary_max"], r3["salary_period"]), (120000, 150000, "year"))
        r4 = extract("Manage ~$5 million project budget annually")
        self.assertIsNone(r4["salary_min"])
        r5 = extract("Compensation: CA$120K - CA$150K per year")
        self.assertEqual((r5["salary_min"], r5["salary_max"], r5["salary_currency"]), (120000, 150000, "CAD"))

    def test_education_placeholders_and_engagement_json(self):
        import json
        from scrapers.job_extraction.engine import _extract_study_details

        degs, _ = _extract_study_details(
            "Great team.", ["equivalent experience", "gleichwertige erfahrung", "not required", "N/A"], "", ""
        )
        self.assertEqual(degs, [])

        row = enrich_record({"title": "Analyst", "location": "London, UK", "employment_type": "Full-time Fixed Term", "description": "Analyze data."})
        ext = json.loads(row["extraction_json"])
        self.assertEqual(ext.get("engagement_type"), "fixed_term")
        self.assertEqual(row["employment_type"], "full_time")
