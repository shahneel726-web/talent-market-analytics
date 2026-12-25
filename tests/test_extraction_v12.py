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
