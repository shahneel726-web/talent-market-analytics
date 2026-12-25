"""jd-v13: board pay kept through enrichment, grouped thousands, robust JSON-LD, clean entities."""
import unittest

import extract_live_jobs as elj
from enrich_jobs import enrich_record
from scrapers.job_extraction.engine import VERSION, _structured_salary, description_text


def text_pay(description, location="Austin, TX"):
    row = enrich_record({"title": "Engineer", "location": location, "description": description})
    return row["salary_min"], row["salary_max"], row["salary_currency"], row["salary_period"]


def adapter_row(**fields):
    """A fresh adapter record as the sync saves it, run through the sync's own enrichment."""
    base = {"job_id": "lever_acme_1", "platform": "lever", "company_slug": "acme", "company_name": "Acme",
            "title": "Data Analyst", "location": "Austin, TX", "content": "We are hiring a data analyst. Requires SQL."}
    return elj.enrich_job_record({**base, **fields})


def pay(row):
    return row["salary_min"], row["salary_max"], row["salary_currency"], row["salary_period"]


class TestExtractionV13(unittest.TestCase):
    def test_version(self):
        self.assertEqual(VERSION, "jd-v13")

    # 1. Board pay read by an adapter survives enrichment.
    def test_adapter_salary_kept_when_description_has_none(self):
        row = adapter_row(salary_min=90000, salary_max=120000, salary_currency="USD", salary_period="year")
        self.assertEqual(pay(row), (90000, 120000, "USD", "year"))
        self.assertEqual(row["salary"], "$90,000 - $120,000 per year")

    def test_adapter_salary_without_currency_takes_the_jobs_country(self):
        self.assertEqual(pay(adapter_row(salary_min=90000, salary_max=120000, salary_period="year")),
                         (90000, 120000, "USD", "year"))
        self.assertEqual(pay(adapter_row(location="Berlin, Germany", salary_min=60000, salary_max=70000,
                                         salary_period="year")), (60000, 70000, "EUR", "year"))

    def test_adapter_max_only_and_text_numbers(self):
        self.assertEqual(pay(adapter_row(salary_max=85000, salary_currency="USD", salary_period="year")),
                         (None, 85000, "USD", "year"))
        self.assertEqual(pay(adapter_row(salary_min="90000", salary_max="120000", salary_currency="USD",
                                         salary_period="year")), (90000, 120000, "USD", "year"))

    def test_adapter_placeholder_pay_is_not_pay(self):
        self.assertEqual(pay(adapter_row(salary_min=0, salary_max=0, salary_currency="USD", salary_period="year")),
                         (None, None, "", ""))

    def test_board_salary_text_still_wins_over_bare_numbers(self):
        row = adapter_row(platform="ashby", salary_min=1, salary_max=2,
                          compensation={"compensationTierSummary": "$150K – $200K"})
        self.assertEqual((row["salary_min"], row["salary_max"]), (150000, 200000))

    def test_stored_rows_are_not_trusted_as_board_pay(self):
        # enrich_record alone (the backfill path) still ignores bare salary_min/max on a board row.
        row = enrich_record({"title": "Analyst", "source_board": "lever", "description": "Requires SQL.",
                             "salary_min": 90000, "salary_max": 120000})
        self.assertIsNone(row["salary_min"])

    # 2. Space- and apostrophe-grouped thousands.
    def test_grouped_thousands(self):
        cases = [
            ("Salary: 60 000 - 80 000 EUR per year.", "Paris, France", (60000, 80000, "EUR", "year")),
            ("Salary: CHF 120'000 - 140'000 per year.", "Zurich, Switzerland", (120000, 140000, "CHF", "year")),
            ("Salary: CHF 120’000 - 140’000 per year.", "Zurich, Switzerland", (120000, 140000, "CHF", "year")),
            ("Salary 3 500 € per month.", "Paris, France", (3500, 3500, "EUR", "month")),
            ("Salary: 60 - 80 000 EUR per year", "Paris, France", (60000, 80000, "EUR", "year")),
            ("The salary for this role is $85 000 - $95 000 a year", "Austin, TX", (85000, 95000, "USD", "year")),
        ]
        for text, location, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(text_pay(text, location), expected)

    def test_grouping_does_not_join_unrelated_numbers(self):
        for text in ("Salary: Grade 5 100,000 per year", "We have 2 000 employees and pay a competitive salary.",
                     "Call 1 800 555 1234 about pay."):
            with self.subTest(text=text):
                self.assertEqual(text_pay(text)[:2], (None, None))
        self.assertEqual(text_pay("Salary $90,000 - $120,000 per year with 1 000 shares")[:2], (90000, 120000))

    # 3. JSON-LD reader.
    def test_jsonld_variants(self):
        cases = {
            "type list": '<script type="application/ld+json">{"@type":["JobPosting"],"title":"A"}</script>',
            "raw newline": '<script type="application/ld+json">{"@type":"JobPosting","title":"A","description":"x\ny"}</script>',
            "encoded quotes": '<script type="application/ld+json">{&quot;@type&quot;:&quot;JobPosting&quot;,&quot;title&quot;:&quot;A&quot;}</script>',
            "encoded plus": '<script type="application/ld&#x2B;json">{"@type":"JobPosting","title":"A"}</script>',
            "graph in list": '<script type="application/ld+json">[{"@graph":[{"@type":"Organization"},{"@type":"JobPosting","title":"A"}]}]</script>',
            "after broken block": '<script type="application/ld+json">{oops</script><script type="application/ld+json">{"@type":"JobPosting","title":"A"}</script>',
        }
        for name, page in cases.items():
            with self.subTest(name=name):
                self.assertEqual([p["title"] for p in elj.extract_jsonld_job_postings(page)], ["A"])
        self.assertEqual(elj.extract_jsonld_job_postings('<script type="application/ld+json">{"@type":"Organization"}</script>'), [])

    # 4 + 5. baseSalary shapes, and no assumed currency.
    def test_jsonld_base_salary(self):
        f = elj._jsonld_base_salary
        self.assertEqual(f({"currency": "USD", "minValue": 90000, "maxValue": 120000, "value": {"unitText": "YEAR"}}),
                         {"min": 90000, "max": 120000, "currency": "USD", "period": "year"})
        self.assertEqual(f({"currency": "usd", "value": {"minValue": "90,000", "maxValue": "120000", "unitText": "HOUR"}}),
                         {"min": 90000, "max": 120000, "currency": "USD", "period": "hour"})
        self.assertEqual(f({"value": {"value": 50000, "unitText": "YEAR"}}),
                         {"min": 50000, "max": 50000, "currency": None, "period": "year"})
        for bad in ({"currency": "USD", "value": {"minValue": 0, "maxValue": 0}},
                    {"currency": "USD", "value": {"minValue": 5, "maxValue": 1}},
                    {"currency": "USD", "value": {"value": "Competitive"}}, None, "x"):
            with self.subTest(bad=bad):
                self.assertIsNone(f(bad))

    def test_structured_salary_shapes(self):
        def read(values):
            return [(c["min"], c["max"], c["currency"], c["period"])
                    for c in _structured_salary({"structured_fields": {"salary": values}})]
        self.assertEqual(read({"currency": "USD", "minValue": 90000, "maxValue": 120000, "value": {"unitText": "YEAR"}}),
                         [(90000, 120000, "USD", "year")])
        self.assertEqual(read({"currency": "USD", "value": {"minValue": "90000", "maxValue": "120000", "unitText": "YEAR"}}),
                         [(90000, 120000, "USD", "year")])
        self.assertEqual(read({"currency": "Dollars", "value": {"minValue": 90000, "maxValue": 120000, "unitText": "YEAR"}}),
                         [(90000, 120000, None, "year")])
        self.assertEqual(read({"currency": "€", "min": 50000, "max": 60000, "period": "year"}), [(50000, 60000, "EUR", "year")])
        for bad in ({"currency": "USD", "value": {"minValue": 150000, "maxValue": 90000}},
                    {"currency": "USD", "value": {"minValue": 0, "maxValue": 85000}},
                    {"currency": "USD", "value": {"minValue": "DOE"}}):
            with self.subTest(bad=bad):
                self.assertEqual(read(bad), [])

    # 6. Character references and encoded markup.
    def test_description_entities(self):
        self.assertEqual(description_text("Research &not applicable"), "Research &not applicable")
        self.assertEqual(description_text("Experience &copy writing"), "Experience &copy writing")
        self.assertEqual(description_text("R&D team &amp; ops &copy; 2026"), "R&D team & ops © 2026")
        self.assertEqual(description_text("&lt;em&gt;Senior&lt;/em&gt; role"), "Senior role")
        self.assertEqual(description_text("&lt;p&gt;Hello&lt;/p&gt;&lt;ul&gt;&lt;li&gt;x&lt;/li&gt;&lt;/ul&gt;"), "Hello\nx")
        self.assertEqual(description_text("Use a&nbsp;b &amp;amp; c"), "Use a b & c")


if __name__ == "__main__":
    unittest.main()
