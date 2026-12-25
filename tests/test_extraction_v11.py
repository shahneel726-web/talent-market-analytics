"""Regression tests for jd-v11 fixes discovered in the 98,462-row scan + 41-JD manual audit."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from enrich_jobs import enrich_record
from matching.jd_facts import extract_jd_facts
from scrapers.job_extraction.engine import VERSION, amount, description_text, experience_candidates, extract_schedule, section_fields


class TestExtractionV11(unittest.TestCase):
    def test_version_bumped(self):
        self.assertEqual(VERSION, "jd-v13")

    def test_education_no_ms_or_master_false_positives(self):
        cases = [
            "Licensed in AZ, CO, IA, IL, MA, MD, MN, MS, NC, OH, TN, TX, or WA.",
            "BASIC QUALIFICATIONS: Bachelor's Degree. Proficiency with MS office, Excel and PowerPoint.",
            "Clinical Research Coordinator using electronic data capture, MS word and excel.",
            "Solid intermediate Excel level with fluid proficiency in all MS Office suite.",
            "Selling categories include Contemporary Art, Modern and Impressionist Art, Old Masters.",
            "Maintain material master data accuracy, planning parameters, and ERP/SAP system integrity.",
            "Check Purchase Requests against Requirements Master File and prepare POs.",
            "Train to the hiring process, master it and oversee the program. BS in Environmental Science.",
        ]
        for text in cases:
            with self.subTest(text=text[:45]):
                enr = enrich_record({"title": "Analyst", "company": "Acme", "location": "US", "description": text})
                self.assertNotIn("Master's Degree", enr.get("education") or "")

    def test_education_keeps_real_masters(self):
        enr = enrich_record({
            "title": "Data Scientist", "company": "Acme", "location": "US",
            "description": "Required: Master's degree in Computer Science or MBA preferred.",
        })
        self.assertIn("Master's Degree", enr.get("education") or "")

        for text, expected in (
            ("BS in Engineering or Technical field.", "Bachelor's Degree"),
            ("BS/BA in Supply Chain, Business or related field.", "Bachelor's Degree"),
            ("BA/BS plus 5-7 years professional experience.", "Bachelor's Degree"),
            ("MS in Computer Science or related field.", "Master's Degree"),
        ):
            with self.subTest(text=text):
                e = enrich_record({"title": "Engineer", "company": "Acme", "location": "US", "description": text})
                self.assertIn(expected, e.get("education") or "")

    def test_salary_inline_range_biweekly_typo_k_and_3dec(self):
        # Inline /hr on first number
        enr = enrich_record({"title": "Tech", "company": "ES", "location": "Hubbard, TX",
                             "description": "Pay Range: $25/hr - $60/hr based on experience"})
        self.assertEqual(enr["salary_min"], 25)
        self.assertEqual(enr["salary_max"], 60)
        self.assertEqual(enr["salary_period"], "hour")

        # Bi-weekly
        enr = enrich_record({"title": "Specialist", "company": "FL", "location": "Tallahassee, FL",
                             "description": "Hiring Salary: $1,550.80 - $1,730.77 Bi-weekly"})
        self.assertAlmostEqual(enr["salary_min"], 1550.8, places=2)
        self.assertAlmostEqual(enr["salary_max"], 1730.77, places=2)
        self.assertEqual(enr["salary_period"], "biweekly")

        # Employer typo "$71,000 - $85,000K"
        enr = enrich_record({"title": "Buyer", "company": "Harbor", "location": "Lacey, WA",
                             "description": "Compensation: $71,000 - $85,000K DOE"})
        self.assertEqual(enr["salary_min"], 71000)
        self.assertEqual(enr["salary_max"], 85000)
        self.assertEqual(enr["salary_period"], "year")

        # 3-decimal hourly rate "$40.323 to $50.391"
        self.assertEqual(amount("40.323", None, "$"), 40.323)
        enr = enrich_record({"title": "Supervisor", "company": "Halton", "location": "Toronto, ON",
                             "description": "Wage range: $40.323 to $50.391 per hour"})
        self.assertAlmostEqual(enr["salary_min"], 40.323, places=3)
        self.assertAlmostEqual(enr["salary_max"], 50.391, places=3)
        self.assertEqual(enr["salary_period"], "hour")

    def test_salary_rejects_junk_holidays_1099_and_bare_units(self):
        junk_jds = [
            "Benefits include 10 paid holidays per year and medical coverage.",
            "Paid holidays starting at 8 days per year and may vary by location.",
            "This is a 1099 contractor engagement supporting sales.",
            "Join 2K today and build world-class infrastructure.",
            "We manufacture 3M tape and 20L containers across North America.",
            "Compensation range: $0 - $150,000 per year.",
        ]
        for text in junk_jds:
            with self.subTest(text=text[:45]):
                enr = enrich_record({"title": "Buyer", "company": "Acme", "location": "US", "description": text})
                if "$0 - $150,000" in text:
                    # Must not emit salary_min == 0
                    self.assertNotEqual(enr.get("salary_min"), 0)
                else:
                    self.assertIsNone(enr.get("salary_min"), f"Unexpected salary on: {text} -> {enr.get('salary')}")

    def test_salary_multicity_region_selection(self):
        text = (
            "San Francisco, CA, Mountain View, CA, and Seattle, WA: The salary range for this position is $189,000 - $303,000 per year.\n"
            "Pittsburgh, PA, Livonia, MI, and Dallas, TX: The salary range for this position is $171,000 - $273,000 per year."
        )
        enr = enrich_record({"title": "Security Engineer", "company": "Aurora", "location": "Mountain View, CA", "description": text})
        self.assertEqual(enr["salary_min"], 189000)
        self.assertEqual(enr["salary_max"], 303000)

    def test_security_clearance_top_secret_without_clearance_word(self):
        facts = extract_jd_facts("Qualifications: ACTIVE Top Secret or higher.")
        self.assertEqual(facts.security_clearance, "Top Secret")

    def test_reports_to_label_priority_and_noise_rejection(self):
        resion = "Position Title: CFO\nReports To: Chief Executive Officer. (CEO)\nThe position reports to both the CEO and the Board of Directors."
        self.assertIn("Chief Executive Officer", extract_jd_facts(resion).reports_to or "")

        gm = "Employees must report to a specific location at least 3 times a week {or other frequency dictated by their manager}."
        self.assertIsNone(extract_jd_facts(gm).reports_to)

        il = "Reports to the Purchasing Services Manager or designee."
        self.assertEqual(extract_jd_facts(il).reports_to, "Purchasing Services Manager")

        valatam = "Reports to the Chief Operating Officer, this role drives growth."
        self.assertEqual(extract_jd_facts(valatam).reports_to, "Chief Operating Officer")

    def test_experience_rejects_company_tenure(self):
        cases = [
            "DP Electric is a premier commercial electrical contractor with more than 30 years of experience delivering projects.",
            "National Star Services, a facility management company with over 28 years of experience and now we are seeking a Worker.",
            "Recognized as a top workplace for 13 years in a row.",
        ]
        for text in cases:
            with self.subTest(text=text[:45]):
                self.assertEqual(experience_candidates(text), [])

    def test_job_type_pt_ft_in_title(self):
        enr = enrich_record({"title": "(PT) Lifeguard", "company": "Circa", "location": "Las Vegas, NV", "description": "Pool safety."})
        self.assertEqual(enr["employment_type"], "part_time")

    def test_schedule_trims_trailing_heading(self):
        self.assertEqual(extract_schedule("Shift: Weekday Days, Monday-Friday Compensation & Benefits"), "Shift: Weekday Days, Monday-Friday")

    def test_sections_honeywell_and_colonless_inline(self):
        hw = "Qualifications YOU MUST HAVE 3+ years of experience in procurement. WE VALUE Bachelor's degree in Supply Chain."
        secs = section_fields(hw)
        self.assertIn("3+ years", secs.get("basic_qualifications", ""))
        self.assertIn("Bachelor's", secs.get("preferred_qualifications", ""))

        inter = "What you'll do Lead on-site power projects. What you'll bring Bachelor's degree in Finance."
        secs2 = section_fields(inter)
        self.assertIn("Lead on-site", secs2.get("key_responsibilities", ""))
        self.assertIn("Bachelor's", secs2.get("basic_qualifications", ""))

    def test_html_double_unescape_and_dollar_space(self):
        cleaned = description_text("At Morgan &amp;amp; Morgan. Hourly Range$28.85&amp;mdash;$43.27")
        self.assertIn("Morgan & Morgan", cleaned)
        self.assertIn("Range $28.85—$43.27", cleaned)

    def test_industry_new_self_descriptions(self):
        self.assertEqual(
            extract_jd_facts("Jubilant is a well-established force in the pharmaceutical and biopharmaceutical industries.").industry,
            "Pharmaceuticals & Biotechnology",
        )
        self.assertEqual(
            extract_jd_facts("Triumvirate Environmental is one of the largest environmental services firms in North America.").industry,
            "Environmental Services",
        )
        self.assertEqual(
            extract_jd_facts("ABC Legal Services is proud to be the national leader in service of process.").industry,
            "Consulting & Professional Services",
        )
        self.assertEqual(
            extract_jd_facts("Blount Fine Foods is a family-owned manufacturer, marketer, and developer of premium fresh prepared foods.").industry,
            "Food & Consumer Goods",
        )

    def test_curly_apostrophe_degrees_and_hr_period_and_biweekly_format(self):
        enr = enrich_record({
            "title": "Planner", "company": "Jubilant", "location": "Spokane, WA",
            "description": "Hiring Wage: $39.56 – $53.53 hr. Bachelor\u2019s degree preferred.",
        })
        self.assertEqual(enr["salary_min"], 39.56)
        self.assertEqual(enr["salary_max"], 53.53)
        self.assertEqual(enr["salary_period"], "hour")
        self.assertIn("Bachelor's Degree", enr.get("education") or "")

        enr2 = enrich_record({
            "title": "Specialist", "company": "FL", "location": "Tallahassee, FL",
            "description": "Hiring Salary: $1,550.80 - $1,730.77 Bi-weekly",
        })
        self.assertEqual(enr2["salary"], "$1,550.80 - $1,730.77 bi-weekly")
        self.assertEqual(enr2["salary_period"], "biweekly")

    def test_remote_work_reimbursement_does_not_conflict_with_onsite(self):
        text = (
            "This role is onsite in our Kansas City, Missouri data center location. "
            "Remote work reimbursement: Up to $85/month for mobile and internet."
        )
        enr = enrich_record({"title": "Data Center Manager", "company": "Nebius", "location": "Missouri, US", "description": text})
        self.assertEqual(enr["work_mode"], "Onsite")

    def test_reports_to_skips_other_roles(self):
        text = (
            "The Senior DC Diagnostic & RMA Specialist, Field Network Engineer, and Senior DC Support Engineer "
            "report directly to the Data Center IT Manager. "
            "Coordinate with the Lead DC Technician, Senior DC Facilities Engineer, and technical specialists "
            "reporting to the Data Center IT Manager, and escalate incidents."
        )
        self.assertIsNone(extract_jd_facts(text).reports_to)
        self.assertEqual(extract_jd_facts("This role will report directly to the VP of Engineering.").reports_to, "VP of Engineering")
        self.assertEqual(extract_jd_facts("You report to the General Manager.").reports_to, "General Manager")
        self.assertEqual(extract_jd_facts("You will own assessments, and report directly to our Chief Strategy Officer.").reports_to, "Chief Strategy Officer")
        self.assertEqual(extract_jd_facts("You\u2019ll report to our Procurement Manager.").reports_to, "Procurement Manager")

    def test_colonless_inline_stops_at_who_you_are_and_what_we_offer(self):
        text = (
            "What you\u2019ll do Partner with Account Executives to renew customers. "
            "Who you are You are a proven customer success leader with 6+ years experience. "
            "WHAT WE OFFER Braze benefits include medical, dental, and vision plans."
        )
        secs = section_fields(text)
        self.assertIn("Partner with", secs.get("key_responsibilities", ""))
        self.assertNotIn("proven customer success", secs.get("key_responsibilities", ""))
        self.assertIn("proven customer success", secs.get("basic_qualifications", ""))
        self.assertNotIn("medical, dental", secs.get("basic_qualifications", ""))


if __name__ == "__main__":
    unittest.main()
