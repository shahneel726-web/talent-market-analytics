"""Comprehensive regression & A1 quality tests for jd-v9 extraction stack."""
from __future__ import annotations

import hashlib
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from matching.jd_facts import extract_jd_facts, sponsorship
from scrapers.job_extraction.engine import extract_job
from scrapers.job_extraction.company_industry import build_company_industry_index, lookup_company_industry
from scrapers.job_extraction.model import validate_claims
from enrich_jobs import enrich_record, cap_plain_text
import sync_to_neon


class TestJDFactsV9(unittest.TestCase):
    def test_real_db_sponsorship_refusals(self):
        cases = [
            "At this time, we are only able to consider candidates who are authorized to work in the United States without sponsorship.",
            "US Visa Sponsorship Eligibility : This position is not eligible for US visa sponsorship",
            "without requiring visa sponsorship now or in the future.",
            "We are unable to provide assistance or sponsorship for employment Visas and Visa extensions at this time.",
            "Currently, the company is not considering applicants for this position who now or in the future require employment sponsorship by the company.",
            "Authorization to work in the United States indefinitely without restriction or sponsorship",
            "Citizenship required.",
            "Citizenship is required for all clearances.",
            "Clearance: Must be a U.S. citizen with active Secret clearance.",
            "Citizen, National, or Lawful Permanent Resident.",
        ]
        for text in cases:
            with self.subTest(text=text):
                f = extract_jd_facts(text)
                self.assertEqual(f.h1b_status, "no", f"Expected no for: {text}")
                self.assertEqual(f.visa_sponsorship_status, "no", f"Expected no for: {text}")
                self.assertTrue(f.sponsorship_evidence)

    def test_real_db_sponsorship_false_positive_traps(self):
        traps = [
            "We do not discriminate on the basis of race, gender, national origin, citizenship, or veteran status.",
            "Paid time off to volunteer & company-sponsored volunteer events throughout the year.",
            "Company-sponsored team events and activities.",
            "HSA with company sponsored contributions, FSA.",
            "Experience with SPT, CPT, pile load testing, and geophysical methods.",
            "Ensure compliance with aerospace standards, including AS9100, FAA requirements, and ITAR/EAR guidelines.",
            "This employer participates in E-Verify and will provide your Form I-9 information.",
            "Review marketing collateral and marketing-related agreements, such as agency, sponsorship, and event contracts.",
            "The primary partner to its business sponsors.",
            "No sponsorship required.",
            "H-1B sponsorship is not required.",
        ]
        for text in traps:
            with self.subTest(text=text):
                f = extract_jd_facts(text)
                self.assertEqual(f.h1b_status, "unknown", f"False positive h1b for: {text}")
                self.assertEqual(f.visa_sponsorship_status, "unknown", f"False positive visa for: {text}")

    def test_security_clearance_separate_from_h1b(self):
        f1 = extract_jd_facts("This position will require a Top-Secret Clearance.")
        self.assertEqual(f1.security_clearance, "Top Secret")
        self.assertEqual(f1.h1b_status, "unknown")

        f2 = extract_jd_facts("Active TS/SCI clearance with CI polygraph required.")
        self.assertEqual(f2.security_clearance, "TS/SCI")
        self.assertEqual(f2.h1b_status, "unknown")

        f3 = extract_jd_facts("Department of Energy (DOE) Q clearance.")
        self.assertEqual(f3.security_clearance, "DOE Q")

        f4 = extract_jd_facts("Security Clearance Type: None/Not Required.")
        self.assertIsNone(f4.security_clearance)

        f5 = extract_jd_facts("Ability to obtain a Public Trust security clearance.")
        self.assertEqual(f5.security_clearance, "Public Trust")

        f6 = extract_jd_facts("Do you currently have a Secret clearance?")
        self.assertIsNone(f6.security_clearance)

    def test_real_db_reports_to_positives(self):
        cases = [
            ("Reporting to the Sr. Director of Supply Chain, you will lead sourcing.", "Sr. Director of Supply Chain"),
            ("Reports To: Chief Executive Officer. (CEO) Location: Lakeland, FL.", "Chief Executive Officer"),
            ("Reports To Senior Director Global GSM What You Will Be Doing As the Sourcing Manager you will define strategy.", "Senior Director Global GSM"),
            ("Reporting to: Global Procurement Director – Liquid Cooling Location: Columbia, MD About Us Tate is great.", "Global Procurement Director – Liquid Cooling"),
            ("Reporting to the Chief Production Officer, you will lead the Purchasing Team.", "Chief Production Officer"),
            ("This role will report into the Global Head of Market Data.", "Global Head of Market Data"),
            ("Reporting to the Managing Principal, the Principal will lead the team.", "Managing Principal"),
            ("This role will report to Peregrine’s Associate General Counsel.", "Associate General Counsel"),
            ("Under the supervision of a Physician, the PA functions as an expert practitioner.", "Physician"),
            ("Accountable to the Laboratory Supervisor for daily operations.", "Laboratory Supervisor"),
            ("Reporting to the Director of Contracts, the Sr. Specialist, Contracts is responsible for sourcing.", "Director of Contracts"),
            ("Reports to: Director, Partner Engagement, based in New York", "Director, Partner Engagement"),
            ("report directly to our Sr. Procurement Supervisor, and you will work out of Ohio", "Sr. Procurement Supervisor"),
        ]
        for text, expected_substr in cases:
            with self.subTest(text=text):
                f = extract_jd_facts(text)
                self.assertEqual(f.reports_to, expected_substr, f"Got {f.reports_to!r} for: {text}")

    def test_real_db_reports_to_traps(self):
        traps = [
            "Develop reports to satisfy client requirements.",
            "Prepare weekly reports to trade team.",
            "Experience with reporting tools such as iReport.",
            "Must report into the Franklin, TN office at least 3x per week.",
            "Submit reports to local regulators.",
            "Team members who report to you.",
            "Experience reporting to a CFO.",
        ]
        for text in traps:
            with self.subTest(text=text):
                self.assertIsNone(extract_jd_facts(text).reports_to, f"False positive reports_to for: {text}")

    def test_real_db_industry_positives_and_traps(self):
        positives = [
            ("About Us 1GLOBAL is a technology-driven global mobile communications provider helping enterprises.", "Telecommunications"),
            ("1440 Foods is a sports and active nutrition company on a mission to help energize people.", "Food & Consumer Goods"),
            ("2253 Apparel is a Los Angeles–based fashion and lifestyle company managing national brands.", "Retail & E-commerce"),
            ("24Hourhomecare is a leading provider of home care and community-based services.", "Healthcare"),
            ("2San is a global diagnostics company who transforms the future of healthcare.", "Healthcare"),
            ("We are a rapidly expanding, state-of-the-art specialty food manufacturer.", "Food & Consumer Goods"),
            ("We are a premier supplier for the global automotive industry.", "Automotive"),
            ("Ascent is a leading global provider of expedited, time-critical logistics solutions.", "Transportation & Logistics"),
            ("Curi Capital is a rapidly growing national registered investment advisory firm (RIA) based in Chicago.", "Financial Services"),
            ("Domino's is an industry leader in pizza delivery.", "Food & Consumer Goods"),
        ]
        for text, expected in positives:
            with self.subTest(text=text):
                f = extract_jd_facts(text, include_industry=True)
                self.assertEqual(f.industry, expected, f"Expected {expected}, got {f.industry} for: {text}")

        for trap in [
            "Experience in healthcare and manufacturing preferred.",
            "Our clients include aerospace and technology companies.",
            "Reports to the Manufacturing Manager.",
            "We are a software company. We are a manufacturing company.",
            "3 Day Blinds is a national retailer and manufacturer of quality, custom-made blinds.",
            "We are a global leader in the development and delivery of quantum computers.",
            "We are an equal opportunity employer committed to diversity.",
        ]:
            with self.subTest(trap=trap):
                self.assertIsNone(extract_jd_facts(trap, include_industry=True).industry)


class TestEngineAndPipelineV9(unittest.TestCase):
    def test_engine_salary_experience_edu_workmode_jobtype_certs(self):
        jd = """
        Location: Spokane, WA — On Site, Full-Time
        #LI-Onsite
        Base Salary: USD $696 – $1,044 / month
        Qualifications:
        - 7+ years managing programs or large cross-functional initiatives
        - Degree in Computer Science or a related field
        - PMP and Six Sigma Green Belt required
        - Up to 25% travel required
        - Bilingual in Spanish preferred
        Relocation assistance is available.
        """
        out = extract_job({"title": "Program Manager", "location": "Spokane, WA", "description": jd})
        self.assertEqual(out["extraction"]["version"], "jd-v9")
        self.assertEqual(out["salary_min"], 696)
        self.assertEqual(out["salary_max"], 1044)
        self.assertEqual(out["salary_period"], "month")
        self.assertEqual(out["experience_min"], 7.0)
        self.assertIn("College Degree", out["education_requirements"])
        self.assertEqual(out["work_mode"], "Onsite")
        self.assertEqual(out["job_type"], "full_time")
        self.assertIn("PMP", out["extraction"]["certifications"])
        self.assertIn("Six Sigma", out["extraction"]["certifications"])
        self.assertIn("25%", out["extraction"]["travel"])
        self.assertTrue(out["extraction"]["relocation_assistance"])
        self.assertIn("Spanish", out["extraction"]["languages"])

    def test_dual_annual_hourly_salary(self):
        jd = "Expected Salary: $130k-$190k/year ($62-$91/hour)."
        out = extract_job({"title": "Engineer", "location": "Remote, US", "description": jd})
        self.assertEqual(out["salary_min"], 130000)
        self.assertEqual(out["salary_max"], 190000)
        self.assertEqual(out["salary_period"], "year")

    def test_zero_fabrication_in_enrich_record(self):
        rec = enrich_record({"job_id": "1", "title": "Senior Software Engineer", "content": ""})
        self.assertEqual(rec["education"], "")
        self.assertEqual(rec["study_qualifications"], "")
        self.assertIsNone(rec["experience_min"])
        self.assertEqual(rec["h1b_status"], "unknown")
        self.assertEqual(rec["extraction_version"], "jd-v9")

    def test_cap_plain_text_preserves_head_and_tail(self):
        text = "ABOUT_US " + ("x" * 10000) + " NO_VISA_SPONSORSHIP"
        capped = cap_plain_text(text, max_chars=2000)
        self.assertLessEqual(len(capped), 2050)
        self.assertIn("ABOUT_US", capped)
        self.assertIn("NO_VISA_SPONSORSHIP", capped)

    def test_company_industry_consensus(self):
        idx = build_company_industry_index([
            {"company": "Magna International Inc.", "industry": "Automotive", "evidence": "automotive supplier", "job_id": "j1"},
            {"company": "Ambiguous Corp", "industry": "Technology", "evidence": "software", "job_id": "j2"},
            {"company": "Ambiguous Corp", "industry": "Healthcare", "evidence": "healthcare", "job_id": "j3"},
        ])
        self.assertEqual(lookup_company_industry(idx, "Magna International")["industry"], "Automotive")
        self.assertIsNone(lookup_company_industry(idx, "Ambiguous Corp"))

    def test_model_validator_rejects_hallucinations(self):
        job = extract_job({
            "title": "Engineer",
            "location": "US",
            "description": "We cannot sponsor visas for this role. Must have Python experience.",
        })
        res = validate_claims(job, {"claims": [
            {"field": "salary", "value": "$200,000", "quote": "Pays $200,000 per year", "requirement": "mentioned"},
            {"field": "h1b_status", "value": "yes", "quote": "We cannot sponsor visas for this role.", "requirement": "required"},
            {"field": "skills", "value": "Python", "quote": "Must have Python experience.", "requirement": "required"},
        ]})
        self.assertEqual(res["extraction"]["model"]["rejected_claims"], 2)
        self.assertEqual(res["extraction"]["model"]["accepted_claims"], 1)
        self.assertIsNone(res["salary_min"])

    def test_sync_to_neon_preserves_all_key_columns(self):
        for col in ("h1b_status", "visa_sponsorship_status", "basic_qualifications", "preferred_qualifications", "key_responsibilities", "extraction"):
            self.assertIn(col, sync_to_neon.PUBLIC_JOBS_COLUMNS)
        row = sync_to_neon.transform_public_job({
            "platform": "greenhouse", "job_id": "g1", "title": "Buyer", "company_name": "Acme",
            "content": "We are a manufacturing company.", "h1b_status": "no", "visa_sponsorship_status": "no",
            "industry": "Manufacturing", "industry_source": "jd", "reports_to": "Director of Sourcing",
            "basic_qualifications": "5+ years sourcing", "preferred_qualifications": "MBA",
            "key_responsibilities": "Manage suppliers", "security_clearance": "Secret",
        }, "ats-harvest")
        self.assertEqual(row["h1b_status"], "no")
        self.assertEqual(row["visa_sponsorship_status"], "no")
        self.assertEqual(row["basic_qualifications"], "5+ years sourcing")
        self.assertEqual(row["extraction"]["industry"], "Manufacturing")
        self.assertEqual(row["extraction"]["reports_to"], "Director of Sourcing")
        self.assertEqual(row["extraction"]["security_clearance"], "Secret")

    def test_cross_repo_hash_parity(self):
        base = ROOT.parent
        def sha(p: Path) -> str:
            return hashlib.sha256(p.read_bytes()).hexdigest()
        jd_ref = sha(ROOT / "matching" / "jd_facts.py")
        for repo in ("getworkin-reposts", "getworkin-suggest", "getworkin-freehire-visible"):
            p = base / repo / "matching" / "jd_facts.py"
            if p.exists():
                self.assertEqual(sha(p), jd_ref, f"Drift detected in {p}")
        eng_ref = sha(ROOT / "scrapers" / "job_extraction" / "engine.py")
        p_eng = base / "btempnew-data-pipeline" / "dashboard" / "job_extraction" / "engine.py"
        if p_eng.exists():
            self.assertEqual(sha(p_eng), eng_ref, f"Drift detected in {p_eng}")


if __name__ == "__main__":
    unittest.main()
