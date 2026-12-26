"""Offline tests for the Fountain (web.fountain.com JSON) and Avature (SearchJobs HTML) scrapers."""
import asyncio
import unittest
from urllib.parse import parse_qs, urlparse

import extract_live_jobs as elj


class FakeHTTP:
    def __init__(self, json_routes=None, text_routes=None):
        self.json_routes = json_routes or {}
        self.text_routes = text_routes or {}
        self.calls = []

    async def get_json(self, url, headers=None, max_retries=2):
        self.calls.append(url)
        return self.json_routes.get(url, (404, None))

    async def get_text(self, url, headers=None, max_retries=2):
        self.calls.append(url)
        return self.text_routes.get(url, (404, None))


def run(coro):
    return asyncio.run(coro)


def opening(i, state="NC", address=None):
    return {
        "id": f"id-{i}",
        "to_param": f"crew-member-{i}",
        "title": f"Crew  Member {i}",
        "location_name": f"#{i} Store",
        "location_address": address if address is not None else f"1 Main St, Charlotte, {state} 28202, USA",
        "location_state_code": state,
        "job_type": "permanent",
    }


class FountainBoardPartsTest(unittest.TestCase):
    def test_new_host_with_brand_and_country(self):
        self.assertEqual(
            elj._fountain_board_parts("https://web.fountain.com/c/bojangles/bojangles/US"),
            ("bojangles", "bojangles", "US"))

    def test_old_apply_host_maps_to_account(self):
        self.assertEqual(elj._fountain_board_parts("https://apply.fountain.com/wedriveu"), ("wedriveu", "", ""))
        self.assertEqual(elj._fountain_board_parts("wedriveu"), ("wedriveu", "", ""))

    def test_bad_slug_rejected(self):
        self.assertEqual(elj._fountain_board_parts("https://web.fountain.com/c/"), ("", "", ""))
        self.assertEqual(elj._fountain_board_parts("../etc"), ("", "", ""))


class ExtractFountainTest(unittest.TestCase):
    def test_paginates_and_builds_job_links(self):
        base = "https://web.fountain.com/c/bojangles/bojangles/US.json?per_page=100"
        http = FakeHTTP(json_routes={
            f"{base}&page=1": (200, {"openings": [opening(1), opening(2)], "pagination": {"next_page": 2}}),
            f"{base}&page=2": (200, {"openings": [opening(2), opening(3)], "pagination": {"next_page": None}}),
        })
        status, jobs = run(elj.extract_fountain(http, "https://web.fountain.com/c/bojangles/bojangles/US", False))
        self.assertEqual(status, 200)
        self.assertEqual([j["job_id"] for j in jobs], ["fountain_bojangles_id-1", "fountain_bojangles_id-2", "fountain_bojangles_id-3"])
        first = jobs[0]
        self.assertEqual(first["title"], "Crew Member 1")
        self.assertEqual(first["apply_url"], "https://web.fountain.com/c/bojangles/bojangles/US/crew-member-1")
        self.assertEqual(first["is_us"], 1)
        self.assertEqual(first["employment_type"], "Full-time")
        self.assertEqual(first["posted_at"], "")
        self.assertEqual(first["content"], "")

    def test_account_only_board_uses_account_as_brand(self):
        http = FakeHTTP(json_routes={
            "https://web.fountain.com/c/wedriveu.json?per_page=100&page=1":
                (200, {"openings": [opening(7, state="CA", address="Oakland, CA, US")], "pagination": {}}),
        })
        status, jobs = run(elj.extract_fountain(http, "https://apply.fountain.com/wedriveu", False))
        self.assertEqual(status, 200)
        self.assertEqual(jobs[0]["apply_url"], "https://web.fountain.com/c/wedriveu/wedriveu/US/crew-member-7")

    def test_missing_board_returns_its_status(self):
        status, jobs = run(elj.extract_fountain(FakeHTTP(), "gone-company", False))
        self.assertEqual((status, jobs), (404, []))

    def test_detail_fetch_skips_fountain_pages(self):
        http = FakeHTTP()
        text, meta = run(elj.fetch_jd_content_on_demand(
            http, "fountain", "https://web.fountain.com/c/a/a/US/crew-member-1"))
        self.assertEqual((text, meta), ("", {}))
        self.assertEqual(http.calls, [])


def avature_card(job_id, title, subtitle):
    url = f"https://koch.avature.net/en_US/careers/JobDetail/{title.replace(' ', '-')}/{job_id}"
    share = url.replace(":", "%3A").replace("/", "%2F")
    return (
        f'<article><h3><a href="{url}"> {title} </a></h3>'
        f'<div class="article__header__text__subtitle">{subtitle}</div>'
        f'<a class="button" href="{url}">Apply</a>'
        f'<a href="https://www.facebook.com/sharer/sharer.php?u={share}">Facebook</a></article>'
    )


class AvatureTest(unittest.TestCase):
    def test_search_url_from_board_urls(self):
        self.assertEqual(elj._avature_search_url("https://koch.avature.net/en_US"),
                         "https://koch.avature.net/en_US/careers/SearchJobs")
        self.assertEqual(elj._avature_search_url("https://dpdhlgroup.avature.net/jobs"),
                         "https://dpdhlgroup.avature.net/jobs/SearchJobs")
        self.assertEqual(elj._avature_search_url("https://bloomberg.avature.net/careers/SearchJobs"),
                         "https://bloomberg.avature.net/careers/SearchJobs")
        self.assertEqual(elj._avature_search_url("aesc.avature.net"), "https://aesc.avature.net/careers/SearchJobs")

    def test_card_fields_labelled_location(self):
        card = ('<div class="article__content__field__label"> Location: </div>'
                '<div class="article__content__field__value"> Wichita, Kansas </div>')
        self.assertEqual(elj._avature_card_fields(card), ("Wichita, Kansas", ""))

    def test_card_fields_subtitle_drops_noise(self):
        card = ('<div class="article__header__text__subtitle"><span> Germany </span> • <span> Hamburg </span> • '
                '<span> Professional </span> • <span> 22-Dec-2026 </span><span>Req #: 1001</span></div>')
        self.assertEqual(elj._avature_card_fields(card), ("Germany, Hamburg", "22-Dec-2026"))

    def test_extract_pages_dedupes_and_skips_test_jobs(self):
        base = "https://koch.avature.net/en_US/careers/SearchJobs"
        page1 = "".join([
            avature_card("1", "Product Engineer", "<span>Wichita, Kansas, United States</span><span>Posted 21-Dec-2026</span>"),
            avature_card("2", "Test Job please do not apply", "<span>Mauritius</span>"),
        ])
        page2 = avature_card("3", "Plant Manager", "<span>Atlanta, GA, United States</span>")
        http = FakeHTTP(text_routes={
            base: (200, page1),
            f"{base}?jobOffset=2": (200, page2),
            f"{base}?jobOffset=3": (200, page2),
        })
        status, jobs = run(elj.extract_avature(http, "https://koch.avature.net/en_US", False))
        self.assertEqual(status, 200)
        self.assertEqual([j["title"] for j in jobs], ["Product Engineer", "Plant Manager"])
        self.assertEqual(jobs[0]["location"], "Wichita, Kansas, United States")
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertEqual(jobs[0]["posted_at"][:10], "2026-12-21")
        self.assertEqual(jobs[0]["job_id"], "avature_koch.avature.net_1")
        self.assertEqual(urlparse(http.calls[-1]).query, "jobOffset=3")
        self.assertEqual(parse_qs(urlparse(http.calls[1]).query), {"jobOffset": ["2"]})

    def test_blocked_board_returns_status(self):
        http = FakeHTTP(text_routes={"https://cbre.avature.net/careers/SearchJobs": (202, None)})
        self.assertEqual(run(elj.extract_avature(http, "https://cbre.avature.net/careers", False)), (202, []))

    def test_registered_and_url_routed(self):
        self.assertIs(elj.PLATFORM_HANDLERS["avature"], elj.extract_avature)
        self.assertIs(elj.PLATFORM_HANDLERS["fountain"], elj.extract_fountain)


if __name__ == "__main__":
    unittest.main()
