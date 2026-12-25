"""Modular ATS adapter registry merged into extract_live_jobs.PLATFORM_HANDLERS."""
from __future__ import annotations

from typing import Any, Callable, Dict, FrozenSet, List, Tuple

from .wave0_local import extract_join, extract_personio, extract_teamtailor
from .wave1_us_api import (
    extract_applicantpro,
    extract_clearcompany,
    extract_comeet,
    extract_crelate,
    extract_hireology,
    extract_isolved_hire,
    extract_jibe,
    extract_jobscore,
    extract_neogov,
    extract_paycor,
    extract_recruiterflow,
)

HandlerFn = Callable[..., Any]

ADAPTER_HANDLERS: Dict[str, HandlerFn] = {
    # Wave 0 (existing exports in exports/us_*_companies.csv)
    "join": extract_join,
    "join_com": extract_join,
    "personio": extract_personio,
    "teamtailor": extract_teamtailor,
    # Wave 1 (pure-HTTP API / Atom / RSS / JSON feeds)
    "hireology": extract_hireology,
    "applicantpro": extract_applicantpro,
    "isolved_hire": extract_isolved_hire,
    "paycor": extract_paycor,
    "neogov": extract_neogov,
    "clearcompany": extract_clearcompany,
    "comeet": extract_comeet,
    "recruiterflow": extract_recruiterflow,
    "jibe": extract_jibe,
    "jobscore": extract_jobscore,
    "crelate": extract_crelate,
}

# Platforms where load_companies() should forward board_url rather than bare slug
# so custom domains, regional TLDs, and query-param clientIds survive intact.
URL_ROUTED_PLATFORMS: FrozenSet[str] = frozenset({
    "personio",
    "teamtailor",
    "paycor",
    "neogov",
    "clearcompany",
    "comeet",
    "jibe",
    "applicantpro",
    "isolved_hire",
})

# Reserved for future bulk single-source feeds (extended timeout in run_extractor).
SINGLE_SOURCE_PLATFORMS: FrozenSet[str] = frozenset()

__all__ = [
    "ADAPTER_HANDLERS",
    "URL_ROUTED_PLATFORMS",
    "SINGLE_SOURCE_PLATFORMS",
]
