"""Deterministic company-level industry consensus builder.

Propagates unambiguous explicit employer self-descriptions ("We are a global
automotive supplier") across other postings from the exact same normalized
employer — including metadata-only shards — without ever guessing from skills,
customers, or job titles.
"""
from __future__ import annotations

from collections import Counter, defaultdict
import re
from typing import Any, Iterable

_LEGAL_SUFFIX = re.compile(
    r'(?:,?\s+(?:inc|incorporated|llc|l\.l\.c|llp|l\.p|lp|corp|corporation|co|company|'
    r'ltd|limited|plc|gmbh|ag|sa|s\.a|bv|nv|pty|holdings|group|usa|u\.s\.a|us|na|global))\b\.?',
    re.I,
)
_GENERIC_NAMES = frozenset({
    'confidential', 'unknown', 'company', 'employer', 'careers', 'jobs', 'hiring',
    'recruiting', 'staffing', 'inc', 'llc', 'corp', 'n/a', 'none', 'tbd', 'na',
})


def normalize_company_key(name: str | None) -> str:
    if not name:
        return ''
    cleaned = re.sub(r'\s*\([^)]*\)\s*$', '', str(name).strip())
    for _ in range(2):
        cleaned = _LEGAL_SUFFIX.sub('', cleaned).strip(' ,.-')
    cleaned = re.sub(r'[^a-z0-9]+', ' ', cleaned.casefold()).strip()
    if len(cleaned) < 3 or cleaned in _GENERIC_NAMES:
        return ''
    return cleaned


def build_company_industry_index(
    observations: Iterable[dict[str, Any]],
    *,
    min_share: float = 0.80,
    min_support_if_conflict: int = 3,
) -> dict[str, dict[str, Any]]:
    """Build {normalized_company: {industry, evidence, source_job_id, support_count, conflict_count}}.

    Each observation requires:
      - company: raw employer name
      - industry: canonical label extracted from an explicit self-statement
      - evidence: verbatim quote
      - job_id: source posting identifier
    """
    counts: dict[str, Counter[str]] = defaultdict(Counter)
    sample_ev: dict[tuple[str, str], tuple[str, str]] = {}

    for obs in observations:
        ind = (obs.get('industry') or '').strip()
        if not ind:
            continue
        key = normalize_company_key(obs.get('company'))
        if not key:
            continue
        counts[key][ind] += 1
        pair = (key, ind)
        if pair not in sample_ev:
            sample_ev[pair] = (str(obs.get('evidence') or '')[:200], str(obs.get('job_id') or ''))

    index: dict[str, dict[str, Any]] = {}
    for key, counter in counts.items():
        total = sum(counter.values())
        winner, win_count = counter.most_common(1)[0]
        conflict_count = total - win_count
        if conflict_count == 0:
            accepted = win_count >= 1
        else:
            accepted = win_count >= min_support_if_conflict and (win_count / total) >= min_share
        if accepted:
            ev, src_id = sample_ev[(key, winner)]
            index[key] = {
                'industry': winner,
                'industry_source': 'company_consensus',
                'industry_evidence': ev,
                'source_job_id': src_id,
                'support_count': win_count,
                'conflict_count': conflict_count,
            }
    return index


def lookup_company_industry(index: dict[str, dict[str, Any]], company: str | None) -> dict[str, Any] | None:
    key = normalize_company_key(company)
    if not key:
        return None
    return index.get(key)
