"""Conservative, evidence-backed JD facts shared by extraction and SQL filters.

No company sponsorship history or silence in a posting establishes H-1B support.
Patterns intentionally use PostgreSQL/Python-compatible syntax (no \\b in shared
SQL patterns; use \\m/\\M or explicit boundary groups).
"""
from __future__ import annotations

from html import unescape
import re
from typing import Literal

try:
    from pydantic import BaseModel, Field
except ImportError:  # pragma: no cover - lightweight fallback for standalone runner
    class BaseModel:
        def __init__(self, **kwargs):
            for k, v in kwargs.items():
                setattr(self, k, v)

    def Field(default_factory=list):
        return default_factory() if callable(default_factory) else default_factory

SponsorshipStatus = Literal['yes', 'no', 'conditional', 'conflicting', 'unknown']
IndustrySource = Literal['board', 'jd', 'company_consensus', 'model_verified']


class JDFacts(BaseModel):
    industry: str | None = None
    industry_source: IndustrySource | None = None
    industry_evidence: str | None = None
    reports_to: str | None = None
    reports_to_evidence: str | None = None
    h1b_status: SponsorshipStatus = 'unknown'
    visa_sponsorship_status: SponsorshipStatus = 'unknown'
    citizenship_required: bool | None = None
    security_clearance: str | None = None
    clearance_evidence: str | None = None
    sponsorship_evidence: list[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Abbreviation-safe normalization & sentence splitting
# ---------------------------------------------------------------------------

_DOT_PLACEHOLDER = '\u2024'  # one dot leader; restored to '.' after splitting
_ABBR_PATTERN = (
    r'(?:U\.S\.(?:A\.)?|U\.K\.|U\.N\.|E\.U\.|V\.P\.|'
    r'Sr\.|Jr\.|Dr\.|Mr\.|Ms\.|Mrs\.|Mgr\.|Dir\.|Asst\.|Assoc\.|Dept\.|'
    r'Inc\.|LLC\.|Corp\.|Co\.|Ltd\.|St\.|Ave\.|Blvd\.|No\.|'
    r'e\.g\.|i\.e\.|vs\.|etc\.|'
    r'FL\.|CA\.|NY\.|TX\.|WA\.|VA\.|MD\.|IL\.|PA\.|MA\.|GA\.|OH\.|NC\.|NJ\.|CO\.|AZ\.|MI\.)'
)
_RE_ABBR = re.compile(r'(?<![A-Za-z])(' + _ABBR_PATTERN + r')', re.I)
RE_SPLIT = re.compile(r'(?<=[.!?;])\s+|\n+')


def plain_text(value: str) -> str:
    value = re.sub(r'<(?:br\s*/?|/p|/div|/li|/h[1-6]|/tr)\s*>', '\n', value or '', flags=re.I)
    value = unescape(re.sub(r'<[^>]+>', ' ', value))
    value = value.replace('\xa0', ' ')
    return re.sub(r'[\t\r ]+', ' ', value).strip()


def plain_sql(body: str) -> str:
    body = f"regexp_replace(regexp_replace({body}, '<(br[^>]*|/p|/div|/li|/h[1-6]|/tr)>', E'\\n', 'gi'), '<[^>]+>', ' ', 'g')"
    for entity, replacement in [
        ('&nbsp;', ' '), ('&#160;', ' '), ('&#xA0;', ' '),
        ('&amp;', '&'), ('&quot;', '"'), ('&#39;', "'"), ('&#x27;', "'"),
    ]:
        replacement = replacement.replace("'", "''")
        body = f"replace({body}, '{entity}', '{replacement}')"
    return body


def mask_abbreviations(text: str) -> str:
    return _RE_ABBR.sub(lambda m: m.group(1).replace('.', _DOT_PLACEHOLDER), text)


def unmask_abbreviations(text: str) -> str:
    return text.replace(_DOT_PLACEHOLDER, '.')


def split_sentences(text: str) -> list[str]:
    cleaned = plain_text(text)
    if not cleaned:
        return []
    masked = mask_abbreviations(cleaned)
    return [unmask_abbreviations(s).strip(' •-*\t') for s in RE_SPLIT.split(masked) if s.strip(' •-*\t')]


def _mask_abbreviations_sql(expr: str) -> str:
    # Mask common abbreviations that break sentence splits (especially U.S. citizen).
    masked = f"regexp_replace({expr}, 'U\\.S\\.', 'U{_DOT_PLACEHOLDER}S{_DOT_PLACEHOLDER}', 'gi')"
    masked = f"regexp_replace({masked}, 'U\\.S\\.A\\.', 'U{_DOT_PLACEHOLDER}S{_DOT_PLACEHOLDER}A{_DOT_PLACEHOLDER}', 'gi')"
    masked = f"regexp_replace({masked}, '(^|[^A-Za-z])(Sr|Jr|Dr|Mr|Ms|Mrs|Mgr|Dir|Asst|Dept|Inc|Corp|Ltd)\\.', E'\\\\1\\\\2{_DOT_PLACEHOLDER}', 'gi')"
    return masked


# ---------------------------------------------------------------------------
# Sponsorship, H-1B, citizenship, and security clearance
# ---------------------------------------------------------------------------

H1 = r'h[ ‐‑–—-]?1[ ‐‑–—-]?b'
US_MOD = r'((u\.?s\.?|united states|us)\s+)?'
VISA_KIND = r'(visa|immigration|employment\s+visa|work\s+visa|employment|work|' + H1 + r')'
VISA = US_MOD + VISA_KIND
VISA_NOUN = US_MOD + r'(visas?|immigration|employment\s+visas?|work\s+visas?|' + H1 + r')'
OPT_CPT = r'(stem[- ]opt|opt\s*/\s*cpt|opt|cpt)'
OTHER_VISA = r'(tn|o[ -]?1|l[ -]?1|e[ -]?3|green\s+card|permanent\s+residen\w*|perm)'
GAP = r'[^.!?\n]{0,75}'
NEG = r'(unable\s+to|not\s+able\s+to|cannot|can\s+not|will\s+not|do\s+not|does\s+not|won.t|don.t|doesn.t|not\s+currently\s+able\s+to|aren.t\s+able\s+to|isn.t\s+able\s+to)'
WITHOUT = r'without\s+(the\s+need\s+for\s+|requiring\s+)?((current|now)\s+or\s+(in\s+the\s+)?future\s+)?(restriction\s+or\s+)?'
NOT_REQ_GUARD = r'(?!\s+(required|needed|restrictions|limitations|for\s+an?\s+export))'

# Availability statements only. Questions about the applicant are not statements.
NO = '|'.join([
    NEG + r'\s+(currently\s+)?((provide|offer|support|extend)\s+)?(assistance\s+or\s+)?(' + VISA + r'\s+)?sponsor(ship)?(\s+for\s+(' + VISA_NOUN + r'|employment\s+visas?))?',
    r'no\s+((current|now)\s+or\s+future\s+|current\s+|future\s+)?(' + VISA + r'\s+)?sponsorship' + NOT_REQ_GUARD,
    r'(' + VISA + r'\s+)?sponsorship\s+(is\s+|are\s+|will\s+)?(not\s+(be\s+)?(currently\s+)?(available|provided|offered|supported|considered|possible|eligible)|unavailable|unsupported)',
    r'(must|need\s+to|required\s+to)\s+be\s+[^.!?\n]{0,70}authorized[^.!?\n]{0,70}' + WITHOUT + r'(' + VISA + r'\s+)?sponsorship',
    r'(applicants|candidates)\s+(must|should|need\s+to)\s+[^.!?\n]{0,85}' + WITHOUT + r'(' + VISA + r'\s+)?sponsorship',
    r'only\s+(able\s+)?to\s+consider\s+(candidates|applicants)[^.!?\n]{0,95}' + WITHOUT + r'(' + VISA + r'\s+)?sponsorship',
    r'not\s+considering\s+(candidates|applicants)[^.!?\n]{0,95}(who|that)[^.!?\n]{0,55}(require|need)\s+((current|now)\s+or\s+future\s+)?(' + VISA + r'\s+)?sponsorship',
    r'without\s+requiring\s+((current|now)\s+or\s+(in\s+the\s+)?future\s+)?(' + VISA + r'\s+)?sponsorship(?!\s+for\s+an?\s+export)',
    r'authorization\s+to\s+work[^.!?\n]{0,60}' + WITHOUT + r'(' + VISA + r'\s+)?sponsorship(?!\s+for\s+an?\s+export)',
    r'(not\s+eligible|ineligible)\s+for\s+(' + VISA + r'\s+)?sponsorship',
    VISA + r'\s+sponsorship\s*:\s*no($|[^a-z])',
    r'(' + VISA + r'\s+)?sponsorship' + GAP + r'not\s+(available\s+)?for\s+(this|the)\s+(role|position)',
    r'(candidates|applicants)\s+(requiring|who\s+require|who\s+need)\s+(' + VISA + r'\s+)?sponsorship\s+(are\s+)?(not\s+eligible|ineligible|not\s+considered)',
    NEG + r'\s+(sponsor|sponsor\s+or\s+transfer)\s+' + VISA_NOUN,
    r'(u\.?s\.?|united states)\s+citizenship\s+(is\s+)?(required|only)',
    r'(^|[^a-z])citizenship\s+(is\s+)?required',
    r'(must|required\s+to)\s+be\s+(a\s+)?(u\.?s\.?|united states)\s+citizen',
    r'(^|[^a-z])(u\.?s\.?\s*)?citizen,\s*(u\.?s\.?\s*)?national,\s*or\s*lawful\s+permanent\s+resident',
    r'sponsorship\s+(is\s+)?(not\s+available|unavailable)',
])
YES = '|'.join([
    VISA_NOUN + r'\s+sponsorship\s+(is\s+|will\s+be\s+)?(available|provided|offered|supported)',
    r'(we|the\s+company|this\s+employer)\s+(actively\s+)?(will|can|does)\s+(provide\s+|offer\s+|support\s+)?' + VISA_NOUN + r'\s+sponsor(ship)?',
    r'(we|the\s+company|this\s+employer)\s+(provide|offer|support)s?\s+' + VISA_NOUN + r'\s+sponsorship',
    H1 + r'\s+(sponsorship\s+)?(is\s+)?(available|provided|offered|supported)',
    r'(we|the\s+company|this\s+employer)\s+(will|can)\s+sponsor\s+' + H1,
    r'(we|the\s+company|this\s+employer)\s+sponsors?\s+' + VISA_NOUN,
    VISA_NOUN + r'\s+sponsorship\s*:\s*yes($|[^a-z])',
    r'visa\s+sponsorship\s+(is\s+)?available',
    r'(open\s+to\s+sponsoring)\s+' + VISA_NOUN,
    OTHER_VISA + r'\s+(visa\s+)?sponsorship\s+(is\s+)?(available|provided|offered|supported)',
])
H1_YES = '|'.join([
    H1 + r'\s+(sponsorship\s+)?(is\s+|will\s+be\s+)?(available|provided|offered|supported)',
    r'(we|the\s+company|this\s+employer)\s+(actively\s+)?(will|can|does)\s+(provide\s+|offer\s+|support\s+)?' + H1 + r'\s+sponsor(ship)?',
    r'(we|the\s+company|this\s+employer)\s+(provide|offer|support)s?\s+' + H1 + r'\s+sponsorship',
    r'(we|the\s+company|this\s+employer)\s+(will|can)\s+sponsor\s+' + H1,
    r'(we|the\s+company|this\s+employer)\s+sponsors?\s+' + H1,
    H1 + r'\s+sponsorship\s*:\s*yes($|[^a-z])',
    r'(open\s+to\s+sponsoring)\s+' + H1,
])
CONDITIONAL = '|'.join([
    VISA_NOUN + GAP + r'(may\s+be|might\s+be|could\s+be|case[- ]by[- ]case|subject\s+to|depending\s+on|considered|consideration|eligible\s+candidates|qualified\s+candidates)',
    r'(may|might|could)\s+(provide\s+|offer\s+|support\s+)?' + VISA_NOUN + r'\s+sponsorship',
    H1 + GAP + r'(transfer|transfers|existing|current\s+holders)',
    r'(consider|accept|welcome)\s+[^.!?\n]{0,35}' + H1 + r'\s+(candidates|applicants|holders)',
    r'(^|[^a-z])' + OPT_CPT + r'\s+(candidates?|applicants?|holders?|welcome|accepted|eligible|considered)',
    r'(green\s+card|perm)\s+(sponsorship\s+)?(may\s+be|is\s+considered|after\s+)',
])
H1_NO = '|'.join([
    NEG + GAP + H1 + r'\s*(visa\s+)?(sponsor|applications|candidates)',
    r'no\s+' + H1 + r'\s+(visas?|sponsorship)' + NOT_REQ_GUARD,
])
CITIZENSHIP_EXPLICIT_PATTERN = '|'.join([
    r'(u\.?s\.?|united states)\s+citizenship\s+(is\s+)?(required|only)',
    r'(^|[^a-z])citizenship\s+(is\s+)?required',
    r'(must|required\s+to)\s+be\s+(a\s+)?(u\.?s\.?|united states)\s+citizen',
    r'(^|[^a-z])(u\.?s\.?\s*)?citizen,\s*(u\.?s\.?\s*)?national,\s*or\s*lawful\s+permanent\s+resident',
])

QUESTION = re.compile(r'^(?:\W)*(do you|will you|would you|are you|does the applicant|will the applicant)\b', re.I)
EEO_PATTERN = r'(do not discriminate|does not discriminate|without regard to|regardless of|equal (employment )?opportunity|protected (class|characteristic|status))'
RE_EEO = re.compile(EEO_PATTERN, re.I)
NON_EMPLOYMENT_PATTERN = (
    r'(^|[^a-z])('
    r'event sponsorship|charitable sponsorship|donor sponsorship|sports sponsorship|conference sponsorship|'
    r'sponsorship for an? export (license|licence)|'
    r'company[- ]sponsored (team|volunteer|training|contribution|event|events|program|programs|benefit|benefits|health|wellness|retirement|401k|certification|social|learning|activities)|'
    r'business sponsors?|executive sponsors?|project sponsors?|program sponsors?|'
    r'agency,\s*sponsorship|spt,\s*cpt|cone penetration'
    r')($|[^a-z])'
)
NON_EMPLOYMENT = re.compile(NON_EMPLOYMENT_PATTERN, re.I)
RE_NOT_REQUIRED_SPONSOR = re.compile(
    r'(^|[^a-z])(?:no\s+(?:(?:' + VISA + r')\s+)?sponsorship\s+(?:is\s+)?(?:required|needed)|'
    r'(?:(?:' + VISA + r')\s+)?sponsorship\s+(?:is\s+)?not\s+(?:required|needed))',
    re.I,
)

# Pre-compiled regexes
RE_H1 = re.compile(H1, re.I)
RE_NO = re.compile(NO, re.I)
RE_YES = re.compile(YES, re.I)
RE_CONDITIONAL = re.compile(CONDITIONAL, re.I)
RE_H1_YES = re.compile(H1_YES, re.I)
RE_H1_NO = re.compile(H1_NO, re.I)
RE_CITIZENSHIP_EXPLICIT = re.compile(CITIZENSHIP_EXPLICIT_PATTERN, re.I)
# "US Citizenship Required for this Position: No" / "citizenship is not required".
RE_CITIZENSHIP_NOT_REQUIRED = re.compile(
    r'(?:(?:u\.?s\.?|united\s+states)\s+)?citizenship\s+(?:is\s+)?(?:required|needed)[^.:\n]{0,40}:\s*(?:no|n/?a|none|not\s+required)\b|'
    r'(?:(?:u\.?s\.?|united\s+states)\s+)?citizenship\s+(?:is\s+)?not\s+(?:required|needed)|'
    r'no\s+(?:(?:u\.?s\.?|united\s+states)\s+)?citizenship\s+(?:is\s+)?(?:required|needed)',
    re.I,
)
# A company-wide policy ("required for all positions with a government clearance") says nothing about this role.
RE_CITIZENSHIP_SCOPED = re.compile(
    r'(?:(?:u\.?s\.?|united\s+states)\s+)?citizenship\s+(?:is\s+)?required\s+for\s+(?:all\s+|any\s+|certain\s+|some\s+)?'
    r'(?:positions|roles|jobs|employees)\s+(?:with|that|requiring|which|in|where)\b[^.!?\n]*',
    re.I,
)
# "a U.S. citizen or hold a Green Card", "citizen, lawful permanent resident, or protected individual":
# permanent residents qualify, so citizenship itself is not required (sponsorship still is not offered).
RE_CITIZENSHIP_ALTERNATIVE = re.compile(
    r'citizen\w*\s*(?:,|/|\bor\b)[^.!?\n]{0,45}?(?:green\s*card|(?:lawful\s+)?permanent\s+residen\w*|u\.?s\.?\s+persons?|protected\s+individual|national)',
    re.I,
)
# Every sponsorship/citizenship rule names one of these words; other sentences are skipped cheaply.
RE_SENTENCE_GATE = re.compile(r'sponsor|visa|immigration|citizen|opt|cpt|green\s*card|perm|' + H1, re.I)
RE_SPONSOR_GATE = re.compile(r'(?:visa|sponsor|h[ ‐‑–—-]?1[ ‐‑–—-]?b|immigration|citizen|work authoriz|clearance|top[- ]?secret|ts\s*/\s*sci|\bactive\s+secret\b|opt|cpt|green card|permanent residen)', re.I)
RE_CLEARANCE_NONE = re.compile(r'clearance(?:\s+type|\s+required|\s+requirement)?\s*[:\-]?\s*(?:none|not required|n/a|not applicable|no clearance)', re.I)
RE_CLEARANCE_LEVELS = [
    ('TS/SCI', re.compile(r'\bTS\s*/\s*SCI\b|\btop[- ]secret\s*/\s*sci\b|\btop[- ]secret\b[^.;\n]{0,30}?\bSCI\b', re.I)),
    ('Top Secret', re.compile(r'\btop[- ]secret\b|\bsecurity clearance\s*:\s*ts\b', re.I)),
    ('DOE Q', re.compile(r'\bDOE\s+Q\s+clearance\b|\bQ\s+clearance\b', re.I)),
    ('DOE L', re.compile(r'\bDOE\s+L\s+clearance\b|\bL\s+clearance\b', re.I)),
    ('Secret', re.compile(r'\bactive\s+secret\b|\bsecret\s+(?:security\s+)?clearance\b|\bclearance\s*:\s*secret\b', re.I)),
    ('Public Trust', re.compile(r'\bpublic\s+trust\b(?:\s+clearance)?', re.I)),
]
RE_CLEARANCE_WORD = re.compile(r'clearance|public\s+trust|top[- ]?secret|ts\s*/\s*sci|\bactive\s+secret\b', re.I)
RE_REPORT_GATE = re.compile(r'\b(?:report|under\s+the\s+(?:general\s+|direct\s+)?(?:supervision|direction)|accountable\s+to)', re.I)


def _security_clearance(sentences: list[str]) -> tuple[str | None, str | None]:
    for sentence in sentences:
        if not RE_CLEARANCE_WORD.search(sentence):
            continue
        if QUESTION.search(sentence):
            continue
        if RE_CLEARANCE_NONE.search(sentence):
            continue
        if re.search(r'\b(?:without|no)\s+(?:a\s+)?(?:security\s+)?clearance\b', sentence, re.I):
            continue
        for label, pattern in RE_CLEARANCE_LEVELS:
            if pattern.search(sentence):
                return label, sentence
    return None, None


def sponsorship(text: str) -> dict:
    if not text or not RE_SPONSOR_GATE.search(text):
        return dict(
            h1b_status='unknown',
            visa_sponsorship_status='unknown',
            citizenship_required=None,
            security_clearance=None,
            clearance_evidence=None,
            sponsorship_evidence=[],
        )

    sentences = split_sentences(text)
    clearance, clearance_ev = _security_clearance(sentences)

    positive, negative, conditional = [], [], []
    h1_positive, h1_negative, h1_conditional = [], [], []
    citizenship_req: bool | None = None

    for sentence in sentences:
        if not sentence or not RE_SENTENCE_GATE.search(sentence):
            continue
        if QUESTION.search(sentence) or NON_EMPLOYMENT.search(sentence):
            continue
        has_sponsor_or_h1 = bool(re.search(r'sponsor|' + H1, sentence, re.I))
        # EEO statements mention "citizenship" as a protected class; skip unless sponsorship is also stated.
        if RE_EEO.search(sentence) and not has_sponsor_or_h1:
            continue
        if RE_NOT_REQUIRED_SPONSOR.search(sentence):
            continue
        # Guard against "CPT" civil-engineering soil testing false positives.
        if re.search(r'\bcpt\b', sentence, re.I) and not re.search(r'\b(opt|visa|sponsor|work auth|stem|f[- ]?1|student)\b', sentence, re.I):
            continue

        # Clauses that state citizenship is not needed, or a blanket policy for other roles, are not refusals.
        sentence = RE_CITIZENSHIP_SCOPED.sub(' ', RE_CITIZENSHIP_NOT_REQUIRED.sub(' citizenship_waived ', sentence))
        if 'citizenship_waived' in sentence and citizenship_req is None:
            citizenship_req = False
        if RE_CITIZENSHIP_EXPLICIT.search(sentence):
            if RE_CITIZENSHIP_ALTERNATIVE.search(sentence):
                if citizenship_req is None:
                    citizenship_req = False
            else:
                citizenship_req = True

        no = bool(RE_NO.search(sentence))
        yes = bool(RE_YES.search(sentence))
        maybe = bool(RE_CONDITIONAL.search(sentence))
        h1 = bool(RE_H1.search(sentence))
        # Refusals take precedence inside a sentence; contradictory sentences
        # are preserved as conflicting rather than silently choosing one.
        if no:
            negative.append(sentence)
            h1_negative.append(sentence)  # a blanket visa or citizenship refusal also excludes H-1B
        elif RE_H1_NO.search(sentence):
            h1_negative.append(sentence)
        elif maybe:
            conditional.append(sentence)
            if h1:
                h1_conditional.append(sentence)
        elif yes:
            positive.append(sentence)
            if RE_H1_YES.search(sentence):
                h1_positive.append(sentence)

    def status(yes_list, no_list, maybe_list):
        if no_list and (yes_list or maybe_list):
            return 'conflicting'
        if no_list:
            return 'no'
        if maybe_list:
            return 'conditional'
        if yes_list:
            return 'yes'
        return 'unknown'

    return dict(
        h1b_status=status(h1_positive, h1_negative, h1_conditional),
        visa_sponsorship_status=status(positive, negative, conditional),
        citizenship_required=citizenship_req,
        security_clearance=clearance,
        clearance_evidence=clearance_ev,
        sponsorship_evidence=list(dict.fromkeys(positive + negative + conditional + h1_negative + h1_conditional)),
    )


# ---------------------------------------------------------------------------
# Industry (16 canonical labels, broadened evidence-backed self-descriptions)
# ---------------------------------------------------------------------------

# Only explicit employer/industry statements count. Skills, customers, and the
# job's department must not be mistaken for the employer's industry.
# Note: "technology" excludes modifier compounds ("technology-driven", "tech-enabled").
INDUSTRIES = {
    'Manufacturing': (
        r'manufacturing|industrial manufacturing|precision manufacturing|contract manufacturing|'
        r'metal fabrication|machining|packaging|window coverings|blinds|robotics|'
        r'industrial equipment|motion and control'
    ),
    'Technology': (
        r'software|information technology|saas|cloud computing|cloud platform|ai cloud|cybersecurity|'
        r'artificial intelligence|data platform|developer tools|it services|it solutions|'
        r'technology(?!-driven|-enabled|-powered|-focused|-based)'
    ),
    'Semiconductors & Electronics': r'semiconductor|semiconductors|electronics|chipmaker|microelectronics|optoelectronics|hardware',
    'Healthcare': (
        r'healthcare|health care|hospital|health system|medical devices?|medical|diagnostics?|'
        r'home care|home health|behavioral health|telehealth|clinic|veterinary|dental|senior living'
    ),
    'Pharmaceuticals & Biotechnology': (
        r'pharmaceuticals?|biopharmaceuticals?|pharma|biotechnology|biotech|biopharma|'
        r'life sciences?|therapeutics?|genomics?|drug discovery'
    ),
    'Environmental Services': (
        r'environmental services?|waste management|hazardous waste|recycling|remediation|sustainability services?'
    ),
    'Financial Services': (
        r'financial services?|banking|credit union|insurance|insurer|fintech|'
        r'investment advisory|registered investment advisor|asset management|wealth management|'
        r'private equity|venture capital|hedge fund|mortgage|payments?|lending'
    ),
    'Retail & E-commerce': (
        r'retail(?:ing|er)?|e-commerce|ecommerce|direct[- ]to[- ]consumer|d2c|dtc|'
        r'apparel|fashion|footwear|jewelry|beauty|eyewear|grocery|supermarket|department store'
    ),
    'Energy & Utilities': (
        r'energy|utilities|utility|oil and gas|oil & gas|renewable energy|solar|wind|'
        r'power generation|battery|nuclear|water utility'
    ),
    'Aerospace & Defense': r'aerospace|defense|defence|aviation|space|satellite|defense contractor',
    'Automotive': r'automotive|automobile|electric vehicles?|dealership|tier[- ]1 supplier',
    'Transportation & Logistics': (
        r'transportation|logistics|freight|trucking|supply chain|shipping|warehousing|'
        r'3pl|last[- ]mile delivery|parcel delivery|package delivery|airline|rail|maritime'
    ),
    'Food & Consumer Goods': (
        r'food and beverage|food & beverage|consumer goods|cpg|fmcg|food manufacturing|'
        r'prepared foods?|specialty food|food|nutrition|beverage|spirit brands?|spirits|snacks?|bakery|dairy|restaurant|pizza|hospitality|'
        r'personal care|household products'
    ),
    'Construction & Real Estate': (
        r'construction|real estate|multifamily|property management|commercial real estate|'
        r'homebuilder|civil engineering|general contractor|infrastructure'
    ),
    'Consulting & Professional Services': (
        r'consulting|professional services|staffing|recruiting|accounting firm|law firm|attorneys?|'
        r'legal services|service of process|management advisory|business advisory|marketing agency|creative agency|'
        r'social transformation|pr agency|outsourcing|bpo'
    ),
    'Retail & E-commerce': (
        r'retail(?:ing|er)?|e-commerce|ecommerce|direct[- ]to[- ]consumer|d2c|dtc|auctions?|'
        r'apparel|fashion|footwear|jewelry|beauty|eyewear|grocery|supermarket|department store'
    ),
    'Education': r'education|higher education|university|college|school|k-12|edtech',
    'Telecommunications': (
        r'telecommunications|telecom|mobile communications?|wireless|broadband|fiber|isp'
    ),
}

# SQL-safe versions (PostgreSQL POSIX regexes don't support some JS features; all above
# use basic alternation and negative lookahead supported by both Python and PG >= 12).
_ORG_NOUN = (
    r'(?:compan(?:y|ies)|business(?:es)?|firms?|providers?|organi[sz]ations?|manufacturers?|'
    r'suppliers?|distributors?|retailers?|startups?|platforms?|agenc(?:y|ies)|brands?|insurers?|banks?|'
    r'networks?|operators?|developers?|practices?|clinics?|hospitals?|groups?|enterprises?|corporations?)'
)
_DESC_GAP = r'(?:[^.\n;!?]{0,75}\s+)?'
_PROV_GAP = r'(?:[^.\n;!?]{0,35}\s+)?'
_NON_IND_CONTEXT = re.compile(
    r'\b(?:experience\s+(?:in|with)|background\s+in|clients?\s+include|customers?\s+(?:include|in|across)|'
    r'reports?\s+to|reporting\s+to|do\s+not\s+discriminate|equal\s+(?:employment\s+)?opportunity|'
    r'seeking\s+a\s+|looking\s+for\s+a\s+)\b',
    re.I,
)
_ROLE_SUBJECT = re.compile(
    r'\b(?:role|team|position|job|opportunity|department|function|contributor|candidate|individual|person|you)\s*$', re.I)
_LIST_AFTER = re.compile(r'^\s*[\w&-]+(?:\s+[\w&-]+)?\s*(?:,|\band\b)', re.I)


def _industry_match_ok(sentence: str, match: re.Match) -> bool:
    found = match.group(0)
    if re.match(r'is\b', found, re.I) and _ROLE_SUBJECT.search(sentence[:match.start()]):
        return False  # "This individual contributor role is the owner of ... hardware platforms"
    if found.endswith(',') and _LIST_AFTER.match(sentence[match.end():]):
        return False  # "Industry leader in technology, diversity, equity"
    return True


_INDUSTRY_LABEL_RE = re.compile(r'(?:^|\n|\s)(?:industry|sector)\s*:\s*([^\n.;|]{2,60})', re.I)


def industry_pattern(terms: str) -> str:
    return (
        r'(?:(?:industry|sector)\s*:\s*(' + terms + r')(?:$|[^a-z])|'
        r'(?:we\s+are|is)\s+(?:one\s+of\s+)?(?:a|an|the)\s+' + _DESC_GAP + r'(' + terms + r')\s+(?:[a-z&/-]+\s+){0,2}' + _ORG_NOUN + r'|'
        r'(?:well-established\s+|leading\s+|major\s+)?force\s+in\s+the\s+(' + terms + r')|'
        r'(?:global\s+|world\s+|industry\s+|market\s+|leading\s+|premier\s+|national\s+)?'
        r'(?:leader|provider|manufacturer|distributor|supplier|retailer|innovator)'
        r'(?:,\s*[a-z]+(?:,?\s+and\s+[a-z]+)?)?\s+'
        r'(?:in|of|for)\s+(?:the\s+)?' + _PROV_GAP + r'(' + terms + r')(?:$|[^a-z]))'
    )


_COMPILED_INDUSTRY = {label: re.compile(industry_pattern(terms), re.I) for label, terms in INDUSTRIES.items()}
_INDUSTRY_TERMS = {label: re.compile(terms, re.I) for label, terms in INDUSTRIES.items()}
_ANY_INDUSTRY_TERM = re.compile('|'.join(f'(?:{terms})' for terms in INDUSTRIES.values()), re.I)
# Every industry_pattern() branch needs one of these phrases ("Industry:", "is a", "leader in", "force in the").
_INDUSTRY_ANCHOR = re.compile(
    r'(?:industry|sector)\s*:|(?:we\s+are|is)\s+(?:one\s+of\s+)?(?:a|an|the)\s|force\s+in\s+the\s|'
    r'(?:leader|provider|manufacturer|distributor|supplier|retailer|innovator)'
    r'(?:,\s*[a-z]+(?:,?\s+and\s+[a-z]+)?)?\s+(?:in|of|for)\s', re.I)
_COMPILED_STRUCTURED = {label: re.compile(r'^(?:' + terms + r'|' + re.escape(label) + r')$', re.I) for label, terms in INDUSTRIES.items()}


def industry(text: str, structured: str | None = None) -> tuple[str | None, str | None]:
    if isinstance(structured, str) and structured.strip():
        s = structured.strip()
        for label, pat in _COMPILED_STRUCTURED.items():
            if s.casefold() == label.casefold() or pat.fullmatch(s):
                return label, 'Employer industry: ' + s
    if not text:
        return None, None

    cleaned = plain_text(text)
    # 1. Explicit "Industry:" / "Sector:" label wins first.
    for m in _INDUSTRY_LABEL_RE.finditer(cleaned):
        val = m.group(1).strip()
        for label, terms in INDUSTRIES.items():
            if re.search(r'(?:^|[^a-z])(?:' + terms + r')(?:$|[^a-z])', val, re.I):
                return label, m.group(0).strip()

    # 2. Scan sentence by sentence, skipping client/EEO/requirement sentences.
    hits: dict[str, str] = {}
    for sentence in split_sentences(cleaned)[:40]:
        if len(sentence) > 450:
            sentence = sentence[:450]
        if not _INDUSTRY_ANCHOR.search(sentence) or not _ANY_INDUSTRY_TERM.search(sentence):
            continue
        if _NON_IND_CONTEXT.search(sentence):
            # Allow "We are a ... company looking for a ..." by trimming at "looking for" / "seeking".
            if re.match(r'^(?:about\s+[\w .&-]{1,40}\s+)?(?:[A-Z0-9][\w .&,\'-]{0,40}\s+is\s+(?:a|an)|we\s+are\s+(?:a|an))', sentence, re.I):
                sentence = re.split(r'\b(?:looking\s+for|seeking|hiring)\b', sentence, maxsplit=1, flags=re.I)[0]
                if _NON_IND_CONTEXT.search(sentence):
                    continue
            else:
                continue
        for label, pat in _COMPILED_INDUSTRY.items():
            if not _INDUSTRY_TERMS[label].search(sentence):
                continue
            m = pat.search(sentence)
            if m and label not in hits and _industry_match_ok(sentence, m):
                hits[label] = m.group(0).strip()[:200]
        if len(hits) > 1:
            return None, None
    if len(hits) == 1:
        return next(iter(hits.items()))
    return None, None


def industry_sql(prefix: str = '') -> str:
    """Same conservative industry rules, applied before SQL pagination."""
    structured = f"coalesce({prefix}extraction->>'industry', '')"
    prepared = plain_sql(f"coalesce({prefix}description, '')")
    body = 'industry_jd_text'
    structured_cases = ' '.join(
        f"when {structured} ~* '^({terms}|{label})$' then '{label}'" for label, terms in INDUSTRIES.items()
    )
    predicates = [
        (label, f"({body} ~* '{industry_pattern(terms).replace(chr(39), chr(39)*2)}')")
        for label, terms in INDUSTRIES.items()
    ]
    hits = ' + '.join(f'({condition})::int' for _, condition in predicates)
    cases = ' '.join(f"when {condition} then '{label}'" for label, condition in predicates)
    any_industry = industry_pattern('|'.join(INDUSTRIES.values())).replace("'", "''")
    return (
        f"(select case {structured_cases} when {body} !~* '{any_industry}' then null "
        f'else (case when ({hits}) = 1 then (case {cases} else null end) else null end) end '
        f'from (select {prepared} as {body} offset 0) as industry_source)'
    )


def h1b_sql(prefix: str = '') -> str:
    """Mirror sponsorship() over full JD sentences before pagination."""
    prepared = _mask_abbreviations_sql(plain_sql(f"coalesce({prefix}description, '')"))
    body = 'sponsorship_jd_text'

    def has(pattern: str) -> str:
        return "sentence ~* '" + pattern.replace("'", "''") + "'"

    no = f'({has(NO)} or {has(H1_NO)})'
    maybe = f'({has(H1)} and {has(CONDITIONAL)} and not {no})'
    yes = f'({has(H1_YES)} and not {no} and not {has(CONDITIONAL)})'
    eeo_skip = EEO_PATTERN.replace("'", "''")
    non_emp = NON_EMPLOYMENT_PATTERN.replace("'", "''")
    not_req = r'(^|[^a-z])(no\s+(visa\s+|employment\s+|h[ ‐‑–—-]?1[ ‐‑–—-]?b\s+)?sponsorship\s+(is\s+)?(required|needed)|(visa\s+|employment\s+|h[ ‐‑–—-]?1[ ‐‑–—-]?b\s+)?sponsorship\s+(is\s+)?not\s+(required|needed))'
    summary = (
        "(select case when bool_or(" + no + ") and (bool_or(" + yes + ") or bool_or(" + maybe + ")) then 'conflicting' "
        "when bool_or(" + no + ") then 'no' when bool_or(" + maybe + ") then 'conditional' "
        "when bool_or(" + yes + ") then 'yes' else 'unknown' end "
        f"from regexp_split_to_table({body}, '(?<=[.!?;])\\s+|\\n+') as chunks(sentence) "
        "where sentence !~* '^[- •*[:space:]]*(do you|will you|would you|are you|does the applicant|will the applicant)([^a-z]|$)' "
        f"and sentence !~* '{non_emp}' "
        f"and sentence !~* '{not_req}' "
        f"and (sentence !~* '{eeo_skip}' or sentence ~* '(sponsor|{H1})') "
        f"and sentence ~* '(sponsor|{H1}|citizen)')"
    )
    return (
        f"(select case when {body} !~* '(sponsor|{H1}|citizen)' then 'unknown' else {summary} end "
        f'from (select {prepared} as {body} offset 0) as sponsorship_source)'
    )


def industry_filter_sql(label: str) -> str:
    if label == 'Unknown':
        return f'({industry_sql()} is null)'
    terms = INDUSTRIES[label]  # labels are validated by the API; no user SQL
    structured = "coalesce(extraction->>'industry', '')"
    body = plain_sql("coalesce(description, '')")
    recognized = '|'.join(f'({pattern}|{name})' for name, pattern in INDUSTRIES.items())
    pat_esc = industry_pattern(terms).replace("'", "''")
    return (
        f"(case when {structured} ~* '^({terms}|{label})$' then true "
        f"when {structured} ~* '^({recognized})$' then false "
        f"when coalesce(description, '') !~* '({terms})' then false "
        f"when {body} !~* '{pat_esc}' then false "
        f"else {industry_sql()} = '{label}' end)"
    )


# ---------------------------------------------------------------------------
# Reporting line
# ---------------------------------------------------------------------------

_REPORT = re.compile(
    r'\b(?:'
    r'reports?\s+(?:(?:directly|indirectly|functionally|administratively|dotted[- ]line|solid[- ]line)\s+)?(?:to|into)|'
    r'reporting\s+(?:(?:directly|indirectly|functionally|administratively)\s+)?(?:to|into)|'
    r'reporting\s+line|'
    r'under\s+the\s+(?:general\s+|direct\s+)?(?:supervision|direction)\s+of|'
    r'accountable\s+to'
    r')\s*:?\s*(?:the\s+)?([^\n.;!?]{3,180})',
    re.I,
)
_HEADING_BREAK = re.compile(
    r'\s+(?:Location\s*:|Department\s*:|Division\s*:|Clearance\s*:|Salary\s*:|Compensation\s*:|'
    r'About\s+(?:Us|the\s+Company|the\s+Team|the\s+Role)\b|'
    r'What\s+You\s+(?:Will|Need|.ll)\b|Why\s+(?:This\s+Role|Join\s+Us)\b|'
    r'(?:Essential|Core|Key)\s+(?:Responsibilities|Duties)\b|'
    r'(?:Job|Position)\s+(?:Summary|Overview|Description|Type)\b|'
    r'Responsibilities\s*:|Qualifications\s*:|Requirements\s*:|Overview\s*:)',
    re.I,
)
_CLAUSE_BREAK = re.compile(
    r',?\s+(?:'
    r'and\s+(?:will|is|be|you|has|have|can\s+be|works?|manages?|supports?|oversees?|leads?|provides?|collaborates?|partners?)\b|'
    r'you\s+(?:will|are|have|shall)\b|'
    r'the\s+[a-z0-9.,\u2024\s-]{1,50}\s+(?:will|is|functions?|serves?|acts?)\b|'
    r'based\s+(?:in|out\s+of)\b|'
    r'at\s+the\s+performance\s+center\b|'
    r'this\s+(?:role|position)\b|'
    r'who\b|while\b|where\b|is\b|are\b|'
    r'or\s+(?:another|other|any|their|a\s+designee|designee)\b|'
    r'(?:and\s+)?in\s+accordance\b|'
    r'on\s+the\s+(?:role|team)\b|'
    r'with\s+(?:responsibility|direct|dotted)\b|'
    r'direct\s+reports?\s*:|'
    r'related\s+to\b|'
    r'any\s+contravention\b|'
    r'overview\b|'
    r',\s*this\b|'
    r'for\s+(?:daily|the\s+successful|all|managing|leading|overseeing|driving|executing|delivering)\b'
    r')',
    re.I,
)
_MANAGER_TITLE = re.compile(
    r'\b(?:manager|mgr\.?|director|dir\.?|head|president|officer|supervisor|lead|leader|'
    r'ceo|cfo|cto|coo|cpo|cio|ciso|chro|cmo|cro|vp|svp|evp|principal|partner|counsel|'
    r'controller|treasurer|dean|provost|physician|superintendent|foreman|owner|founder|gm|agm)\b',
    re.I,
)
_REPORT_FALSE_OBJECT = re.compile(
    r'\b(?:you|your|customers?|clients?|regulators?|satisfy|support|drive|prioritize|keep|trade\s+team)\b|'
    r'\b(?:corporate|main|local|head)\s+office\b|\boffice\s+in\b|\boffice\s+at\b|'
    r'\bspecific\s+location\b|\btimes\s+a\s+week\b|\bdictated\s+by\b|\bduty\s+station\b|\bassigned\s+location\b',
    re.I,
)


def reporting_line(text: str) -> tuple[str | None, str | None]:
    if not text or not RE_REPORT_GATE.search(text):
        return None, None
    masked = mask_abbreviations(plain_text(text))
    found = []
    labeled_found = []
    for match in _REPORT.finditer(masked):
        raw_obj = match.group(1)
        is_label = bool(re.match(r'^reports?\s+to\s*:', match.group(0), re.I))
        # Skip "reporting tools", "experience reporting to ...", "previous role reporting to ..."
        if re.match(r'^(?:tools?|systems?|dashboards?|software|metrics?|analytics?|requirements?|line)\b', raw_obj, re.I):
            continue
        before = masked[max(0, match.start() - 75):match.start()]
        if re.search(r'(?:experience|previously|previous\s+role|must\s+have|years?\s+(?:of\s+)?[\w\s]{0,20})\s*[^.!?\n]*$', before, re.I):
            continue
        # Skip references to *other* roles reporting to a manager (e.g. "A, B, and C report directly to X"
        # or "coordinate with ..., and specialists reporting to X").
        clause_before = re.split(r'[.!?\n;]', masked[max(0, match.start() - 200):match.start()])[-1]
        if re.match(r'^report\s+(?:(?:directly|indirectly|functionally|administratively)\s+)?(?:to|into)\b', match.group(0), re.I):
            if clause_before.strip(' -*•\t') and not re.search(
                r"(?:\b(?:will|shall|would|must|may|might|can|should|typically|generally|normally|usually|you|who|direct|roles?|positions?|incumbents?|both|all)\b\s*(?:[\w-]+\s+){0,2}|(?:\band|['’]ll)\s+)$",
                clause_before, re.I,
            ):
                continue
        if re.match(r'^reporting\s+(?:(?:directly|indirectly|functionally|administratively)\s+)?(?:to|into)\b', match.group(0), re.I):
            if re.search(r'\b(?:coordinate|collaborate|work|partner|interface|liaise)\s+with\b|\balongside\b', clause_before, re.I) and not re.search(r'\b(?:you|this\s+role|the\s+position|incumbent)\s*$', clause_before, re.I):
                continue
        # Cut off unpunctuated section headings first, then clause continuations.
        title = _HEADING_BREAK.split(raw_obj, maxsplit=1)[0]
        title = _CLAUSE_BREAK.split(title, maxsplit=1)[0]
        # Strip leading possessive company prefix ("Peregrine’s Associate General Counsel") or articles ("our", "a").
        title = re.sub(r"^[A-Z][A-Za-z0-9&.\-\s]{1,35}['’]s\s+", '', title)
        title = re.split(r'\s*\((?=[^)]*$|[^)]*(?:https?:|www\.))', title, maxsplit=1)[0]  # "(Jack https://www"
        title = title.replace('*', ' ').strip()
        title = re.sub(r'^(?:our|a|an|this)\s+', '', title, flags=re.I)
        # "accomplished Aftersales Manager", "licensed Physical Therapist": keep the title itself.
        title = re.sub(r'^(?:[a-z][a-z-]+\s+){1,2}(?=[A-Z])', '', title)
        title = unmask_abbreviations(title).strip(' ,:–—-')
        title = re.sub(r'\s+(?:or|and|to|of|the|in|for|a|an)$', '', title, flags=re.I).strip(' ,:–—-')
        if not title or len(title) > 80 or len(title) < 2:
            continue
        if _MANAGER_TITLE.search(title) and not _REPORT_FALSE_OBJECT.search(title):
            ev = unmask_abbreviations(match.group(0)).strip()[:200]
            found.append((title, ev))
            if is_label:
                labeled_found.append((title, ev))
    # Prefer explicit "Reports To:" field label over prose mentions when present.
    pool = labeled_found if len({t.casefold() for t, _ in labeled_found}) == 1 else found
    unique = {title.casefold() for title, _ in pool}
    return pool[0] if len(unique) == 1 else (None, None)


def extract_jd_facts(
    text: str,
    structured_industry: str | None = None,
    include_industry: bool = True,
) -> JDFacts:
    cleaned = plain_text(text)
    label, ind_ev = (industry(cleaned, structured_industry) if include_industry else (None, None))
    ind_source: IndustrySource | None = None
    if label:
        ind_source = 'board' if (structured_industry and ind_ev and ind_ev.startswith('Employer industry:')) else 'jd'
    reports_to, reports_ev = reporting_line(cleaned)
    return JDFacts(
        industry=label,
        industry_source=ind_source,
        industry_evidence=ind_ev,
        reports_to=reports_to,
        reports_to_evidence=reports_ev,
        **sponsorship(cleaned),
    )
