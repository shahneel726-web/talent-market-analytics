from __future__ import annotations

from copy import deepcopy
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from hashlib import sha256
from html import unescape
import json
import os
from pathlib import Path
import re

VERSION = 'jd-v13'

# Complete character references only. html.unescape() alone also decodes legacy names written
# without ";" ("Research &not applicable" -> "Research ¬ applicable", "&copy writing" -> "© writing").
_REFERENCE = re.compile(r'&(?:#[0-9]+;|#[xX][0-9A-Fa-f]+;|[A-Za-z][A-Za-z0-9]*;|nbsp\b)')
# Markup sent entity-encoded: "&lt;p&gt;", "&lt;em&gt;", "&lt;/strong&gt;".
_ENCODED_TAG = re.compile(r'&lt;\s*/?\s*[A-Za-z][A-Za-z0-9:-]*(?:\s[^<>]*?)?\s*/?\s*&gt;')


def decode_references(text):
    return _REFERENCE.sub(lambda m: unescape(m.group()), text)


_BOUNDARY = re.compile(r'[;\n]|[.!?](?=\s|$)')


def description_text(value):
    """Keep paragraph/list boundaries, which carry requirement and pay context."""
    text = str(value or '')
    # Greenhouse sends entity-escaped HTML ("&lt;p&gt;"): unescape first, or the
    # tags survive as literal text and no paragraph/list boundaries are kept.
    # Text with no real markup whose tags are all encoded ("&lt;em&gt;Senior&lt;/em&gt;") is HTML too.
    if (re.search(r'&lt;\s*/?\s*(?:p|div|li|ul|br|h[1-6]|span|strong)\b', text, re.I)
            or ('<' not in text and _ENCODED_TAG.search(text))):
        text = decode_references(text)
    text = re.sub(r'<(script|style)\b[^>]*>.*?</\1>', '', text, flags=re.I | re.S)
    text = re.sub(r'<\s*(?:br\s*/?|/p|/div|/li|/h[1-6]|/tr)\s*>', '\n', text, flags=re.I)
    text = re.sub(r'<!--.*?-->|</?[a-zA-Z][\w:-]*(?:\s+[^<>]*?)?\s*/?>', ' ', text, flags=re.S)
    text = decode_references(text)
    if re.search(r'&(?:amp|mdash|ndash|nbsp|rsquo|lsquo|rdquo|ldquo|lt|gt|quot|#\d+|#x[0-9a-f]+);', text, re.I):
        text = decode_references(text)  # escaped twice
    text = text.replace('\xa0', ' ')
    text = re.sub(
        r'\b([A-Za-z]+)([\$£€₹¥]\d)',
        lambda m: m.group(0) if m.group(2).startswith('$') and m.group(1).upper() in ('US', 'CA', 'AU', 'NZ', 'SG', 'HK', 'C', 'A', 'S', 'R') else f'{m.group(1)} {m.group(2)}',
        text,
    )
    text = re.sub(r'[^\S\n]+', ' ', text)
    text = re.sub(r' *\n *', '\n', text)
    return re.sub(r'\n\s*\n+', '\n\n', text).strip()


def evidence(text, start, end, field='description', context=False):
    if context:
        # Search bounded windows instead of rebuilding all sentence boundaries
        # for every extracted field. Decimal points are not boundaries.
        left_window = text[max(0, start - 500):start]
        left_matches = list(_BOUNDARY.finditer(left_window))
        left = (max(0, start - 500) + left_matches[-1].end()) if left_matches else 0
        right_match = _BOUNDARY.search(text, end, min(len(text), end + 500))
        right = right_match.end() if right_match else len(text)
        s_pos = max(left, start - 140)
        e_pos = min(right, end + 140)
        # Snap to word boundaries so evidence snippets never start/end mid-word.
        if s_pos > left and s_pos > 0 and text[s_pos - 1].isalnum() and text[s_pos].isalnum():
            ws = text.find(' ', s_pos, start)
            if ws != -1:
                s_pos = ws + 1
        if e_pos < right and e_pos < len(text) and text[e_pos - 1].isalnum() and text[e_pos].isalnum():
            we = text.rfind(' ', end, e_pos)
            if we != -1:
                e_pos = we
        start, end = s_pos, e_pos
    return {'field': field, 'text': text[start:end].strip(), 'start': start, 'end': end}


def requirement(text, start, end):
    modifier = re.match(
        r'\s+(?:(?:is|are)\s+)?(not required|not necessary|optional|preferred|desirable|a plus|required|mandatory|essential)\b',
        text[end:end + 40], re.I)
    if modifier:
        return 'required' if modifier[1].lower() in ('required', 'mandatory', 'essential') else 'preferred'
    snippet = evidence(text, start, end, context=True)
    ev = snippet['text'].lower()
    # Prefer the modifier in this comma-delimited clause; retain shared list
    # modifiers for constructions such as "SQL, Python and Excel required".
    local = (text[snippet['start']:start].rsplit(',', 1)[-1] + text[start:end]
             + text[end:snippet['end']].split(',', 1)[0]).lower()
    if re.search(r'\b(?:required|must|essential|mandatory|minimum|optional|preferred|desirable|necessary|a plus|nice[- ]to[- ]have)\b', local):
        ev = local
    # A trailing preferred/required modifier applies to this item.
    if re.search(r'\b(?:not required|not necessary|optional|nice[- ]to[- ]have|preferred|a plus|desirable)\b', ev):
        return 'preferred'
    if re.search(r'\b(?:required|must|essential|mandatory|minimum)\b', ev):
        return 'required'
    # Headings may be on the preceding line.
    prefix = text[max(0, start - 300):start].lower()
    headings = list(re.finditer(r'(preferred|required|minimum|basic)\s+(?:qualifications|skills|requirements)', prefix))
    if headings:
        return 'preferred' if headings[-1].group(1) == 'preferred' else 'required'
    return 'mentioned'


_CURRENCY = r'(?:USD\s*\$|CAD\s*\$|AUD\s*\$|US\$|CA\$|C\$|AU\$|A\$|NZ\$|SG\$|S\$|HK\$|R\$|USD|CAD|AUD|NZD|SGD|HKD|INR|GBP|EUR|CHF|JPY|BRL|AED|SAR|SEK|NOK|DKK|PLN|ZAR|[$£€₹¥])'
# "60 000" / "120'000" / "120’000": space- or apostrophe-grouped thousands (FR, CH, Nordic) are one number.
# The grouped form must end the number, so "Grade 5 100,000" is not read as 5100.
_NUMBER = r"(?:\d{1,3}(?:[ '’]\d{3})+(?![\d,.']\d)|\d+(?:[,.]\d+)*)"
_UNIT = r'(?:crores?|lakhs?|lacs?|LPA|Cr|thousand|million|k|m|l)\b'
_INLINE_PERIOD = r'(?:/\s*(?:hr|hour|yr|year|mo|month|wk|week|day)\b|\s+per\s+(?:hour|hr|year|yr|month|week|day)\b)'
_MONEY = re.compile(
    rf'(?<![\w.])(?:(?P<c1>{_CURRENCY})\s*)?(?P<n1>{_NUMBER})\s*(?P<u1>{_UNIT})?(?:\s*{_INLINE_PERIOD})?'
    rf'(?:\s*(?:[-–—~]|\bto\b)\s*(?:(?P<c2>{_CURRENCY})\s*)?(?P<n2>{_NUMBER})\s*(?P<u2>{_UNIT})?)?'
    rf'(?:\s*(?P<suffix>{_CURRENCY})(?!\w))?', re.I)
_PAY = re.compile(r'\b(?:salary|salaries|pay|paid|compensation|wage|wages|remuneration|earnings|OTE|on[- ]target earnings|bonus|commission|stipend)\b', re.I)
_EMPLOYEE_PAY = re.compile(r'\b(?:salary|salaries|base\s+pay|pay\s+range|compensation|wage|wages|remuneration|earnings|OTE|on[- ]target earnings|bonus|commission)\b', re.I)
_MONEY_MARKER = re.compile(rf'{_CURRENCY}|{_UNIT}', re.I)
_MEASUREMENT_MONEY = re.compile(
    r'\b(?:sq\.?\s*(?:ft|feet|m|meters?)|square\s+(?:feet|foot|meters?)|acres?|lbs?\.?|pounds?|'
    r'kilograms?|kg|liters?|litres?|miles?|kilometers?|km)\b', re.I)
_BUSINESS_MONEY = re.compile(
    r'\b(?:capital\s+projects?|project\s+(?:value|values|budget|budgets|worth)|procurement\s+(?:spend|budget|risks?)|'
    r'annual\s+spend|managed\s+spend|budget(?:s|ed)?|revenue|assets?|sales|contract\s+value|cost\s+savings?|'
    r'funding|valuation|portfolio(?:\s+(?:value|worth|valued))?|deal\s+size|transaction\s+value|'
    r'market\s+cap(?:italization)?|assets?\s+under\s+management|AUM|ARR|EBITDA|GMV|book\s+of\s+business|P\s*&\s*L)\b', re.I)
_PERIODS = {
    'hour': r'(?:/\s*h(?:r|our)?\b|(?<=\d)\s*hr\b|\b(?:per|an?|each)\s+(?:hour|hr)\b|\bhourly\b|\b(?:per uur|pro Stunde|de l\'heure|por hora)\b|\bstündlich)',
    'biweekly': r'\b(?:bi[- ]?weekly|every\s+(?:two|2)\s+weeks?|fortnightly)\b',
    'semimonthly': r'\bsemi[- ]?monthly\b',
    'year': r'(?:/\s*(?:yr|year)\b|\b(?:per|an?|each)\s+(?:year|yr|annum)\b|\bannual(?:ly)?\b|\bLPA\b|\b(?:per jaar|pro Jahr|par an|al año|annuel(?:le)?|brut annuel)\b|\bjährlich)',
    'week': r'(?:/\s*(?:wk|week)\b|\b(?:per|an?|each)\s+week\b|(?<!bi-)(?<!bi\s)(?<!bi)\bweekly\b)',
    'month': r'(?:/\s*(?:mo|month)\b|\b(?:per|an?|each)\s+month\b|(?<!semi-)(?<!semi\s)(?<!semi)\bmonthly\b|\b(?:per maand|pro Monat|par mois|al mes|mensuel(?:le)?|monatlich)\b)',
    'day': r'(?:/\s*day\b|\b(?:per|an?|each)\s+day\b|\bdaily\b)',
}


def currency_of(text):
    tokens = re.findall(_CURRENCY, text, re.I)
    mapping = {'USD$': 'USD', 'CAD$': 'CAD', 'AUD$': 'AUD', 'US$': 'USD', 'CA$': 'CAD', 'C$': 'CAD', 'AU$': 'AUD', 'A$': 'AUD',
               'NZ$': 'NZD', 'SG$': 'SGD', 'S$': 'SGD', 'HK$': 'HKD', 'R$': 'BRL', '£': 'GBP', '€': 'EUR', '₹': 'INR'}
    found = {mapping.get(re.sub(r'\s+', '', t.upper()), re.sub(r'\s+', '', t.upper())) for t in tokens if t not in ('$', '¥')}
    found = {t for t in found if len(t) == 3 and t.isalpha()}
    if not found and re.search(r'\b(?:LPA|lakhs?|crores?)\b', text, re.I):
        found.add('INR')
    return next(iter(found)) if len(found) == 1 else None


def amount(number, unit=None, currency_hint=None):
    number = re.sub(r"[\s'’]", '', str(number))
    if ',' in number and '.' in number:
        # Last separator is decimal when both locale separators occur.
        number = number.replace('.', '').replace(',', '.') if number.rfind(',') > number.rfind('.') else number.replace(',', '')
    elif ',' in number:
        number = number.replace(',', '.') if len(number.rsplit(',', 1)[1]) in (1, 2) else number.replace(',', '')
    elif number.count('.') > 1 or ('.' in number and len(number.rsplit('.', 1)[1]) == 3):
        # Preserve 3-decimal dollar/pound rates like "$40.323" (hourly wage precision) instead of scaling x1000.
        int_part = number.split('.', 1)[0]
        if currency_hint in ('USD', 'CAD', 'AUD', 'NZD', 'SGD', 'GBP', '$', 'US$', 'CA$', 'AU$', '£') and len(int_part) <= 2:
            pass
        else:
            number = number.replace('.', '')
    u = (unit or '').lower()
    raw_val = Decimal(number)
    # Guard against employer typo "$85,000K" where K is redundant on an already-thousands number.
    if u == 'k' and raw_val >= 1000:
        u = ''
    multipliers = {'k': 1000, 'thousand': 1000, 'm': 1_000_000, 'million': 1_000_000, 'l': 100_000, 'lpa': 100_000,
                   'lakh': 100_000, 'lakhs': 100_000, 'lac': 100_000, 'lacs': 100_000,
                   'cr': 10_000_000, 'crore': 10_000_000, 'crores': 10_000_000}
    value = raw_val * multipliers.get(u, 1)
    return int(value) if value == value.to_integral_value() else float(value)


def salary_candidates(text, field='description', source='jd'):
    if not _PAY.search(text) and not _MONEY_MARKER.search(text):
        return []
    results = []
    for match in _MONEY.finditer(text):
        g = match.groupdict()
        snippet = evidence(text, match.start(), match.end(), field, context=True)
        context = snippet['text']
        before = text[max(snippet['start'], match.start() - 90):match.start()]
        if not before.strip():
            # An amount on its own line is labelled by the line above ("Base Pay Range:\n$30,000 — $50,000",
            # "COMPENSATION RANGE\n\n100,000-120,000/ Year"), skipping blank lines in between.
            line_start = text.rfind('\n', 0, match.start())
            if line_start > 0 and not text[line_start:match.start()].strip():
                above = ''
                for line in reversed(text[:line_start].split('\n')[-4:]):
                    if line.strip():
                        above = line
                        break
                heading = above.strip().strip('*#: ')
                if 0 < len(above.strip()) <= 90 and (above.rstrip().endswith(':') or
                                                     (len(heading) <= 40 and _EMPLOYEE_PAY.search(heading) and
                                                      not re.search(r'[.!?,]', heading))):
                    before = above.rstrip().rstrip(':') + ':\n'
        after = text[match.end():min(snippet['end'], match.end() + 55)]
        local_context = before[-90:] + match.group() + after
        explicit_employee_pay = bool(_EMPLOYEE_PAY.search(before[-90:]) or _EMPLOYEE_PAY.search(after))
        # A bare m/M is too ambiguous in a JD: it commonly means metres or a
        # million-dollar project/company metric. Require an explicit employee-pay
        # label before accepting it as salary. Business values and measurements
        # are never compensation candidates merely because they contain "$".
        million_unit = any((g.get(name) or '').lower() in ('m', 'million') for name in ('u1', 'u2'))
        if ((_MEASUREMENT_MONEY.search(local_context) and not explicit_employee_pay) or
                (_BUSINESS_MONEY.search(local_context) and not explicit_employee_pay) or
                (million_unit and source == 'jd' and not explicit_employee_pay)):
            continue
        # "401k" / "403(b)" are retirement plans, not pay.
        if re.match(r'\s*\(?\s*[kb]\s*\)?', text[match.end('n1'):match.end('n1') + 4], re.I) and g['n1'] in ('401', '403', '457'):
            continue
        has_currency = bool(g['c1'] or g['c2'] or g['suffix'])
        money_signal = has_currency or g['u1'] or g['u2']
        # IRS tax form "1099" is not a salary amount.
        if not has_currency and not g['n2'] and not g['u1'] and g['n1'] == '1099':
            continue
        # Bare unit tokens like "2K" (company name), "3M", "4M", "20L" without a currency sign require explicit pay label.
        if not has_currency and (g['u1'] or g['u2']) and not re.search(
                r'\b(?:salary|salaries|base\s+pay|pay\s+range|compensation|wages?|ctc|package|range)\b\s*[:\-–—]?\s*(?:is|of|between)?\s*$',
                before[-45:], re.I):
            continue
        # All bare numeric ranges require pay context, not merely plausible size.
        if not money_signal and not _PAY.search(before):
            continue
        # Bare numbers without currency symbol below 100 are only valid if explicitly paired with a pay period (e.g. "25/hr").
        if not has_currency and not g['u1'] and not g['u2']:
            try:
                if float(g['n1'].replace(',', '')) < 100 and not any(re.search(pat, after[:30], re.I) for pat in _PERIODS.values()):
                    continue
            except ValueError:
                pass
        if re.match(r'\s*(?:%|years?\b|yrs?\b|(?:paid\s+)?(?:vacation|pto|holidays?|sick|personal|floating|leave)\b|countries\b|employees\b|people\b)', after, re.I):
            continue
        if not has_currency and re.match(r'\s*(?:days?|weeks?|months?|hours?|hrs?)\b', after, re.I):
            continue
        if not money_signal and re.search(r'\b(?:holidays?|vacation|pto|paid\s+time\s+off|sick\s+days?|parental\s+leave|personal\s+days?|floating)\b[^.\n]{0,30}$', before[-65:], re.I):
            continue
        if re.search(r'\b(?:401\s*\(?k\)?|funding|funded|raised|revenue|valuation|budget|sales target|insurance coverage|life insurance|'
                     r'investors?|series [a-e]|seed|ARR|deals?|contracts? (?:worth|valued)|quota|pipeline|portfolio|assets under|AUM|'
                     r'investments? of|customers? with)\b[^.\n]{0,30}$', before[-65:], re.I):
            continue
        if re.match(r'\s*(?:in\s+)?(?:funding|revenue|valuation|budget|insurance coverage)\b', after, re.I):
            continue
        if re.match(r'\s*(?:billion|million|trillion|bn|mn|milliarden?|millionen|milliards?|millions?|billions?|mil millones|crores? of)\b', after, re.I):
            continue  # "revenue of CHF 11.20 billion", "projects of at least $5 Million"
        if not money_signal and re.search(r'\b(?:experience|team|founded|since)\b', before[-45:], re.I):
            continue
        if g['n2']:
            currencies = {currency_of(token) for token in (g['c1'], g['c2'], g['suffix']) if token}
            currencies.discard(None)
            if len(currencies) > 1:
                continue
            first_period = next((p for p, pat in _PERIODS.items()
                                 if re.search(pat, text[match.end('n1'):match.start('n2')], re.I)), None)
            if first_period:
                second_period = re.match(r'\s*(?:/\s*|per\s+|an?\s+)(?:hours?|hrs?|years?|yrs?|months?|weeks?|days?|annum)\b', after, re.I)
                if second_period and not re.search(_PERIODS[first_period], second_period.group(), re.I):
                    continue
        if not g['c1'] and not g['u1'] and re.fullmatch(r'(?:19|20)\d{2}', g['n1']):
            continue
        try:
            unit1, unit2 = g['u1'], g['u2']
            if unit2 and not unit1:
                unit1 = unit2
            if unit1 and g['n2'] and not unit2:
                unit2 = unit1
            cur_hint = (g['c1'] or g['c2'] or g['suffix'] or '').replace(' ', '').upper() or None
            low = amount(g['n1'], unit1, cur_hint)
            high = amount(g['n2'], unit2, cur_hint) if g['n2'] else low
            if g['n2'] and not unit1 and not unit2 and re.fullmatch(r'\d{1,3}', g['n1']) and re.search(r"[,. '’]\d{3}$", g['n2']) and low * 1000 <= high:
                low *= 1000
        except (InvalidOperation, ValueError):
            continue
        if low > high and g['n2'] and high > 0 and low <= 3 * high:
            low, high = high, low  # "$271,000 - $216,800": typed the wrong way round
        if low > high or low <= 0 or high <= 0 or high > 1_000_000_000:
            continue
        qualifiers = before[-40:].lower()
        if not g['n2']:
            if re.search(r'\b(?:up to|maximum|at most)\s*$', qualifiers):
                low = None
            elif re.search(r'\b(?:from|starting at|minimum|at least)\s*$', qualifiers) or re.match(r'\s*\+', after):
                high = None
        # Component and period are local to this amount, not another pay range.
        component = 'unspecified'
        labels = list(re.finditer(r'\b(base(?: salary| pay)?|OTE|on[- ]target earnings|total compensation|bonus|commission|equity|stock|'
                                  r'salary|compensation|pay(?: range| rate)?|wages?|hourly rate|rate of pay|earnings)\b', before, re.I))
        if labels:
            label = labels[-1].group().lower()
            component = ('base' if label.startswith('base') else 'ote' if label == 'ote' or label.startswith('on') else
                         'total' if label.startswith('total') else 'equity' if label in ('equity', 'stock') else
                         label if label in ('bonus', 'commission') else 'unspecified')
        elif re.search(r'^\s*(?:annual\s+)?(?:bonus|commission)\b', after, re.I):
            component = 'bonus' if 'bonus' in after.lower() else 'commission'
        # Money that is not the job's pay: perks, one-off payments, add-ons to the base rate.
        perk = _PERK_BEFORE.search(before[-70:])
        if perk and re.search(r'\b(?:salary|compensation|pay|wages?|rate|earnings)\b', perk.group(), re.I) and \
                not re.search(r'\b(?:salary|compensation|pay|wages?|rate|earnings)\b', perk.group(1) if perk.lastindex else '', re.I):
            perk = None  # "Sign on bonus. Competitive Compensation: $118k": the pay label comes after the perk
        if component == 'unspecified' and (perk or _PERK_AFTER.match(after)):
            continue  # benefits/perks are not salary candidates
        local = _HOURS_PER.sub(' ', before[-35:]) + match.group() + _HOURS_PER.sub(' ', after)
        periods = [period for period, pattern in _PERIODS.items() if re.search(pattern, local, re.I)]
        period = periods[0] if len(periods) == 1 else None
        currency = currency_of(match.group()) or currency_of(before[-20:])
        # Keep region qualification as verbatim context, never collapse distinct ranges.
        region_win = text[max(snippet['start'], match.start() - 180):match.start()]
        region = re.search(r'(?:^|[.;\n])\s*([^\n;:.]{2,110}):\s*(?:the\s+|for\s+this\s+)?[^:\n]{0,60}$', region_win, re.I)
        region_name = region.group(1).strip() if region else None
        if region_name and _PAY.search(region_name):
            # "New Jersey Base Pay Range:" names a region; "Salary:" / "Pay Range:" alone does not.
            place = re.sub(r'\b(?:base|annual|hourly|total|target|starting|estimated|expected|anticipated|the|for|this|role|'
                           r'position|range|zone|band|tier|salary|salaries|pay|compensation|wages?|rate|earnings|OTE)\b', ' ',
                           region_name, flags=re.I)
            region_name = region_name if len(re.sub(r'[\W\d_]+', '', place)) >= 3 else None
        results.append({'min': low, 'max': high, 'currency': currency, 'period': period,
                        'component': component, 'location': region_name,
                        'text': match.group().strip(), 'evidence': snippet, 'source': source,
                        'status': 'explicit' if currency and period else 'needs_context',
                        'marked': bool(money_signal), 'labeled': bool(_PAY.search(before[-30:])),
                        '_span': (match.start(), match.end())})
    return [{k: v for k, v in item.items() if k != '_span'} for item in _merge_between(text, results)]


_HOURS_PER = re.compile(r'\b\d+(?:\.\d+)?\s*\+?\s*(?:hours?|hrs?)\b[^.\n$£€]{0,25}?(?:per|a|each|every|/)\s*(?:week|wk|month|day)\b', re.I)
_PERK_BEFORE = re.compile(
    r'\b((?:referr\w*|sign(?:ing|[- ]on)|relocation|stipend|reimburs\w*|allowance|budget|tuition|worth|funding|'
    r'donation|matching|differential|per diem|tips?|incentives?|overtime|OT|premiums?|deductibles?|co-?pays?|increase|raise|each sale|'
    r'per (?:sale|referral|client)|gift|credit|discount|fee|costs?|prices?|benefits? package|insurance|'
    r'retention|annual leave|PTO|loan|equipment|home office|learning|development|wellness|gym|commuter|'
    r'shift (?:diff\w*|premium)|night shift|weekend|on[- ]call|car|vehicle|mileage|fuel|phone|vouchers?|wallet|cards?|'
    r'meals?|lunch|food|transport\w*|travel|internet|mobile|childcare|pension|401k|HSA|FSA|deals?|'
    r'reembolso|bono|subsidio|ayuda|prime|indemnit\w+|Zuschuss|Prämie|Gutschein|rimborso|buono))\b[^.\n$£€]{0,40}$', re.I)
_PERK_AFTER = re.compile(
    r'^\s*(?:per\s+(?:referral|sale|client|mile|unit|shift|visit|session|delivery|placement|hire)\b|'
    r'(?:\w+\s+){0,3}(?:shift\s+)?differential\b|(?:sign(?:ing|[- ]on)|retention|referral|relocation)\s+bonus\b|'
    r'(?:in\s+)?(?:stipend|reimbursement|allowance|budget|credit|tips)\b|\+\s*tips\b)', re.I)


# "between €2.650 and €2.800" is one range, not two salaries.
_BETWEEN = re.compile(r'\b(?:between|tussen|zwischen|entre|tra|fra)\s*$', re.I)
_AND = re.compile(r'^\s*(?:and|en|und|et|y|e|à|a|-|–|—)\s*$', re.I)


def _merge_between(text, results):
    merged, skip = [], set()
    for index, item in enumerate(results):
        if index in skip:
            continue
        following = results[index + 1] if index + 1 < len(results) else None
        if (following and item['min'] == item['max'] and following['min'] == following['max']
                and item['min'] is not None and following['min'] is not None and item['min'] <= following['min']
                and _BETWEEN.search(text[max(0, item['_span'][0] - 20):item['_span'][0]])
                and _AND.match(text[item['_span'][1]:following['_span'][0]])
                and (item['currency'] or following['currency']) in (item['currency'] or following['currency'], None)):
            combined = dict(item, max=following['min'], currency=item['currency'] or following['currency'],
                            period=item['period'] or following['period'],
                            text=text[item['_span'][0]:following['_span'][1]],
                            _span=(item['_span'][0], following['_span'][1]))
            combined['status'] = 'explicit' if combined['currency'] and combined['period'] else 'needs_context'
            merged.append(combined)
            skip.add(index + 1)
        else:
            merged.append(item)
    return merged


@lru_cache(maxsize=4)
def taxonomy(extra_file=''):
    data = json.loads(Path(__file__).with_name('skills.json').read_text())
    if extra_file:
        data.update(json.loads(Path(extra_file).read_text()))
    alias_map = {}
    for name, aliases in data.items():
        for alias in [name, *aliases]:
            alias_map[alias.casefold()] = name
    pattern = re.compile(r'(?<![\w+#.])(?:' + '|'.join(re.escape(a) for a in sorted(alias_map, key=len, reverse=True)) + r')(?![\w+#])', re.I)
    return alias_map, pattern


@lru_cache(maxsize=4)
def taxonomy_version(extra_file=''):
    return sha256(json.dumps(taxonomy(extra_file)[0], sort_keys=True).encode()).hexdigest()


def skill_candidates(text, field='description', source='jd'):
    aliases, pattern = taxonomy(os.getenv('JOB_SKILLS_FILE', ''))
    result, seen = [], set()
    for match in pattern.finditer(text):
        term = match.group()
        name = aliases[term.casefold()]
        if name in ('Go', 'R', 'SAS', 'C') and term != name and term.lower() != 'golang':
            continue
        if name == 'C' and not re.search(r'(?:/\s*C\+\+|\bprogramming\b|\blanguage\b|embedded)', text[max(0, match.start()-20):match.end()+20], re.I):
            continue
        if name == 'Go' and re.match(r'-to\b', text[match.end():], re.I):
            continue
        if term.casefold() == 'gcp':
            local = text[max(0, match.start()-120):match.end()+120]
            if re.search(r'\b(?:clinical|trial|patient|pharma|ich)\b', local, re.I) and not re.search(r'\b(?:cloud|google)\b', local, re.I):
                name = 'Good Clinical Practice'
        if len(term) <= 2 and term.isalpha() and term.upper() != term:
            continue
        nearby = evidence(text, match.start(), match.end(), field, context=True)
        # Do not turn a negated requirement into a positive skill requirement.
        prefix = text[max(0, match.start() - 15):match.start()]
        if re.search(r'\b(?:no|without)\s*$', prefix, re.I) and re.search(r'experience.*(?:needed|required)', text[match.end():match.end()+50], re.I):
            continue
        req = requirement(text, match.start(), match.end())
        key = name, req
        if key not in seen:
            seen.add(key)
            result.append({'name': name, 'requirement': req, 'source': source, 'evidence': nearby, 'status': 'explicit'})
    return result


_WORK_PATTERNS = [
    # "hybrid cloud/vehicle/app" is technology, not a work arrangement.
    ('Hybrid', re.compile(r'#LI[-_]Hybrid\b|\bhybrid\b(?![- ]?(?:cloud|vehicles?|cars?|apps?|applications?|mobile|electric|energy|engines?|seeds?|infrastructure|environments?|it\b|integration|architectures?|solutions?|systems?|workflows?|integrated|approach(?:es)?|models? of care|funds?|securities|instruments?|methodolog\w*|tech\w*|storage|networks?|events?|meetings?|interviews?|learning|classes|courses?))|\b(?:one|two|three|four|five|\d+)\s+(?:remote|office|on[- ]?site)\s+days?\s+(?:a|per|each)\s+week\b|\b(?:one|two|three|four|five|\d+)(?:\s*(?:-|to|or)\s*(?:one|two|three|four|five|\d+))?\s+days?\s+(?:a|per|each|every)\s+week\s+(?:in|at|from)\s+(?:the\s+|our\s+|an?\s+)?(?:[\w&.\'’-]+\s+){0,3}(?:office|studio|hq|headquarters|campus)\b|\bin[- ](?:the[- ])?office\s+(?:one|two|three|four|five|\d+)(?:\s*(?:-|to)\s*\d+)?\s+days\b|\b(?:one|two|three|four|five|\d+)\s+days?\s+(?:in[- ]office|on[- ]?site).*?(?:one|two|three|four|five|\d+)\s+days?\s+remote(?:ly)?\b', re.I)),
    ('Onsite', re.compile(r'#LI[-_]On[-_]?site\b|(?:location|position\s+type)\s*:[^\n]{1,65}(?:[—–\-|,(]\s*)(?:on[- ]?site|in[- ]office|in[- ]person)(?=\s*(?:[,|);/\n]|full[- ]?time|part[- ]?time|mon\b|day\s+shift|$))|\bposition\s+type\s*:[^\n]{1,40}\bon[- ]?site\b|\b(?:on[- ]?site|in[- ]office|in[- ]person)\s+(?:[\w-]+\s+){0,2}(?:role|position|job|work|schedule)\b|\b(?:work|performed|based|required to work)\s+(?:fully\s+)?(?:on[- ]?site|in[- ]office|in[- ]person)\b|\breport to (?:the )?office\b|\b(?:no|not|non)[ -]+remote\b'
                          r'|\b(?:position|role|job|opportunity)s?\s+(?:is|are)\s+(?:designated\s+as\s+|considered\s+|fully\s+|100%\s+|an?\s+)?(?:on[- ]?site|in[- ]office|in[- ]person)\b'
                          r'|\b(?:performed|located|based)\s+(?:\w+\s+){0,3}(?:on[- ]?site|in[- ]office)\s+(?:at|in)\b'
                          r'|\b(?:on[- ]?site|in[- ]office)\s+(?:attendance|presence)\s+(?:is\s+)?(?:required|mandatory|expected)\b'
                          r'|\b(?:required|mandatory|expected)\s+(?:on[- ]?site|in[- ]office|in[- ]person)\s+(?:attendance|presence|work)\b'
                          r'|\b(?:requires?|required)\s+(?:\w+\s+){0,3}(?:on[- ]?site|in[- ]office)\s+(?:attendance|presence|work)\b'
                          r'|\b(?:5|five)\s+days\s+(?:a\s+week\s+|per\s+week\s+)?in\s+(?:the|our)\s+office\b'
                          r'|\b(?:fully|100%)\s+(?:on[- ]?site|in[- ]office|in[- ]person)\b', re.I)),
    ('Remote', re.compile(r'#LI[-_]Remote\b|(?:location|position\s+type)\s*:[^\n]{1,65}(?:[—–\-|,(]\s*)remote(?=\s*(?:[,|);/\n]|full[- ]?time|part[- ]?time|$))|\b(?:fully|100%)\s+remote\b|\bremote[- ](?:first|only|friendly|eligible)\b|\bremote\s+(?:role|position|job|opportunity|within)\b|\bremote\s+work\b(?!\s+(?:reimbursement|allowance|stipend|budget|policy|benefits?|equipment|credits?|expenses?))|\b(?:work from home|WFH)\b|\bremote\s+(?:in|across|from)\s+(?:the\s+)?(?:US|U\.S\.|USA|United States|UK|Canada|Europe|EMEA|LATAM|India|country)\b|\b(?:US|U\.S\.|USA)[- ]based\s+remote\b|\b(?:this|the)\s+(?:position|role|job|opportunity)\s+(?:is|can be)\s+(?:fully\s+|100%\s+)?(?:remote|performed remotely)\b|\bwork remotely from (?:anywhere|home)\b', re.I)),
]


# Board-published labels (e.g. Indeed's "Job Type: Full-time" / "Work Location:
# In person" footer). Markdown bullets/bold around the label are tolerated.
_LABEL = r'(?:^|(?<=[\s*•.]))[*•\-\s]*\**\s*(?:{})\s*\**\s*:\s*\**\s*'
_LABELED_WORK = re.compile(_LABEL.format(r'Work Location|Workplace Type|Work Arrangement|Work Model|Workplace Model|Workplace|Work Type|Location Type|Work Setting|Work Environment|Remote Status|Job Location Type|Work Mode|Working Model|Location')
                           + r'(?P<value>hybrid(?: remote)?|fully remote|remote|in[- ]person|(?:fully |100% )?on[- ]?site)\b', re.I | re.M)
_TYPE_VALUE = (r'(?:(?:regular|permanent)\s+)?(?:full[- ]?time|part[- ]?time)(?:\s*[-,]?\s*(?:regular|permanent))?'
               r'|contract(?:or)?|temporary|temp|internship|seasonal|CDI|CDD|Vollzeit|Teilzeit|alternance|stage')
_LABELED_TYPE = re.compile(_LABEL.format(r'Job Types?|Employment Type|Type of Employment|Employment Status|Position Type|Job Status|'
                                         r'Schedule|Work Schedule|Contract Type|Type de contrat|Vertragsart|Anstellungsart|Beschäftigungsart')
                           + rf'(?P<value>(?:{_TYPE_VALUE})(?:\s*,\s*(?:{_TYPE_VALUE}))*)\b', re.I | re.M)
_LABEL_VALUES = {'hybrid': 'Hybrid', 'hybrid remote': 'Hybrid', 'remote': 'Remote', 'fully remote': 'Remote',
                 'in person': 'Onsite', 'onsite': 'Onsite', 'on site': 'Onsite', 'fully onsite': 'Onsite', 'fully on site': 'Onsite',
                 '100% onsite': 'Onsite', '100% on site': 'Onsite',
                 'full time': 'full_time', 'fulltime': 'full_time', 'part time': 'part_time', 'parttime': 'part_time',
                 'contract': 'contract', 'contractor': 'contract', 'temporary': 'temporary', 'temp': 'temporary',
                 'seasonal': 'temporary', 'internship': 'internship',
                 'cdi': 'full_time', 'cdd': 'contract', 'vollzeit': 'full_time', 'teilzeit': 'part_time',
                 'alternance': 'internship', 'stage': 'internship'}


def labeled_value(pattern, text):
    """Return an explicit labeled value, or None when absent or self-contradictory."""
    found = []
    for match in pattern.finditer(text):
        # "Full-time or Part-time" / "Full-time/Part-time" offers both: not a single value.
        if re.match(r'\s*(?:or|/|&|and)\s*\w', text[match.end('value'):match.end('value') + 12], re.I):
            return None
        for token in re.split(r'\s*,\s*', match.group('value')):
            key = re.sub(r'[\s-]+', ' ', token.lower())
            key = re.sub(r'^(?:regular|permanent) |,? ?(?:regular|permanent)$', '', key).strip()
            value = _LABEL_VALUES.get(key)
            if value:
                found.append((value, match))
    if len({value for value, _ in found}) != 1:
        return None
    value, match = found[0]
    return {'value': value, 'status': 'explicit', 'source': 'jd_label',
            'evidence': evidence(text, match.start('value'), match.end('value'), context=True)}


def work_mode(text):
    labeled = labeled_value(_LABELED_WORK, text)
    if labeled:
        return labeled
    found = []
    for value, pattern in _WORK_PATTERNS:
        for match in pattern.finditer(text):
            prefix = text[max(0, match.start() - 20):match.start()]
            if value != 'Onsite' and re.search(r'\b(?:no|not|non|without)\s*$', prefix, re.I):
                continue
            found.append({'value': value, 'status': 'explicit', 'source': 'jd',
                          'evidence': evidence(text, match.start(), match.end(), context=True), '_position': match.start()})
    values = {item['value'] for item in found}
    if values == {'Hybrid', 'Onsite'}:
        # Hybrid roles also describe their office days ("hybrid, with regular in-office presence").
        found = [item for item in found if item['value'] == 'Hybrid']
        values = {'Hybrid'}
    if len(values) == 1:
        result = min(found, key=lambda item: item['_position'])
        result.pop('_position', None)
        return result
    if found:
        for item in found: item.pop('_position', None)
        return {'value': None, 'status': 'conflict', 'source': 'jd', 'evidence': None, 'candidates': found}
    return {'value': None, 'status': 'not_stated', 'source': None, 'evidence': None}


_TITLE_TYPE_PATTERNS = [
    ('internship', r'\b(?:internship|intern|co-op|stagiaire|Praktikum|Werkstudent(?:in)?|alternance|alternant(?:e)?)\b|\bstage\b(?=.*(?:\((?:H/F|F/H)\)|\bmois\b))|(?<=\(H/F\) - )stage\b|(?<=\(F/H\) - )stage\b'),
    ('part_time', r'\bpart[- ]time\b|\(\s*P/?T\s*\)|\b(?:Teilzeit|temps partiel|media jornada|medio tiempo)\b'),
    ('full_time', r'\bfull[- ]time\b|\(\s*F/?T\s*\)|\b(?:Vollzeit|temps plein|tiempo completo|jornada completa)\b'),
    ('temporary', r'\b(?:temporary|seasonal)\s+(?:role|position|job|employment)\b'),
    ('contract', r'\b(?:contract|freelance)\s+(?:role|position|job|employment)\b|\b(?:fixed[- ]term|contractor)\b'),
]
_DESCRIPTION_TYPE_PATTERNS = [('internship', r'\b(?:internship|co-op)\b|\bintern\s+(?:role|position|job|program)\b'),
                ('part_time', r'\bpermanent\s+part[- ]time\b|\bpart[- ]time\s*\||\bpart[- ]time\s*,?\s*(?:(?:on[- ]?site|remote|hybrid|permanent|regular|hourly)\s*,?\s*)*(?:role|position|job|employment|schedule|opportunity|employee|perks)\b|\b(?:role|position|job|employment)\s+(?:is\s+)?(?:a\s+)?part[- ]time\b'),
                ('full_time', r'\bpermanent\s+full[- ]time\b|\bfull[- ]time\s*(?:perm(?:anent)?|\|)|\b(?:on[- ]?site|remote|hybrid)\s*[,/|—–-]\s*full[- ]time\b(?!\s*(?:or|/|&)\s*part)|\bfull[- ]time\s*,?\s*(?:(?:on[- ]?site|remote|hybrid|permanent|regular|salaried|exempt)\s*,?\s*)*(?:role|position|job|opportunity|employee|hire)\b|\b(?:role|position|job|employment)\s+(?:is\s+)?(?:a\s+)?full[- ]time\b|(?:\b(?:en|contrat)\s+|\((?:H/F|F/H)\)[^\n]{0,40}?)\bCDI\b'),
                ('temporary', r'\b(?:temporary|seasonal)\s+(?:role|position|job|employment)\b|\bper\s+diem\s+(?:role|position|shift|nurse|staff)\b|\bPRN\s+(?:role|position|shift|nurse)\b'),
                ('contract', r'\b(?:contract|freelance|contractor|fixed[- ]term)\s+(?:role|position|job|employment)\b|\bindependent\s+contractor\s*(?:\||[-–—]|role|position)\b|(?:\b(?:en|contrat)\s+|\((?:H/F|F/H)\)[^\n]{0,40}?)\bCDD\b|\bbefristet\b'),
                ('internship', r'\b(?:stagiaire|Praktikum|Praktikant(?:in)?|Werkstudent(?:in)?|alternance|alternant(?:e)?|tirocinio)\b')]
def employment_type(text):
    title, _, description = text.partition('\n')
    labeled = labeled_value(_LABELED_TYPE, description)
    if labeled:
        labeled['evidence']['start'] += len(title) + 1
        labeled['evidence']['end'] += len(title) + 1
        return labeled
    found = []
    for haystack, candidates, offset in (
        (title, _TITLE_TYPE_PATTERNS, 0),
        (description, _DESCRIPTION_TYPE_PATTERNS, len(title)+1),
    ):
        for value, pattern in candidates:
            for match in re.finditer(pattern, haystack, re.I):
                start, end = offset + match.start(), offset + match.end()
                prefix = text[max(0, start-20):start]
                if re.search(r'\b(?:non-|not |no )$', prefix, re.I):
                    continue
                found.append({'value': value, 'status': 'explicit', 'source': 'jd', 'evidence': evidence(text, start, end, context=True)})
    values = {x['value'] for x in found}
    if len(values) == 1:
        return found[0]
    return {'value': None, 'status': 'ambiguous' if found else 'not_stated', 'source': 'jd' if found else None, 'evidence': None, 'candidates': found}


_NUMBER_WORDS = {'one': 1, 'two': 2, 'three': 3, 'four': 4, 'five': 5, 'six': 6, 'seven': 7, 'eight': 8,
                 'nine': 9, 'ten': 10, 'eleven': 11, 'twelve': 12, 'fifteen': 15, 'twenty': 20}
_YEARS_NUMBER = r'(?:\d+(?:\.\d+)?|' + '|'.join(_NUMBER_WORDS) + r')'
# "five (5) years", "5+ years", "5-7 years", "5 or more years", "five years’"
_YEARS = (rf'(?P<low>{_YEARS_NUMBER})\s*(?:\(\s*\d+\s*\)\s*)?(?:(?:[-–—]|to)\s*(?P<high>{_YEARS_NUMBER})\s*)?'
          r'(?P<plus>\+|\s*plus\b|\s*or more\b)?\s*(?:years?|yrs?)[\'’]?')
# Ages and company history are not experience requirements.
_NOT_EXPERIENCE = re.compile(r'\s*(?:of\s+age\b|of\s+(?:college|university|school|courses?|coursework|study|studies|education)\b|old\b|or older\b|of\s+service\b|in business\b(?!\s+(?:development|analy\w+|intelligence|operations|administration|management|systems|process\w*|partner\w*|banking|finance))|of (?:history|operation)\b|warranty\b)', re.I)
_EXPERIENCE_PATTERNS = [
    # "5+ years of SAP experience", "3 years' experience", "2 years working with", "7+ years managing programs"
    re.compile(rf'\b{_YEARS}\s+(?:(?:of\s+)?(?:[\w+#.&/-]+\s+){{0,5}}experience\b|(?:working|work)\s+(?:with|in|on)\b'
               rf'|(?:managing|leading|building|designing|developing|driving|supporting|operating|delivering|overseeing|executing|maintaining|analyzing|selling|recruiting|negotiating|implementing)\b'
               rf'|in\s+(?:[\w+#.-]+\s*){{1,5}}(?=[,.;\n(]|$))', re.I),
    # "10+ years of semiconductor sourcing, ..." (the plus sign makes "of <field>" a requirement)
    re.compile(rf'\b(?P<low>{_YEARS_NUMBER})\s*(?P<plus>\+|\s*plus\b|\s*or more\b)\s*(?:years?|yrs?)[\'’]?\s+of\s+'
               r'(?!age\b)(?:[\w+#.&/-]+\s*){1,6}(?=[,.;\n]|$)', re.I),
    # "minimum of 6 years’ ...", "at least five years in ..."
    re.compile(rf'\b(?:minimum(?: of)?|at least|requires?|required|must have|with|having|bring|possess)\s+{_YEARS}\s+'
               r'(?:of\s+|in\s+)?(?!age\b)(?:[\w+#.&/-]+\s*){1,8}(?=[,.;\n]|$)', re.I),
    # A range is a requirement: "3-8 years of Project Management", "3-5 years minimum"
    re.compile(rf'\b(?P<low>{_YEARS_NUMBER})\s*(?:[-–—]|to)\s*(?P<high>{_YEARS_NUMBER})\s*(?:years?|yrs?)[\'’]?\s+(?:of|in)\s+[A-Za-z]', re.I),
    re.compile(rf'\b{_YEARS}\s+(?:minimum|required|preferred)\b', re.I),
    # Run-on text without punctuation: "2+ years in business development or sales roles Track record ..."
    re.compile(rf'\b(?P<low>{_YEARS_NUMBER})\s*(?:(?:[-–—]|to)\s*(?P<high>{_YEARS_NUMBER})\s*)?(?P<plus>\+|\s*plus\b|\s*or more\b)?\s*'
               r'(?:years?|yrs?)[\'’]?\s+(?:of|in|as)\s+(?!age\b)(?:[\w+#.&/-]+\s+){0,6}?'
               r'(?:experience|roles?|positions?|field|industry|environments?|settings?|capacity|function)\b', re.I),
    # Labelled: "Work Experience: 2-4 years", "Experience: 3+ years", "experience of 10+ years"
    re.compile(rf'\b(?:(?:work|relevant|professional|required|minimum|total)\s+)?experience(?:\s+(?:required|level|needed))?'
               rf'\s*(?:[:\-–]|of(?:\s+(?:at least|minimum|over))?)\s*[*\s]*{_YEARS}', re.I),
    # "Solid experience (2+ years) in Software Testing"
    re.compile(rf'\bexperience\s*\(\s*{_YEARS}\s*\)', re.I),
    # Indeed's qualification lines: "Technical support or help desk: 3–4 years (Required)"
    re.compile(rf'(?<![\w])(?P<label>[A-Za-z][^\n:]{{2,80}}):\s*{_YEARS}\s*\((?P<req>Required|Preferred)\)', re.I),
    # Levels: "5+ years (Staff) or 8+ years (Senior) of relevant experience"
    re.compile(rf'\b{_YEARS}\s*\((?:[^)\n]{{1,30}})\)(?=[^.\n]{{0,80}}\bexperience\b)', re.I),
    # Degree alternatives: "5 years with BS/BA; 9 years with a high school diploma"
    re.compile(rf'\b{_YEARS}\s+(?:of\s+(?:\w+\s+){{0,3}}experience\s+)?with\s+(?:an?\s+)?(?:BS|BA|B\.S\.?|B\.A\.?|MS|MA|MBA|PhD|'
               r'bachelor\w*|master\w*|associate\w*|degree|high school|HS|GED)\b', re.I),
]
# "For over 30 years, Acme has ...", "celebrating 100 years", "company with over 28 years of experience": the company's age, not a requirement.
_HISTORY_BEFORE = re.compile(
    r'\b(?:for|over|nearly|almost|more than|than|past|last|celebrating|spent|since|founded|'
    r'anniversary|ago|history of|legacy of|in business(?: for)?|'
    r'(?:company|firm|contractor|provider|manufacturer|leader|organization|organisation|business|agency)\s+'
    r'(?:has|have|is|was|are|with)\s+(?:(?:over|more than|nearly|almost|at least)\s+)?)\s*'
    r'(?:the\s+(?:past|last)\s+)?(?:over\s+|nearly\s+|almost\s+|more than\s+)?$', re.I)
_COMPANY_TENURE_SENTENCE = re.compile(
    r'\b(?:we\s+(?:have\s+been|are)|(?:company|firm|contractor|provider|manufacturer|agency|organization|organisation)\s+(?:with|has|have|serving))\b[^.\n]{0,60}$', re.I)


def _years_value(token):
    if token is None:
        return None
    token = token.lower()
    return float(_NUMBER_WORDS[token]) if token in _NUMBER_WORDS else float(token)


def experience_candidates(text):
    out, seen = [], set()
    for pattern in _EXPERIENCE_PATTERNS:
        for match in pattern.finditer(text):
            unit = re.search(r'(?:years?|yrs?)[\'’]?', match.group(), re.I)
            if unit and _NOT_EXPERIENCE.match(text, match.start() + unit.end()):
                continue
            low, high = _years_value(match['low']), _years_value(match.groupdict().get('high'))
            if low is None or low > 20 or (high is not None and (high < low or high > 25)):
                continue
            start = match.start('low')
            if any(abs(start - other) < 3 for other in seen):
                continue
            line_before = text[max(0, start - 90):start].rsplit('\n', 1)[-1]  # a heading above is not "for 30 years"
            if (_HISTORY_BEFORE.search(line_before) or (low >= 8 and _COMPANY_TENURE_SENTENCE.search(line_before))) and not re.search(
                    r'\b(?:minimum|at least|requires?|required|must|candidate|you\s+have|bringing|bring)\b', line_before[-45:], re.I):
                continue
            following = text[match.end():match.end() + 45]
            if re.match(r'\s*(?:in\s+a\s+row|next\s+\d+\s+years)\b', following, re.I):
                continue
            if (low >= 10 and re.match(r'\s*(?:of\s+)?(?:serving|helping|providing|delivering|bringing|experience across|combined experience)\b', following, re.I)) \
                    or ('experience' not in match.group().lower() and not match.groupdict().get('plus') and
                        re.match(r'\s*(?:of\s+)?(?:continuous|growth|history|service|operation|excellence|innovation|building)\b', following, re.I)):
                continue
            seen.add(start)
            groups = match.groupdict()
            req = (groups['req'].lower() if groups.get('req') else
                   'alternative' if pattern in _EXPERIENCE_PATTERNS[-2:] else requirement(text, match.start(), match.end()))
            out.append({'min': low, 'max': high, 'requirement': req,
                        'source': 'jd', 'status': 'explicit', 'evidence': evidence(text, match.start(), match.end(), context=True)})
    return out


_APOS = r"(?:'|’)?"
_SECTION_VOCAB = {
    'preferred_qualifications': [
        r'(?:preferred|desired|desirable|additional|bonus|ideal)\s+(?:qualifications?|requirements?|skills?|experience|expeirence)(?:\s+(?:and|&)\s+(?:skills?|experience|expeirence|qualifications?))?',
        r'nice[- ]to[- ]haves?', r'bonus(?: points)?(?: if you have)?', rf'(?:it{_APOS}s )?a plus(?: if you have)?', r'pluses',
        rf'while not required,? (?:it{_APOS}s )?(?:an? )?(?:added )?plus if you (?:also )?have', r'extra credit', r'good to have',
        r'we\s+value',
    ],
    'key_responsibilities': [
        r'(?:key |main |primary |core |essential )?(?:responsibilities|duties)(?:\s+(?:and|&)\s+(?:responsibilities|duties))?',
        r'essential\s+job\s+(?:duties|functions)', r'about\s+this\s+role',
        rf'what you{_APOS}ll (?:do|be doing)(?: at [^\n:]{{1,50}})?', r'what you will (?:do|be doing)', r'(?:the|your) role(?:\s+at\s+[^\n:]{1,50})?',
        r'role responsibilities', rf'(?:the )?impact you{_APOS}ll have', r'(?:the )?impact you will (?:have|make)', r'your impact',
        r'a typical day', r'day[- ]to[- ]day', r'in this role,? you will', r'job duties',
        r'essential (?:duties|functions)(?: and responsibilities)?', r'vos missions', r'ihre aufgaben', r'deine aufgaben',
        r'responsabilidades',
    ],
    'basic_qualifications': [
        r'(?:basic|minimum|required|essential|key|core|mandatory|must[- ]have)\s+(?:qualifications?|requirements?|skills?|experience|expeirence)(?:\s+(?:and|&)\s+(?:skills?|experience|expeirence|qualifications?))?',
        r'(?:qualifications?\s+)?you\s+must\s+have',
        r'qualifications?', r'requirements?', r'job requirements',
        r'(?:skills|experience|education)\s*(?:&|and)\s*(?:qualifications?|experience|skills|education|requirements?|abilities)',
        rf'what you{_APOS}ll need', r'what you need(?: to succeed)?', rf'what we{_APOS}re looking for', r'what we look for',
        r'who you are', r'about you', r'you have', r'you bring', r'what you bring', rf'what you{_APOS}ll bring',
        r'your (?:expertise|experience|background|skills|profile|qualifications)(?:\s*(?:&|and)\s*(?:experience|expertise|skills))?',
        r'(?:the\s+)?ideal candidate(?: will have)?', r'must[- ]haves?', rf'we{_APOS}d love to hear from you if you have',
        r'you might be a (?:good |great )?fit if(?: you have)?', r'knowledge,? skills,? (?:and|&) abilities', r'competencies',
        r'votre profil', r'profil recherch[ée]', r'votre expertise', r'ihr profil', r'das bringst du mit', r'requisitos',
        r'requisiti',
    ],
}
# Headings that end a section without starting a field (benefits, company, legal).
_STOP_HEADERS = [
    r'benefits?(?: (?:and|&) perks)?', r'perks(?: (?:and|&) benefits)?', r'what we offer', rf'why (?:join|work)[\w .&{_APOS}-]{{0,40}}',
    r'compensation(?: (?:and|&) benefits)?', r'pay(?: range| transparency)?[\w .&-]{0,40}', r'(?:annual )?(?:base )?salary[\w .&-]{0,40}',
    r'about (?:us|the company|the team|the role|[\w .&-]{1,30})', r'who we are',
    r'our (?:company|mission|values|culture|story|commitment[\w .&-]{0,60})',
    r'equal (?:employment )?opportunity[\w .&-]{0,60}', r'eeo[\w .&-]{0,40}', r'accommodations?[\w .&-]{0,60}',
    rf'how we{_APOS}ll take care of you', r'(?:your )?location', r'(?:the )?community you will join', r'diversity[\w .&-]{0,40}',
    r'inclusion[\w .&-]{0,40}', r'privacy[\w .&-]{0,40}', r'how to apply', r'next steps', r'(?:the )?interview process',
    r'life at [\w .&-]{1,30}', r'disclaimer[\w .&-]{0,40}', r'additional information', r'other information',
]


def _heading_regex(phrases, inline):
    body = '|'.join(phrases)
    if inline:
        # Flattened text: a known heading followed by a colon.
        return re.compile(rf'(?:^|(?<=[.!?*\n])\s*|(?<=\s))\**\s*(?P<h>{body})\s*\**\s*[:：]', re.I)
    return re.compile(rf'(?im)^[ \t]*(?:[#>*•\-]+[ \t]*)?\**[ \t]*(?P<h>{body})[ \t]*\**[ \t]*[:：]?[ \t]*\**[ \t]*$')


_FIELD_HEADINGS = {field: (_heading_regex(p, False), _heading_regex(p, True)) for field, p in _SECTION_VOCAB.items()}
_STOP_HEADINGS = (_heading_regex(_STOP_HEADERS, False), _heading_regex(_STOP_HEADERS, True))
# Any short line ending in a colon is a heading too ("Physical Requirements:" ends "Qualifications").
_GENERIC_HEADING = re.compile(r'(?m)^[ \t]*\**[ \t]*[A-Z][^\n.!?]{2,60}:[ \t]*\**[ \t]*$')
_PREFERRED_LINE = re.compile(r'\b(?:preferred|a plus|nice[- ]to[- ]have|bonus|desirable|ideally|advantageous|an advantage)\b', re.I)
_QUALIFICATION_WORDS = re.compile(r'\b(?:experience|degree|knowledge|familiar(?:ity)?|skills?|certifi\w+|proficien\w+|background|'
                                  r'understanding|license|MBA|bachelor|master)\b', re.I)


_COLONLESS_INLINE = {
    'basic_qualifications': re.compile(rf'(?:^|(?<=[\s.!?]))(?P<h>YOU MUST HAVE|What you{_APOS}ll bring|What you will bring|What you{_APOS}ll need|What you will need|What we{_APOS}re looking for|Who you are|WHO YOU ARE|QUALIFICATIONS|REQUIREMENTS)(?=\s+[A-Z0-9•\-\*])'),
    'preferred_qualifications': re.compile(r'(?:^|(?<=[\s.!?]))(?P<h>WE VALUE|Nice to have|NICE TO HAVE|BONUS POINTS)(?=\s+[A-Z0-9•\-\*])'),
    'key_responsibilities': re.compile(rf'(?:^|(?<=[\s.!?]))(?P<h>What you{_APOS}ll do|What you will do|WHAT YOU{_APOS}LL DO|WHAT YOU WILL DO|ESSENTIAL JOB FUNCTIONS|KEY RESPONSIBILITIES)(?=\s+[A-Z0-9•\-\*])'),
}
_COLONLESS_STOP = re.compile(
    r'(?:^|(?<=[\s.!?]))(?P<h>WHAT WE OFFER|What we offer|BENEFITS(?: AND PERKS)?|COMPENSATION(?: AND BENEFITS)?|'
    r'EQUAL (?:EMPLOYMENT )?OPPORTUNITY|ABOUT (?:US|THE COMPANY|[A-Z][A-Z0-9&.-]{1,25})|About (?:us|the company))(?=\s+[A-Z0-9•\-\*])'
)


def section_fields(text):
    """Headed qualification/responsibility blocks; each runs until the next heading of any kind."""
    lined = text.count('\n') >= 3
    starts, stops = [], []
    for field, (line_pattern, inline_pattern) in _FIELD_HEADINGS.items():
        for pattern in ((line_pattern, inline_pattern) if lined else (inline_pattern,)):
            starts.extend((m.start('h'), m.end(), field) for m in pattern.finditer(text))
    for field, cpat in _COLONLESS_INLINE.items():
        starts.extend((m.start('h'), m.end(), field) for m in cpat.finditer(text))
    for pattern in (_STOP_HEADINGS if lined else _STOP_HEADINGS[1:]):
        stops.extend(m.start('h') for m in pattern.finditer(text))
    stops.extend(m.start('h') for m in _COLONLESS_STOP.finditer(text))
    if lined:
        stops.extend(m.start() for m in _GENERIC_HEADING.finditer(text))
    # Longest heading first at each position; a heading inside another one ("Qualifications"
    # within "Preferred Qualifications:") is part of it, not a heading of its own.
    unique, covered_until = [], -1
    for begin, content_start, field in sorted(starts, key=lambda item: (item[0], -item[1])):
        if begin >= covered_until:
            unique.append((begin, content_start, field))
            covered_until = content_start
    boundaries = sorted({begin for begin, _, _ in unique} | set(stops))
    fields = {}
    for begin, content_start, field in unique:
        following = [b for b in boundaries if b > begin + 1]
        content_end = following[0] if following else len(text)
        value = text[content_start:content_end].strip(' \t\r\n:-*')[:6000]
        if len(value) >= 3 and re.search(r'\w{2}', value) and field not in fields:
            fields[field] = value
    if 'preferred_qualifications' not in fields:
        # No preferred heading: lines saying "... is a plus" / "... preferred" are the preferred qualifications.
        pool = fields.get('basic_qualifications') or text
        lines = [line.strip(' -*•') for line in re.split(r'\n|(?<=[.;])\s+', pool)]
        preferred = [line for line in lines if 10 <= len(line) <= 400 and _PREFERRED_LINE.search(line)
                     and _QUALIFICATION_WORDS.search(line)]
        if preferred:
            fields['preferred_qualifications'] = '\n'.join(dict.fromkeys(preferred))[:2000]
    return fields


SOURCE_KEYS = ('source_board', 'salary', 'salary_min', 'salary_max', 'salary_currency', 'salary_period', 'skills',
               'work_mode', 'job_type', 'experience', 'compensation', 'baseSalary', 'salaryRange', 'structured_fields')


def _board_number(value):
    """A board pay amount: a number, or a number sent as text ("90000", "90,000.00")."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value if Decimal(str(value)).is_finite() else None  # kept as sent: 70000.0 stays a float
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not re.fullmatch(r'\d+(?:\.\d+)?|\d{1,3}(?:,\d{3})+(?:\.\d+)?', text):
        return None
    number = Decimal(text.replace(',', ''))
    return int(number) if number == number.to_integral_value() else float(number)


_BOARD_CURRENCY_SYMBOLS = {'£': 'GBP', '€': 'EUR', '₹': 'INR', 'US$': 'USD', 'CA$': 'CAD', 'C$': 'CAD', 'AU$': 'AUD',
                           'A$': 'AUD', 'NZ$': 'NZD', 'SG$': 'SGD', 'S$': 'SGD', 'HK$': 'HKD', 'R$': 'BRL'}


def _board_currency(value):
    """An ISO 4217 code from a board field, or None: never a guess ("Dollars", "$" alone)."""
    if not isinstance(value, str):
        return None
    text = value.strip().upper()
    if re.fullmatch(r'[A-Z]{3}', text):
        return text
    return _BOARD_CURRENCY_SYMBOLS.get(text)


def _structured_salary(source):
    # Only explicit board adapters mark structured_fields; legacy guesses are not facts.
    sf = source.get('structured_fields') or {}
    values = sf.get('salary') or source.get('baseSalary') or source.get('salaryRange')
    if values is None and not source.get('source_board') and (source.get('salary_min') is not None or source.get('salary_max') is not None):
        values = {'min': source.get('salary_min'), 'max': source.get('salary_max'), 'currency': source.get('salary_currency'), 'period': source.get('salary_period')}
    if not isinstance(values, dict):
        return []
    value = values
    inner = values.get('value')
    if isinstance(inner, dict) and any(inner.get(k) is not None for k in ('minValue', 'maxValue', 'min', 'max', 'value')):
        value = inner  # schema.org: the range sits in the nested QuantitativeValue
    # else the nested value gives only the unit and the range is on the salary itself.
    raw_low, raw_high = value.get('minValue', value.get('min')), value.get('maxValue', value.get('max'))
    if raw_low is None and raw_high is None:
        raw_low = raw_high = value.get('value')
    if raw_low is None and raw_high is None:
        return []
    low, high = _board_number(raw_low), _board_number(raw_high)
    if (raw_low is not None and low is None) or (raw_high is not None and high is None):
        return []  # a value that is not a plain number ("competitive", "DOE")
    # 0 is a placeholder ("minValue": 0), not pay; an inverted range is a data error.
    if any(v <= 0 for v in (low, high) if v is not None) or (low is not None and high is not None and low > high):
        return []
    nested_unit = inner.get('unitText') if isinstance(inner, dict) else None
    unit = str(value.get('unitText') or nested_unit or values.get('unitText') or values.get('period')
               or value.get('interval') or '').lower()
    period = {'hourly': 'hour', 'annually': 'year', 'annual': 'year', 'yearly': 'year',
              'monthly': 'month', 'weekly': 'week', 'daily': 'day'}.get(unit, unit)
    if period not in _PERIODS:
        # Lever/Ashby style intervals: "per-year-salary", "per_hour_wage", "PER_YEAR".
        token = re.search(r'\b(hour|year|annum|month|week|day)\b', period.replace('-', ' ').replace('_', ' '))
        period = {'annum': 'year'}.get(token.group(1), token.group(1)) if token else period
    resolved_currency = _board_currency(values.get('currency') or source.get('salary_currency'))
    resolved_period = period if period in _PERIODS else None
    return [{'min': low, 'max': high, 'currency': resolved_currency,
             'period': resolved_period, 'component': values.get('component', 'base'),
             'location': values.get('location'),
             'text': format_salary(low, high, resolved_currency, resolved_period),
             'source': 'board', 'status': 'explicit',
             'evidence': {'field': 'structured_fields.salary', 'value': deepcopy(values)}}]


_CURRENCY_SYMBOLS = {'USD': '$', 'CAD': 'CA$', 'AUD': 'AU$', 'NZD': 'NZ$', 'SGD': 'SG$',
                     'HKD': 'HK$', 'GBP': '£', 'EUR': '€', 'INR': '₹', 'JPY': '¥', 'BRL': 'R$'}


def format_salary(low, high, currency=None, period=None):
    """Render a structured board salary as display text.

    The raw structured payload stays on the candidate's `evidence`, so nothing
    is lost -- but `salary` is surfaced directly in the dashboard and must be
    human readable rather than a serialized dict.
    """
    def money(value):
        if value is None:
            return ''
        decimal = Decimal(str(value))
        precision = max(2, -decimal.normalize().as_tuple().exponent) if decimal != decimal.to_integral_value() else 0
        number = f'{decimal:,.{precision}f}'
        if not currency:
            return number
        symbol = _CURRENCY_SYMBOLS.get(str(currency).upper())
        return f'{symbol}{number}' if symbol else f'{currency} {number}'

    if low is not None and high is not None and low != high:
        amount_text = f'{money(low)} - {money(high)}'
    else:
        amount_text = money(low if low is not None else high)
    if amount_text and low is None:
        amount_text = 'Up to ' + amount_text
    elif amount_text and high is None:
        amount_text = 'From ' + amount_text
    if not amount_text:
        return ''
    if period == 'biweekly':
        return f'{amount_text} bi-weekly'
    if period == 'semimonthly':
        return f'{amount_text} semi-monthly'
    return f'{amount_text} per {period}' if period else amount_text


# "Remote Sensing Scientist" / "Remote Patient Monitoring" name the work, not where it happens.
_PLACE_MODE = [('Remote', re.compile(r'\bremote\b(?![- ]?(?:sensing|control|patient|monitoring|operations?|operator|pilot|'
                                     r'access|support center|site manager|surgery|camera))', re.I)), ('Hybrid', re.compile(r'\bhybrid\b', re.I)),
               ('Onsite', re.compile(r'\b(?:on[- ]?site|in[- ]office)\b', re.I))]
_WORK_MODES = ('Remote', 'Hybrid', 'Onsite')
_JOB_TYPES = ('full_time', 'part_time', 'contract', 'temporary', 'internship')


def _place_mode(title, location):
    """Board location/title such as "Remote - US" or "Analyst (Hybrid)"; None when absent or mixed."""
    for field, value in (('location', location), ('title', title)):
        found = {mode for mode, pattern in _PLACE_MODE if pattern.search(value or '')}
        if len(found) == 1:
            return {'value': found.pop(), 'status': 'explicit', 'source': 'board_' + field,
                    'evidence': {'field': field, 'value': value}}
    return None


def _canonical(key, val):
    """A board's own work mode / job type value in this module's vocabulary, or None."""
    mapping = {'remote': 'Remote', 'hybrid': 'Hybrid', 'on_site': 'Onsite', 'onsite': 'Onsite', 'on site': 'Onsite',
               'in person': 'Onsite',
               'full-time': 'full_time', 'full time': 'full_time', 'part-time': 'part_time', 'part time': 'part_time',
               'full_time': 'full_time', 'part_time': 'part_time', 'contract': 'contract', 'temporary': 'temporary',
               'internship': 'internship'}
    raw = str(val or '').lower().strip()
    normalized = re.sub(r'[_-]+', ' ', raw).strip()
    canonical = mapping.get(raw) or mapping.get(normalized)
    if key == 'work_mode':
        if canonical in _WORK_MODES:
            return canonical
        # Free-text board values: "In-Office", "Remote - US", "Hybrid (3 days)", "Fully Remote".
        found = {mode for mode, pattern in (('Remote', r'\bremote\b'), ('Hybrid', r'\bhybrid\b'),
                                            ('Onsite', r'\b(?:on ?site|in office|in person|office based)\b'))
                 if re.search(pattern, normalized) and not re.search(r'\b(?:not|non|no)\s+' + pattern[2:], normalized)}
        return found.pop() if len(found) == 1 else None
    if canonical in _JOB_TYPES:
        return canonical
    if re.search(r'\bfull\s*time\b', normalized): return 'full_time'
    if re.search(r'\bpart\s*time\b', normalized): return 'part_time'
    if re.search(r'\b(?:internship|intern|co op)\b', normalized): return 'internship'
    if re.search(r'\b(?:contract|contractor|fixed term|freelance)\b', normalized): return 'contract'
    if re.search(r'\b(?:temporary|seasonal)\b', normalized): return 'temporary'
    return None


def _rules(text, title, source, location=''):
    salaries = _structured_salary(source)
    board_salary = source.get('salary')
    if isinstance(board_salary, str) and board_salary.strip():
        salaries.extend(salary_candidates('Salary: ' + description_text(board_salary), 'salary', 'board'))
    compensation = source.get('compensation')
    if isinstance(compensation, dict):
        for key in ('scrapeableCompensationSalarySummary', 'compensationTierSummary', 'salary', 'salaryRange', 'payRange'):
            value = compensation.get(key)
            if isinstance(value, str) and value.strip():
                salaries.extend(salary_candidates('Salary: ' + description_text(value), 'compensation.' + key, 'board'))
    salaries.extend(salary_candidates(text))
    skills = skill_candidates(text)
    # Merge additional source skills only when the JD supports the term.
    existing = source.get('skills') or []
    if isinstance(existing, str):
        existing = [s.strip() for s in existing.split(',') if s.strip()]
    names = {s['name'].casefold() for s in skills}
    for name in existing if isinstance(existing, list) else []:
        if not isinstance(name, str) or name.casefold() in names:
            continue
        match = re.search(r'(?<!\w)' + re.escape(name) + r'(?!\w)', text, re.I)
        if match:
            skills.append({'name': name, 'requirement': requirement(text, match.start(), match.end()), 'source': 'jd',
                           'status': 'explicit', 'evidence': evidence(text, match.start(), match.end(), context=True)})
            names.add(name.casefold())
    modes = work_mode(text)
    if modes.get('source') != 'jd_label':
        # The board's own location/title ("Remote - US") beats free-text guesses.
        placed = _place_mode(title, location)
        if placed:
            modes = placed
    types = employment_type(title + '\n' + text)
    if types.get('evidence'):
        types['evidence']['field'] = 'title_and_description'
    sf = source.get('structured_fields') or {}
    for key, obj in (('work_mode', modes), ('job_type', types)):
        val = sf.get(key)
        canonical = _canonical(key, val)
        if key == 'job_type' and obj['value'] == 'internship' and canonical in ('full_time', 'part_time'):
            canonical = None  # "IT Support Intern" listed as Full time: an internship (often full-time)
        if canonical:
            if obj['value'] and canonical != obj['value']:
                obj.update(value=None, status='conflict', candidates=[obj.copy(), {'value': canonical, 'source': 'board'}])
            else:
                obj.update(value=canonical, source='board', status='explicit', evidence={'field': 'structured_fields.' + key, 'value': val})
        elif not obj['value'] and obj.get('status') == 'not_stated':
            # Last resort: the scraper's own top-level value (e.g. board metadata).
            fallback = _canonical(key, source.get(key))
            if fallback:
                obj.update(value=fallback, source='board_field', status='explicit',
                           evidence={'field': key, 'value': source.get(key)})
    education = []
    for match in re.finditer(
        rf"\b(?:bachelor{_APOS}s(?:\s+degree)?|master{_APOS}s(?:\s+(?:degree|in|of|preferred|required|or\s+(?:higher|equivalent)))|Ph\.?D\.?|doctorate|associate{_APOS}s\s+degree|advanced\s+degree|university\s+degree|college\s+degree|high\s+school\s+diploma|GED)\b"
        r"|\bdegree\s+in\s+(?:computer science|data science|engineering|chemical engineering|mathematics|statistics|physics|science|chemistry|biology|stem|business|finance|accounting|economics|supply chain|logistics|operations|veterinary|nursing|radiologic|human resources|marketing|law|information technology)\b",
        text, re.I,
    ):
        # Skip non-degree phrases like "Old Masters", "master data", "Master File", "MS Office", state "MS".
        if re.match(rf"master{_APOS}s?\b", match.group(), re.I) and re.search(r"\b(?:old|material|product|scrum|web|post|pay|task|data|file)\s+$", text[max(0, match.start() - 15):match.start()], re.I):
            continue
        education.append({'value': match.group(), 'requirement': requirement(text, match.start(), match.end()),
                          'evidence': evidence(text, match.start(), match.end(), context=True), 'source': 'jd'})
    return {'version': VERSION, 'salary_candidates': salaries, 'skills': skills,
            'work_mode': modes, 'job_type': types, 'experience': experience_candidates(text),
            'education': education,
            'certifications': extract_certifications(text),
            'travel': extract_travel(text),
            'relocation_assistance': extract_relocation(text),
            'languages': extract_languages(text),
            'work_schedule': extract_schedule(text),
            'model': {'status': 'disabled'}}


_DOLLAR_COUNTRIES = [
    ('CAD', re.compile(r'\b(?:canada|toronto|vancouver|montr[eé]al|calgary|ottawa|edmonton|winnipeg|mississauga|'
                       r'quebec|ontario|british columbia|alberta)\b|,\s*(?:ON|BC|AB|QC|MB|SK|NS|NB|NL|PE)\b(?!\s*,?\s*(?:US|USA)\b)', re.I)),
    ('AUD', re.compile(r'\b(?:australia|sydney|melbourne|brisbane|perth|adelaide|canberra|NSW|VIC|QLD)\b', re.I)),
    ('NZD', re.compile(r'\b(?:new zealand|auckland|wellington|christchurch)\b', re.I)),
    ('SGD', re.compile(r'\bsingapore\b', re.I)),
    ('HKD', re.compile(r'\bhong kong\b', re.I)),
]
# Plausible pay per period in major currencies; outside these it is a typo or not pay.
_PAY_BOUNDS = {'hour': (7, 500), 'day': (40, 10_000), 'week': (150, 40_000), 'biweekly': (300, 60_000), 'semimonthly': (300, 60_000), 'month': (400, 200_000), 'year': (10_000, 1_500_000)}
_PAY_CURRENCIES = {'USD', 'CAD', 'AUD', 'NZD', 'SGD', 'GBP', 'EUR', 'CHF'}
_REGION_STOP = {'base', 'pay', 'range', 'salary', 'total', 'compensation', 'for', 'the', 'and', 'in', 'of', 'this', 'role',
                'position', 'annual', 'hourly', 'zone', 'tier', 'location', 'locations', 'based', 'candidates', 'market'}


def dollar_currency(location):
    """Which dollar a bare "$" means, from the job's location (US dollars unless it says otherwise)."""
    for code, pattern in _DOLLAR_COUNTRIES:
        if pattern.search(location or ''):
            return code
    return 'USD'


_COUNTRY_CURRENCY = {'US': 'USD', 'GB': 'GBP', 'IN': 'INR', 'DE': 'EUR', 'NL': 'EUR', 'FR': 'EUR', 'ES': 'EUR', 'IE': 'EUR',
                     'IT': 'EUR', 'BR': 'BRL', 'AU': 'AUD', 'SG': 'SGD', 'CA': 'CAD', 'NZ': 'NZD'}


def local_currency(location):
    """The currency of the country a location names, or None when it names none."""
    for code, pattern in _DOLLAR_COUNTRIES:
        if pattern.search(location or ''):
            return code
    from .jd_enricher import infer_country
    return _COUNTRY_CURRENCY.get(infer_country(location or '') or '')


def _resolve(candidate, location):
    """Fill a candidate's currency ("$" by location) and period (by size); None when it cannot be pay."""
    c = dict(candidate)
    if not c.get('currency') and '$' in (c.get('text') or ''):
        c['currency'] = dollar_currency(location)
        c['currency_inferred'] = True
    elif not c.get('currency') and c.get('source') == 'board':
        # A board's numeric salary field without a currency: the job's own country's.
        c['currency'] = local_currency(location)
        c['currency_inferred'] = bool(c['currency'])
    top = c['max'] if c['max'] is not None else c['min']
    low = c['min'] if c['min'] is not None else c['max']
    if top is None or low is None or low <= 0 or top <= 0 or top < low:
        return None
    # Unmarked non-currency tokens ("2K", "3M", "20L") must never survive as salary without a real currency or pay label.
    if not c.get('currency') and not c.get('labeled'):
        return None
    if c.get('currency') in _PAY_CURRENCIES or (not c.get('currency') and c.get('marked')):
        if c.get('period') and not _PAY_BOUNDS[c['period']][0] <= top <= _PAY_BOUNDS[c['period']][1]:
            # "$60,000 - $80,000 per hour": the period word belonged to another amount; discard impossible extremes.
            if top > 1_500_000 and c.get('currency') in _PAY_CURRENCIES:
                return None
            c['period'] = None
        if not c.get('period'):
            c['period'] = 'year' if 15_000 <= top <= 1_500_000 else 'hour' if 7 <= top <= 250 else None
            c['period_inferred'] = bool(c['period'])
        if not c.get('period'):
            return None
        # Guard against nonsensical annual values (e.g. "$45 - $80 per year" or "$12 per year").
        if c['period'] == 'year' and (low < 10_000 or top < 15_000):
            if 7 <= top <= 250:
                c['period'] = 'hour'
                c['period_inferred'] = True
            else:
                return None
        if c['period'] == 'hour' and (low < 7 or top > 500):
            return None
        if c['period'] == 'day' and low < 40:
            return None
    if c.get('currency') and c.get('period'):
        c['status'] = 'explicit' if not (c.get('currency_inferred') or c.get('period_inferred')) else 'inferred'
    c['text'] = format_salary(c['min'], c['max'], c.get('currency'), c.get('period'))
    return c


def select_salary(candidates, location=''):
    """The job's pay among the amounts found, or (None, candidates) when it cannot be told apart.

    Returns (selected, primary): primary is the pool the choice was made from.
    """
    pool = [c for c in candidates if c['component'] == 'base'] or \
           [c for c in candidates if c['component'] == 'unspecified']
    fallback = not pool
    if fallback:
        # Only on-target / total compensation stated: better than nothing, labelled as such.
        pool = [c for c in candidates if c['component'] in ('ote', 'total')]
    if any(c.get('marked', True) for c in pool):
        pool = [c for c in pool if c.get('marked', True)]  # bare numbers lose to amounts with a currency
    else:
        pool = [c for c in pool if c.get('labeled')]  # and alone count only right after "Salary:" / "Pay
    resolved = [r for r in (_resolve(c, location) for c in pool) if r]
    if len(resolved) > 1:
        # Per-region ranges ("San Francisco, CA, Mountain View, CA, and Seattle, WA: ..."): match the job's city/state.
        place = (location or '').lower()
        city_tok = place.split(',')[0].strip()
        local = []
        if len(city_tok) > 2:
            local = [c for c in resolved if c.get('location') and re.search(rf'\b{re.escape(city_tok)}\b', c['location'].lower())]
        if not local:
            local = [c for c in resolved if c.get('location') and any(
                len(word) > 2 and re.search(rf'\b{re.escape(word)}\b', place)
                for word in re.findall(r'[a-z]+', c['location'].lower()) if word not in _REGION_STOP)]
        if local and len({(c['min'], c['max']) for c in local}) == 1:
            resolved = local[:1]
    if not resolved:
        return None, pool
    if len(resolved) == 1:
        chosen = resolved[0]
    else:
        currencies = {c.get('currency') for c in resolved}
        if len(currencies) > 1:
            # One range per country ("US: $118k-216k; Canada: CA$171k-201k"): the job's own country;
            # otherwise the amount right after a pay label ("Salary: Up to £100,000").
            local = dollar_currency(location) if any('$' in (c.get('text') or '') for c in resolved) else None
            resolved = ([c for c in resolved if c.get('currency') == local] or
                        [c for c in resolved if c.get('labeled')] or resolved)
            currencies = {c.get('currency') for c in resolved}
        periods = {c['period'] for c in resolved}
        if len(currencies) > 1 or len(periods) > 1:
            # Dual annual + hourly equivalent ("$130k-$190k/year ($62-$91/hour)"): keep annual.
            if len(currencies) == 1 and periods == {'year', 'hour'}:
                annual = [c for c in resolved if c['period'] == 'year' and c.get('min') and c.get('max')]
                hourly = [c for c in resolved if c['period'] == 'hour' and c.get('min') and c.get('max')]
                if annual and hourly:
                    a_low, h_low = annual[0]['min'] / 2080.0, hourly[0]['min']
                    if 0.75 * h_low <= a_low <= 1.3 * h_low:
                        resolved = annual
                        periods = {'year'}
        if len(currencies) > 1 or len(periods) > 1:
            # Pay is usually one period; keep the one with a range (hourly add-ons are single amounts).
            ranged = [c for c in resolved if c['min'] is not None and c['max'] is not None and c['min'] < c['max']]
            if len({(c.get('currency'), c['period']) for c in ranged}) == 1:
                resolved = ranged
            elif not ranged and len(currencies) == 1:
                resolved = resolved[:1]  # "$23.55 per hour, equivalent to an annual salary of $49k": the first
            else:
                return None, pool
        ranges = [c for c in resolved if c['min'] is not None and c['max'] is not None and c['min'] < c['max']]
        group = ranges or resolved
        low = min(c['min'] for c in group if c['min'] is not None) if any(c['min'] is not None for c in group) else None
        high = max(c['max'] for c in group if c['max'] is not None) if any(c['max'] is not None for c in group) else None
        floor = low if low is not None else high
        # Several ranges or amounts of one scale are pay zones or levels: one overall range.
        # Many single amounts are a table (miles, levels, statistics), not this job's pay.
        if floor is None or (high or floor) > 4 * floor or (not ranges and (len(group) > 3 or (high or floor) > 2 * floor)):
            return None, pool
        if len(group) == 1:
            chosen = group[0]
        else:
            currency, period = next(iter(currencies)), next(iter(periods))
            chosen = {'min': low, 'max': high, 'currency': currency, 'period': period, 'status': 'combined',
                      'text': format_salary(low, high, currency, period)}
    if fallback:
        chosen = dict(chosen, text=f"{chosen['text']} ({'OTE' if chosen.get('component') == 'ote' else 'total compensation'})",
                      status='fallback_' + str(chosen.get('component') or 'total'))
    return chosen, pool


def _stored_salary_text(raw):
    """A scraper's salary text only when it reads as an amount ("$120k", "USD 50,000"); never a stray "2"."""
    value = str(raw.get('salary') or '').strip()
    return value if value and (_MONEY_MARKER.search(value) or re.search(r'\d{3}', value)) else ''


def project(raw, result, text, original, source, key):
    """Project evidence-rich results to the existing flat job schema."""
    result = deepcopy(result)
    # Deduplicate equivalent candidates without merging distinct currencies/regions/components.
    candidates = []
    seen = set()
    for candidate in result['salary_candidates']:
        signature = tuple(candidate.get(k) for k in ('min', 'max', 'currency', 'period', 'component', 'location'))
        if signature not in seen:
            seen.add(signature)
            candidates.append(candidate)
    result['salary_candidates'] = candidates
    selected, primary = select_salary(candidates, str(raw.get('location') or ''))
    result['salary_status'] = (selected['status'] if selected else 'ambiguous' if len(primary) > 1 else 'not_stated')
    if not selected and result['salary_status'] == 'ambiguous':
        # Several amounts and none clearly the pay: no salary, rather than the scraper's guess.
        raw = dict(raw, salary='', salary_min=None, salary_max=None, salary_currency='', salary_period=None)
    result['source_fields'] = deepcopy(source)
    result['input_hash'] = key
    result['description_sha256'] = sha256(text.encode()).hexdigest()
    names = list(dict.fromkeys(s['name'] for s in result['skills']))
    found = result['experience']
    required = [e for e in found if e.get('requirement') == 'required']
    alternatives = [e for e in found if e.get('requirement') == 'alternative']
    if required:
        exp = max(required, key=lambda item: item.get('min') or 0)
    elif alternatives:
        exp = min(alternatives, key=lambda item: item.get('min') or 0)
    else:
        exp = max(found, key=lambda item: item.get('min') or 0) if found else None
    board_years = (source.get('structured_fields') or {}).get('experience_min')
    if exp is None and isinstance(board_years, (int, float)) and not isinstance(board_years, bool):
        exp = {'min': float(board_years), 'max': None, 'evidence': {'text': f'{board_years:g}+ years (board field)'}}
    out = dict(raw)
    sections = section_fields(text)
    basic_q = raw.get('basic_qualifications') or sections.get('basic_qualifications')
    pref_q = raw.get('preferred_qualifications') or sections.get('preferred_qualifications')
    edu_reqs, study_quals = _extract_study_details(
        text,
        list(dict.fromkeys(item['value'] for item in result['education'])),
        basic_q,
        pref_q,
    )
    out.update(description=text, description_raw=original, extraction=result,
               salary=selected['text'] if selected else _stored_salary_text(raw),
               salary_min=selected['min'] if (selected and selected.get('min') is not None) else raw.get('salary_min'),
               salary_max=selected['max'] if (selected and selected.get('max') is not None) else raw.get('salary_max'),
               salary_currency=(selected['currency'] or '') if selected else (raw.get('salary_currency') or ''),
               salary_period=selected['period'] if (selected and selected.get('period')) else raw.get('salary_period'),
               skills=', '.join(names), skills_required=list(dict.fromkeys(s['name'] for s in result['skills'] if s['requirement'] == 'required')),
               skills_preferred=list(dict.fromkeys(s['name'] for s in result['skills'] if s['requirement'] == 'preferred')),
               work_mode=result['work_mode']['value'] or '', job_type=result['job_type']['value'] or '',
               is_remote=(result['work_mode']['value'] == 'Remote') if result['work_mode']['value'] else None,
               experience=exp['evidence']['text'] if exp else '',
               experience_min=exp['min'] if exp else None, experience_max=exp['max'] if exp else None,
               education_requirements=edu_reqs,
               study_qualifications=study_quals,
               basic_qualifications=basic_q,
               preferred_qualifications=pref_q,
               key_responsibilities=raw.get('key_responsibilities') or sections.get('key_responsibilities'))
    return out


_EDU_DEGREE_PATTERNS = [
    # Case-insensitive spelled-out degree phrases (never match bare "Associate" or English words like "as", "be", "me")
    (re.compile(r"\b(?:Doctorate|Doctor\s+of\s+Philosophy)\b", re.I), "PhD"),
    (re.compile(rf"\b(?:Master{_APOS}s?\s+degree|Master\s+of\s+(?:Science|Arts|Engineering|Technology|Business\s+Administration))\b", re.I), "Master's Degree"),
    (re.compile(r"\bAdvanced\s+Degree\b", re.I), "Advanced Degree"),
    (re.compile(rf"\b(?:Bachelor{_APOS}s?\s+degree|Bachelor\s+of\s+(?:Science|Arts|Engineering|Technology|Business))\b", re.I), "Bachelor's Degree"),
    (re.compile(rf"\b(?:Associate{_APOS}s?\s+degree|Associate\s+of\s+(?:Science|Arts))\b", re.I), "Associate's Degree"),
    (re.compile(r"\b(?:High\s+School\s+Diploma|GED)\b", re.I), "High School / GED"),
    # Case-sensitive degree abbreviations: require dotted forms for 2-letter codes so "MS Office", "MS Excel",
    # state "MS", "MA", "ME", "BA", "BE" never become degrees. Bare BS/MS allowed only with explicit degree context.
    (re.compile(r"\b(?:Ph\.?D\.?)\b"), "PhD"),
    (re.compile(r"\b(?:M\.S\.|M\.Sc\.|M\.Tech\.|MBA|M\.E\.|M\.A\.)(?!\w)|\bBS\s*/\s*MS\b|\bMS\s+(?:degree|in\s+[A-Z][a-z]+|or\s+(?:Ph\.?D|higher))\b|\bMS\s*/\s*MA\b|\bMA\s*/\s*MS\b"), "Master's Degree"),
    (re.compile(r"\b(?:B\.S\.|B\.Sc\.|B\.Tech\.|B\.E\.|B\.A\.)(?!\w)|\bBS\s*/\s*MS\b|\bBS\s+(?:degree|in\s+[A-Z][a-z]+|or\s+(?:MS|higher|equivalent))\b|\bBS\s*/\s*BA\b|\bBA\s*/\s*BS\b|\bBA\s+in\s+[A-Z][a-z]+\b"), "Bachelor's Degree"),
    (re.compile(r"\b(?:A\.S\.|A\.A\.)(?!\w)"), "Associate's Degree"),
    (re.compile(r"\b(?:University|College)\s+Degree\b", re.I), "College Degree"),
    (re.compile(r"\bDegree\s+in\s+(?:Computer Science|Data Science|Engineering|Chemical Engineering|Mathematics|Statistics|Physics|Science|Chemistry|Biology|STEM|Business|Finance|Accounting|Economics|Supply Chain|Logistics|Operations|Veterinary|Nursing|Radiologic|Human Resources|Marketing|Law|Information Technology)\b", re.I), "College Degree"),
]

_CANONICAL_EDU_MAP = {
    "phd": "PhD", "ph.d": "PhD", "ph.d.": "PhD", "doctorate": "PhD",
    "master": "Master's Degree", "masters": "Master's Degree", "master's": "Master's Degree", "master's degree": "Master's Degree",
    "bachelor": "Bachelor's Degree", "bachelors": "Bachelor's Degree", "bachelor's": "Bachelor's Degree", "bachelor's degree": "Bachelor's Degree",
    "associate": "Associate's Degree", "associates": "Associate's Degree", "associate's": "Associate's Degree", "associate's degree": "Associate's Degree",
    "high school diploma": "High School / GED", "ged": "High School / GED",
    "advanced degree": "Advanced Degree", "college degree": "College Degree", "university degree": "College Degree",
}


_CERT_PATTERNS = [
    (re.compile(r'\bCPA\b'), 'CPA'),
    (re.compile(r'\bCFA\b'), 'CFA'),
    (re.compile(r'\bPMP\b'), 'PMP'),
    (re.compile(r'\bPRINCE2\b', re.I), 'PRINCE2'),
    (re.compile(r'\b(?:Lean\s+)?Six\s+Sigma\s+(?:Master\s+)?(?:Black|Green|Yellow)\s+Belt\b', re.I), 'Six Sigma'),
    (re.compile(r'\bCSCP\b'), 'CSCP'),
    (re.compile(r'\bCPIM\b'), 'CPIM'),
    (re.compile(r'\bCPSM\b'), 'CPSM'),
    (re.compile(r'\bAPICS\b'), 'APICS'),
    (re.compile(r'\bCISSP\b'), 'CISSP'),
    (re.compile(r'\bCISM\b'), 'CISM'),
    (re.compile(r'\bCISA\b'), 'CISA'),
    (re.compile(r'\bSecurity\+', re.I), 'Security+'),
    (re.compile(r'\bAWS\s+Certified\b', re.I), 'AWS Certified'),
    (re.compile(r'\bCKA\b'), 'CKA'),
    (re.compile(r'\bSHRM[- ]?(?:CP|SCP)\b', re.I), 'SHRM-CP/SCP'),
    (re.compile(r'\b(?:SPHR|PHR)\b'), 'PHR/SPHR'),
    (re.compile(r'\b(?:RN|BSN|MSN)\b'), 'RN/BSN'),
    (re.compile(r'\bPA[- ]C\b'), 'PA-C'),
    (re.compile(r'\bSeries\s+(?:7|63|65|66|24)\b', re.I), 'FINRA Series License'),
    (re.compile(r'\bOSHA\s*(?:10|30)\b', re.I), 'OSHA 10/30'),
    (re.compile(r'\bCDL\s*(?:Class\s*)?[AB]?\b'), 'CDL'),
    (re.compile(r'\bISO\s*(?:9001|13485|14001|27001|45001)\b', re.I), 'ISO Standard'),
    (re.compile(r'\bAS9100\b', re.I), 'AS9100'),
    (re.compile(r'\bPE\s+(?:license|licensed|certification)\b|\bProfessional\s+Engineer\b', re.I), 'PE License'),
    (re.compile(r'\bBar\s+(?:admission|license|member)\b', re.I), 'Bar License'),
    (re.compile(r'\bActive\s+(?:MD|DO)\s+license\b', re.I), 'MD/DO License'),
]


def extract_certifications(text: str) -> list[str]:
    if not text:
        return []
    return [label for pat, label in _CERT_PATTERNS if pat.search(text)]


def extract_travel(text: str) -> str | None:
    if not text:
        return None
    percent = r'(?:100(?:\.0+)?|[1-9]?\d(?:\.\d+)?)\s*%'
    pattern = (rf'\btravel(?:\s+required|\s+requirement|\s+expectation)?[:\s]+'
               rf'(?:up\s+to\s+|approximately\s+|~)?{percent}|'
               rf'(?<![\w.])(?:up\s+to\s+)?{percent}\s+(?:domestic\s+|international\s+)?travel(?:\s+required)?\b')
    match = re.search(pattern, text, re.I)
    return match.group() if match else None


def extract_relocation(text: str) -> bool | None:
    if not text:
        return None
    if re.search(r'\bno\s+relocation\s+(?:assistance|package|support|available|provided|offered)\b|\brelocation\s+(?:assistance\s+)?(?:is\s+)?not\s+(?:available|provided|offered)\b', text, re.I):
        return False
    if re.search(r'\brelocation\s+(?:assistance|package|support|reimbursement|allowance)\s+(?:is\s+)?(?:available|provided|offered|included)\b', text, re.I):
        return True
    return None


def extract_languages(text: str) -> list[str]:
    if not text:
        return []
    langs = ('Spanish', 'French', 'German', 'Mandarin', 'Cantonese', 'Japanese', 'Korean', 'Portuguese', 'Italian', 'Dutch', 'Arabic', 'Hindi', 'Russian', 'Polish', 'Swedish')
    return [
        lang for lang in langs
        if re.search(rf'\b(?:bilingual|fluent|fluency|proficient|proficiency|native|speak(?:ing)?|written\s+and\s+verbal)\b[^.\n]{{0,45}}\b{lang}\b|\b{lang}\s+(?:language|fluency|proficiency|required|preferred|speaker)\b', text, re.I)
    ]


def extract_schedule(text: str) -> str | None:
    if not text:
        return None
    m = re.search(r'\b(?:shift\s*:\s*[^\n.;|]{3,45}|(?:mon(?:day)?\s*[-–to]+\s*fri(?:day)?|first shift|second shift|third shift|night shift|day shift|swing shift|on[- ]call\s+rotation))\b', text, re.I)
    if not m:
        return None
    val = re.split(r'\s+(?:compensation|benefits|pay|salary|location|department|about|summary|responsibilities|qualifications|overview|employment\s+type|job\s+type)\b', m.group(0), maxsplit=1, flags=re.I)[0]
    return val.strip(' ,:&-–—')[:60] or None


def _canonical_edu_label(val: str) -> str:
    low = val.replace('\u2019', "'").strip().lower()
    if low in _CANONICAL_EDU_MAP:
        return _CANONICAL_EDU_MAP[low]
    for pat, label in _EDU_DEGREE_PATTERNS:
        if pat.search(val):
            return label
    return val.strip()


_STUDY_FIELD_REGEX = re.compile(
    r"\b(?:degree\s+(?:in|of)\s+|in\s+|major\s+in\s+|background\s+in\s+)"
    r"((?:Computer Science|Data Science|Artificial Intelligence|Machine Learning|Software Engineering|"
    r"Electrical Engineering|Computer Engineering|Mechanical Engineering|Chemical Engineering|"
    r"Civil Engineering|Biomedical Engineering|Industrial Engineering|Information Technology|"
    r"Information Systems|Cybersecurity|Statistics|Mathematics|Physics|Chemistry|Biology|"
    r"Biochemistry|Materials Science|Robotics|Informatics|Supply Chain|Operations Management|"
    r"Business Administration|Finance|Accounting|Economics|Logistics|Marketing|Communications|"
    r"Human Resources|Psychology|Law|Nursing|Public Health|Veterinary Technology|"
    r"Radiologic Technology|STEM)(?:\s+(?:or|and|related)\s+[\w\s]{1,30})?)\b",
    re.I,
)


_EDU_PLACEHOLDERS = frozenset({
    "", "-", "n/a", "na", "none", "not applicable", "not specified", "other", "unknown", "unspecified",
    "not required", "no requirement", "equivalent experience",
    "expérience équivalente", "gleichwertige erfahrung", "experiencia equivalente",
})


def _extract_study_details(text, existing_edu, basic_q, pref_q):
    """Extract normalized degree list and study/qualification summary from JD text."""
    degrees = []
    for item in (existing_edu or []):
        low_item = str(item).replace('\u2019', "'").strip().lower()
        # Ignore bare "associate" from legacy regex and multilingual non-degree placeholders
        if low_item in ("associate", "associates", "associate's") or low_item in _EDU_PLACEHOLDERS:
            continue
        canon = _canonical_edu_label(str(item))
        if canon and canon.lower() not in _EDU_PLACEHOLDERS and canon not in degrees:
            degrees.append(canon)
    for deg_re, deg_name in _EDU_DEGREE_PATTERNS:
        if deg_re.search(text) and deg_name not in degrees:
            if deg_name == "College Degree" and any(d in degrees for d in ("Bachelor's Degree", "Master's Degree", "PhD", "Associate's Degree", "Advanced Degree")):
                continue
            degrees.append(deg_name)
    degrees = list(dict.fromkeys(degrees))

    study_fields = []
    for sf_m in _STUDY_FIELD_REGEX.finditer(text):
        f_text = sf_m.group(1).strip()
        if f_text and f_text not in study_fields:
            study_fields.append(f_text)

    qual_clause = "\n".join(p for p in (basic_q, pref_q) if p).strip()
    study_summary = ""
    if study_fields:
        study_summary = "Fields of Study: " + "; ".join(study_fields[:3])
    if qual_clause:
        study_summary = (study_summary + " | Qualifications: " + qual_clause[:300]).strip(" |")
    return degrees, (study_summary if study_summary else qual_clause[:350])


def extract_job(raw):
    from .storage import cached_rules
    previous = raw.get('extraction') or {}
    # Preserve the original board fields across extractor-version upgrades.
    # Reconstructing them from already projected flat fields would turn an old
    # derived salary/skill into falsely authoritative board evidence.
    source = previous.get('source_fields') if isinstance(previous.get('source_fields'), dict) else None
    if source is None:
        source = {k: deepcopy(raw[k]) for k in SOURCE_KEYS if k in raw}
    elif raw.get('structured_fields'):
        source = dict(source, structured_fields=deepcopy(raw['structured_fields']))
    description = raw.get('description') or raw.get('content') or raw.get('snippet') or ''
    original = raw.get('description_raw') or description
    # A later detail stage can replace a list summary; do not reuse its old raw text.
    if previous and previous.get('description_sha256') != sha256(description_text(description).encode()).hexdigest():
        original = description
    text = description_text(original)
    title = str(raw.get('job_title') or raw.get('title') or raw.get('jobTitle') or '')
    location = str(raw.get('location') or raw.get('location_str') or raw.get('jobLocation') or '')
    key = sha256(json.dumps([VERSION, text, title, location, source, taxonomy_version(os.getenv('JOB_SKILLS_FILE', ''))], sort_keys=True, default=str).encode()).hexdigest()
    result = cached_rules(key, lambda: _rules(text, title, source, location))
    if previous.get('input_hash') == key and previous.get('model', {}).get('status') == 'completed':
        result = previous
    return project(raw, result, text, original, source, key)
