"""Build the offline report from the UTF-8 ranking TXT and MARC export CSV."""

import argparse
import csv
import re
import unicodedata
from collections import Counter, defaultdict
from dataclasses import dataclass
from html import escape
from pathlib import Path


TEMPLATE = Path(__file__).with_name('report_template.html')
DEFAULT_OUTPUT = Path('raport-top-50-tlumaczenia.html')
CSV_COLUMN_COUNTS = (32, 35, 37)
NON_TARGET_LANGUAGE_CODES = {'pol', 'und', 'mul', 'mis', 'zxx'}
POLISH_ALPHABET = 'aąbcćdeęfghijklłmnńoópqrsśtuvwxyzźż'
POLISH_ORDER = {letter: index for index, letter in enumerate(POLISH_ALPHABET)}

# Fixed labels keep the output independent of the installed locale and ICU version.
LANGUAGE_NAMES = {
    'alb': 'albański',
    'ara': 'arabski',
    'arm': 'ormiański',
    'ave': 'awestyjski',
    'aze': 'azerbejdżański',
    'bel': 'białoruski',
    'bos': 'bośniacki',
    'bul': 'bułgarski',
    'cat': 'kataloński',
    'chi': 'chiński',
    'cze': 'czeski',
    'dan': 'duński',
    'dut': 'niderlandzki',
    'eng': 'angielski',
    'epo': 'esperanto',
    'est': 'estoński',
    'fao': 'farerski',
    'fin': 'fiński',
    'fre': 'francuski',
    'geo': 'gruziński',
    'ger': 'niemiecki',
    'gre': 'grecki',
    'heb': 'hebrajski',
    'hrv': 'chorwacki',
    'hun': 'węgierski',
    'ice': 'islandzki',
    'ita': 'włoski',
    'jpn': 'japoński',
    'kor': 'koreański',
    'lav': 'łotewski',
    'lit': 'litewski',
    'mac': 'macedoński',
    'mlt': 'maltański',
    'mon': 'mongolski',
    'nah': 'języki nahuatl',
    'nds': 'dolnoniemiecki',
    'nno': 'norweski (nynorsk)',
    'nob': 'norweski (bokmål)',
    'per': 'perski',
    'por': 'portugalski',
    'rum': 'rumuński',
    'rus': 'rosyjski',
    'sco': 'scots',
    'sin': 'syngaleski',
    'slo': 'słowacki',
    'slv': 'słoweński',
    'spa': 'hiszpański',
    'srp': 'serbski',
    'swe': 'szwedzki',
    'tel': 'telugu',
    'tha': 'tajski',
    'tur': 'turecki',
    'ukr': 'ukraiński',
    'vie': 'wietnamski',
    'yid': 'jidysz',
}
LANGUAGE_CODE_ALIASES = {
    'ces': 'cze', 'deu': 'ger', 'ell': 'gre', 'fas': 'per', 'fra': 'fre',
    'hye': 'arm', 'isl': 'ice', 'kat': 'geo', 'mkd': 'mac', 'nld': 'dut',
    'ron': 'rum', 'scr': 'hrv', 'scc': 'srp', 'slk': 'slo', 'sqi': 'alb', 'zho': 'chi',
}


@dataclass(frozen=True)
class Publication:
    mms_id: str
    year: int
    authors: frozenset[str]
    title: str
    original: str
    languages: frozenset[str]


def load_ranking(path):
    ranking = {}
    for number, line in enumerate(path.read_text(encoding='utf-8-sig').splitlines(), 1):
        author, separator, count = line.partition('\t')
        if not separator or not author.strip() or not re.fullmatch(r'[1-9][0-9]*', count):
            raise ValueError(f'{path}, wiersz {number}: oczekiwano nazwy autora, tabulatora i dodatniej liczby.')
        if author in ranking:
            raise ValueError(f'{path}, wiersz {number}: powtórzony autor {author!r}.')
        ranking[author] = int(count)
    if len(ranking) > 50:
        raise ValueError(f'{path}: lista zawiera ponad 50 autorów.')
    return ranking


def load_publications(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        for index, row in enumerate(csv.reader(stream, strict=True), 1):
            if len(row) not in CSV_COLUMN_COUNTS:
                raise ValueError(f'{path}, rekord {index}: oczekiwano 32, 35 lub 37 kolumn CSV.')
            mms_id, year, authors, title, original, languages = row[0], row[1], row[10], row[11], row[12], row[31]
            target_codes = frozenset(
                code.lower() for code in languages.split('|')
                if re.fullmatch(r'[a-zA-Z]{3}', code) and code.lower() not in NON_TARGET_LANGUAGE_CODES
            )
            if not year.isascii() or not year.isdecimal() or not target_codes:
                raise ValueError(f'{path}, rekord {index}: brakuje roku lub języka obcego wydania.')
            yield Publication(
                mms_id=mms_id,
                year=int(year),
                authors=frozenset(name.strip().rstrip('.').strip() for name in authors.split('|')) - {''},
                title=title,
                original=original,
                languages=target_codes,
            )


def polish_sort_key(value):
    normalized = unicodedata.normalize('NFC', value.casefold())
    weights = tuple(
        (1, POLISH_ORDER[char]) if char in POLISH_ORDER else (2 if char.isalpha() else 0, ord(char))
        for char in normalized
    )
    return weights, value


def language_name(code):
    return LANGUAGE_NAMES.get(LANGUAGE_CODE_ALIASES.get(code, code), code)


def count_label(number):
    return f'{number:,}'.replace(',', '\u202f')


def plural(number, singular, few, many):
    if number == 1:
        return singular
    if number % 10 in (2, 3, 4) and number % 100 not in (12, 13, 14):
        return few
    return many


def chart_row(label, count, highest):
    width = count / highest * 100
    return (
        f'<li><span>{escape(label)}</span>'
        f'<span class="track" aria-hidden="true"><i style="width:{width:.3f}%"></i></span>'
        f'<strong>{count_label(count)}</strong></li>'
    )


def remaining_chart_rows(rows, visible_count, label, *, numbered=False):
    remaining = rows[visible_count:]
    if not remaining:
        return ''
    start = f' start="{visible_count + 1}"' if numbered else ''
    return (
        f'<details class="chart-rest"><summary>{label} ({len(remaining)})</summary>'
        f'<ol class="chart"{start}>{"".join(remaining)}</ol></details>'
    )


def author_chart(title, values, show_more):
    if not values:
        return f'<section class="author-chart"><h3>{title}</h3><p>brak tytułów oryginałów w danych</p></section>'
    rows = [chart_row(label, count, values[0][1]) for label, count in values]
    content = f'<ol class="chart" aria-label="{title} według liczby rekordów">{"".join(rows[:6])}</ol>'
    content += remaining_chart_rows(rows, 6, show_more, numbered=True)
    return f'<section class="author-chart"><h3>{title}</h3>{content}</section>'


def order_languages(totals):
    return sorted(totals, key=lambda code: (-totals[code], language_name(code), code))


def publication_row(publication):
    title = escape(publication.title or 'tytuł niedostępny')
    original = ''
    if publication.original and publication.original != publication.title:
        original = f'<span class="original">oryg. {escape(publication.original)}</span>'
    codes = ' '.join(sorted(publication.languages))
    labels = ', '.join(sorted(language_name(code) for code in publication.languages))
    lookup_title = escape(f'{publication.title} {publication.original}', quote=True)
    mms_id = escape(publication.mms_id, quote=True)
    return f"""
            <tr data-codes="{codes}" data-title="{lookup_title}" data-mms-id="{mms_id}">
              <td><cite>{title}</cite>{original}</td>
              <td>{escape(labels)}</td>
              <td>{publication.year}</td>
            </tr>"""


def author_section(place, author, publications):
    languages = Counter(code for publication in publications for code in publication.languages)
    language_chart = author_chart(
        'języki wydań',
        [(language_name(code), languages[code]) for code in order_languages(languages)],
        'pozostałe języki',
    )
    originals = Counter(item.original for item in publications if item.original)
    original_chart = author_chart(
        'tytuły oryginałów',
        sorted(originals.items(), key=lambda item: (-item[1], item[0].casefold(), item[0])),
        'pozostałe tytuły',
    )
    ordered_publications = sorted(
        publications,
        key=lambda item: (
            -item.year, item.title.casefold(), item.mms_id,
            item.title, item.original, tuple(sorted(item.languages)),
        ),
    )
    items = ''.join(publication_row(publication) for publication in ordered_publications)
    count = len(publications)
    languages_label = plural(len(languages), 'język', 'języki', 'języków')
    records_label = plural(count, 'rekord', 'rekordy', 'rekordów')
    return f"""
      <details class="author" data-name="{escape(author, quote=True)}">
        <summary>
          <span class="rank">{place:02}</span>
          <span class="name">{escape(author)}</span>
          <span class="spread">{count_label(len(languages))}<span class="mobile-label"> {languages_label}</span></span>
          <span class="number">{count_label(count)}<span class="mobile-label"> {records_label}</span></span>
        </summary>
        <div class="author-body">
          <div class="author-charts" aria-label="wszystkie rekordy autora">
            {language_chart}
            {original_chart}
          </div>
          <div class="table-wrap">
            <table aria-label="wydania w rankingu — {escape(author, quote=True)}">
              <thead><tr><th scope="col">tytuł wydania</th><th scope="col">języki obce</th><th scope="col">rok</th></tr></thead>
              <tbody>{items}</tbody>
            </table>
          </div>
        </div>
      </details>"""


def lead_summary(author, count):
    name = re.sub(r'\s+\([^()]*\)$', '', author)
    surname, separator, given_names = name.partition(', ')
    if separator:
        name = f'{given_names} {surname}'
    label = plural(count, 'rekord', 'rekordy', 'rekordów')
    return (
        f'<aside><p>Ranking autorów otwiera <strong>{escape(name)}</strong> '
        f'z wynikiem <strong>{count_label(count)} {label}</strong>.</p></aside>'
    )


def generate_report(ranking, publications):
    by_author = defaultdict(list)
    totals = Counter()
    years = set()
    for publication in publications:
        ranked_authors = publication.authors & ranking.keys()
        if not ranked_authors:
            raise ValueError(f'Rekord {publication.mms_id!r} z CSV nie zawiera autora z TXT.')
        totals.update(publication.languages)
        years.add(publication.year)
        for author in ranked_authors:
            by_author[author].append(publication)
    for author, expected in ranking.items():
        actual = len(by_author[author])
        if actual != expected:
            raise ValueError(f'Niezgodna liczba rekordów autora {author!r}: TXT {expected}, CSV {actual}.')

    ordered_authors = sorted(ranking, key=lambda name: (-ranking[name], polish_sort_key(name)))
    authors_html = ''.join(
        author_section(place, author, by_author[author])
        for place, author in enumerate(ordered_authors, 1)
    )
    heading = 'publikacje dla dzieci i młodzieży'
    leader = ''
    if ordered_authors:
        first_year, last_year = min(years), max(years)
        scope = str(first_year) if first_year == last_year else f'{first_year}–{last_year}'
        heading += f' · {scope}'
        leader = lead_summary(ordered_authors[0], ranking[ordered_authors[0]])

    highest_language_count = max(totals.values(), default=0)
    chart = [chart_row(language_name(code), totals[code], highest_language_count)
             for code in order_languages(totals)]
    options = ''.join(
        f'<option value="{code}">{escape(language_name(code))}</option>'
        for code in sorted(totals, key=lambda code: (language_name(code), code))
    )
    slots = {
        'SCOPE': heading,
        'AUTHOR_COUNT': count_label(len(ranking)),
        'RECORD_COUNT': count_label(len(publications)),
        'LANG_COUNT': count_label(len(totals)),
        'LEAD_SUMMARY': leader,
        'CHART': ''.join(chart[:10]) or '<li><span>brak danych</span></li>',
        'CHART_REST': remaining_chart_rows(chart, 10, 'pozostałe języki'),
        'OPTIONS': options,
        'AUTHORS': authors_html or '<p>brak autorów w rankingu</p>',
    }
    template = TEMPLATE.read_text(encoding='utf-8')
    return re.sub(r'@@([A-Z_]+)@@', lambda match: slots[match[1]], template)


def write_report(ranking_path: Path, records_path: Path, output_path: Path = DEFAULT_OUTPUT):
    if output_path.resolve() in (ranking_path.resolve(), records_path.resolve(), TEMPLATE.resolve()):
        raise ValueError('Plik wyjściowy musi być osobnym plikiem.')
    ranking = load_ranking(ranking_path)
    publications = list(load_publications(records_path))
    html = generate_report(ranking, publications)
    output_path.write_bytes(html.encode('utf-8'))


def main():
    parser = argparse.ArgumentParser(description='Utwórz samodzielny raport HTML z rankingu i eksportu MARC.')
    parser.add_argument('ranking', type=Path, help='plik TXT w UTF-8, autor i licznik rozdzielone tabulatorem')
    parser.add_argument('records', type=Path, help='plik CSV bez nagłówka z get_csv_from_marc_db_dump.py')
    parser.add_argument('-o', '--output', type=Path, default=DEFAULT_OUTPUT, help=f'plik wyjściowy ({DEFAULT_OUTPUT})')
    args = parser.parse_args()
    try:
        write_report(args.ranking, args.records, args.output)
    except (OSError, ValueError, csv.Error) as error:
        parser.error(str(error))
    print(args.output)


if __name__ == '__main__':
    main()
