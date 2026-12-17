import argparse
import logging
import sys
import csv
import json
from collections import Counter
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

from pymarc import MARCReader
from pymarc.exceptions import FatalReaderError

from commons.configuration_loader import load_config
from commons.downloaders.db_dump_downloader import get_raw_db
from generate_html_report import write_report

import commons.marc_handling.attributes_extractors as attr_extr

marc_reader_logger = logging.getLogger('marc_reader')


PROGRESS_UPDATE_STEP = 10000
TOP_AUTHORS_LIMIT = 50
CSV_OUTPUT_PATH = Path('top_50_translated_2026_12_08.csv')
FULL_CSV_OUTPUT_PATH = Path('ik2026-dzieci-wszystkie.csv')
RANKING_OUTPUT_PATH = Path('top_50_authors_2026_12_08.txt')
NON_TARGET_LANGUAGE_CODES = {'pol', 'und', 'mul', 'mis', 'zxx'}

TARGET_AUDIENCES = {'dzieci', 'młodzież', '0-5 lat', '6-8 lat', '9-13 lat', '14-17 lat'}

# Słowniki managera z db/omnis/a13-initial-migration.xml w common-utils 1.0.39-SNAPSHOT.
PUBLICATION_CODE_NAMES = json.loads(
    (Path(__file__).with_name('configuration') / 'marc_publication_codes.json').read_text(encoding='utf-8')
)


class MARC2csvDataModel(object):
    def __init__(self,
                 mms_id,
                 publication_date,
                 publication_country,
                 isbn,
                 bibliography_nr,
                 language_of_original,
                 language_of_intermediate_translation,
                 udc,
                 other_classification_number,
                 creator,
                 creator_without_resp,
                 title,
                 title_of_original,
                 edition,
                 publication_place,
                 extent,
                 form_of_work,
                 audience_characteristics,
                 contributor_characteristics,
                 genre,
                 cocreator,
                 cocreator_without_resp,
                 cocreator_only_translator,
                 cocreator_only_translator_without_resp,
                 cocreator_without_translator, publisher_uniform_name, series_personal,
                 series_title, is_selected_value, field_505, field_490, language_of_publication=None,
                 field_245=None, field_260=None, field_880=None,
                 publication_country_names=None, language_of_publication_names=None):
        self.data = {'mms_id': mms_id,
                     'publication_date': publication_date,
                     'publication_country': publication_country,
                     'isbn': isbn,
                     'bibliography_nr': bibliography_nr,
                     'language_of_original': language_of_original,
                     'language_of_intermediate_translation': language_of_intermediate_translation,
                     'udc': udc,
                     'other_classification_number': other_classification_number,
                     'creator': creator,
                     'creator_without_resp': creator_without_resp,
                     'title': title,
                     'title_of_original': title_of_original,
                     'edition': edition,
                     'publication_place': publication_place,
                     'extent': extent,
                     'form_of_work': form_of_work,
                     'audience_characteristics': audience_characteristics,
                     'contributor_characteristics': contributor_characteristics,
                     'genre': genre,
                     'cocreator': cocreator,
                     'cocreator_without_resp': cocreator_without_resp,
                     'cocreator_only_translator': cocreator_only_translator,
                     'cocreator_only_translator_without_resp': cocreator_only_translator_without_resp,
                     'cocreator_without_translator': cocreator_without_translator,
                     'publisher_uniform_name': publisher_uniform_name,
                     'series_personal': series_personal,
                     'series_title': series_title,
                     'is_selected_value': is_selected_value,
                     'field_505': field_505,
                     'field_490': field_490,
                     'language_of_publication': language_of_publication,
                     'field_245': field_245,
                     'field_260': field_260,
                     'field_880': field_880,
                     'publication_country_names': publication_country_names,
                     'language_of_publication_names': language_of_publication_names}

    def as_sanitized_for_csv_dict(self) -> dict[str, str]:
        sanitized_for_csv_dict = {}
        for key, value in self.data.items():
            if value and type(value) is list:
                sanitized_for_csv_dict[key] = '|'.join(value)
            if value and (type(value) is str or type(value) is int):
                sanitized_for_csv_dict[key] = value
            if not value:
                sanitized_for_csv_dict[key] = ''

        return sanitized_for_csv_dict


def is_selected(pymarc_rcd) -> int:
    language_of_original = attr_extr.get_language_of_original(pymarc_rcd, fallback_to_008=False)
    if not any(code.lower() == 'pol' for code in language_of_original):
        return 0

    publication_date = attr_extr.get_publication_dates(pymarc_rcd)
    if type(publication_date) is not int or not 2022 <= publication_date < 9999:
        return 0

    if not any(
        audience.strip().casefold() in TARGET_AUDIENCES
        for field in pymarc_rcd.get_fields('385')
        for audience in field.get_subfields('a')
    ):
        return 0

    return int(any(
        is_target_language(code) for code in attr_extr.get_language_of_publication(pymarc_rcd)
    ))


def is_target_language(code: str) -> bool:
    return len(code) == 3 and code.isascii() and code.isalpha() and code.lower() not in NON_TARGET_LANGUAGE_CODES


def publication_names(codes, names):
    return [names.get(code.strip().lower(), code) for code in codes]


def extract_to_csv(pymarc_rcd, is_selected_value):
    mms_id = attr_extr.get_values_by_field(pymarc_rcd, '009')[0]
    publication_date = attr_extr.get_publication_dates(pymarc_rcd)
    publication_country = attr_extr.get_country_of_publication(pymarc_rcd)
    language_of_publication = attr_extr.get_language_of_publication(pymarc_rcd)
    isbn = attr_extr.get_values_by_field_and_subfield(pymarc_rcd, ('020', ['a']))
    bibliography_nr = attr_extr.get_values_by_field_and_subfield(pymarc_rcd, ('015', ['a']))
    language_of_original = attr_extr.get_language_of_original(pymarc_rcd)
    language_of_intermediate_translation = attr_extr.get_values_by_field_and_subfield(pymarc_rcd, ('041', ['k']))
    udc = attr_extr.get_values_by_field_and_subfield(pymarc_rcd, ('080', ['a']))
    other_classification_number = attr_extr.get_values_by_field_and_subfield(pymarc_rcd, ('084', ['a']))
    creator= attr_extr.get_creator(pymarc_rcd)
    creator_without_resp = [cr.split(' [')[0] for cr in creator]
    title = attr_extr.get_values_by_field_and_subfield(pymarc_rcd,
                                                       ('245', ['a', 'b', 'n', 'p']))[0].rstrip('/;:=,.').strip()
    title_of_original = attr_extr.get_title_of_original(pymarc_rcd)
    edition = attr_extr.get_values_by_field_and_subfield(pymarc_rcd,
                                                         ('250', ['a']))[0].rstrip('/').strip() if attr_extr.get_values_by_field_and_subfield(pymarc_rcd, ('250', ['a'])) else ''
    publication_place = attr_extr.get_values_by_field_and_subfield(pymarc_rcd,
                                                                   ('260', ['a']))[0].strip().rstrip(':').strip().replace('[etc.]', '').replace('[', '').replace(']', '').replace(' : ', ' ; ').split(' ; ') if attr_extr.get_values_by_field_and_subfield(pymarc_rcd, ('260', ['a'])) else ''
    extent = attr_extr.get_values_by_field_and_subfield(pymarc_rcd,
                                                        ('300', ['a']))[0].rstrip(':;').strip() if attr_extr.get_values_by_field_and_subfield(pymarc_rcd, ('300', ['a'])) else ''
    form_of_work = attr_extr.get_values_by_field_and_subfield(pymarc_rcd,
                                                              ('380', ['a']))
    audience_characteristics = attr_extr.get_audience_characteristics(pymarc_rcd)
    contributor_characteristics = attr_extr.get_values_by_field_and_subfield(pymarc_rcd,
                                                                             ('386', ['a']))
    genre = attr_extr.get_values_by_field_and_subfield(pymarc_rcd,
                                                       ('655', ['a']))
    cocreator = attr_extr.get_cocreator(pymarc_rcd)
    cocreator_without_resp = [cr.split(' [')[0] for cr in cocreator]
    cocreator_only_translator = [translator for translator in cocreator if '[Tł' in translator]
    cocreator_only_translator_without_resp = [cr.split(' [')[0] for cr in cocreator_only_translator]
    cocreator_without_translator = [ccr for ccr in cocreator if '[Tł' not in ccr]
    publisher_uniform_name = attr_extr.get_publisher_uniform_name(pymarc_rcd)
    series_personal = attr_extr.get_values_by_field_and_subfield(pymarc_rcd,
                                                                 ('800', ['a', 't', 'v']))
    series_title = attr_extr.get_values_by_field_and_subfield(pymarc_rcd,
                                                              ('830', ['a', 'x', 'v']))

    field_505 = attr_extr.get_values_by_field(pymarc_rcd, '505')
    field_490 = attr_extr.get_values_by_field(pymarc_rcd, '490')
    field_245 = [str(field).removeprefix('=') for field in pymarc_rcd.get_fields('245')]
    field_260 = [str(field).removeprefix('=') for field in pymarc_rcd.get_fields('260')]
    field_880 = [
        str(field).removeprefix('=')
        for field in pymarc_rcd.get_fields('880')
        if any(link.startswith('245-') for link in field.get_subfields('6'))
    ]

    return MARC2csvDataModel(mms_id=mms_id,
                             publication_date=publication_date,
                             publication_country=publication_country,
                             isbn=isbn,
                             bibliography_nr=bibliography_nr,
                             language_of_original=language_of_original,
                             language_of_intermediate_translation=language_of_intermediate_translation,
                             udc=udc,
                             other_classification_number=other_classification_number,
                             creator=creator,
                             creator_without_resp=creator_without_resp,
                             title=title,
                             title_of_original=title_of_original,
                             edition=edition,
                             publication_place=publication_place,
                             extent=extent,
                             form_of_work=form_of_work,
                             audience_characteristics=audience_characteristics,
                             contributor_characteristics=contributor_characteristics,
                             genre=genre,
                             cocreator=cocreator,
                             cocreator_without_resp=cocreator_without_resp,
                             cocreator_only_translator=cocreator_only_translator,
                             cocreator_only_translator_without_resp=cocreator_only_translator_without_resp,
                             cocreator_without_translator=cocreator_without_translator,
                             publisher_uniform_name=publisher_uniform_name,
                             series_personal=series_personal,
                             series_title=series_title,
                             is_selected_value=is_selected_value,
                             field_505=field_505,
                             field_490=field_490,
                             language_of_publication=language_of_publication,
                             field_245=field_245,
                             field_260=field_260,
                             field_880=field_880,
                             publication_country_names=publication_names(
                                 publication_country, PUBLICATION_CODE_NAMES['countries']),
                             language_of_publication_names=publication_names(
                                 language_of_publication, PUBLICATION_CODE_NAMES['languages']))


def select_and_extract_records_to_csv(path_to_raw_db):
    with open(path_to_raw_db, 'rb') as fp:
        rdr = MARCReader(fp, to_unicode=True, force_utf8=True, utf8_handling='ignore', permissive=True)

        counter = 0
        for rcd in rdr:
            if counter % PROGRESS_UPDATE_STEP == 0:
                marc_reader_logger.info(f'Processed {counter} records.')
            counter += 1

            if rcd is None:
                error = rdr.current_exception
                if isinstance(error, FatalReaderError):
                    raise RuntimeError(f'MARC reader stopped at record {counter}: {error}') from error
                marc_reader_logger.error('Could not read MARC record %s: %s', counter, error)
                continue

            try:
                is_selected_value = is_selected(rcd)
                if is_selected_value in (1, 2, 3):
                    yield extract_to_csv(rcd, is_selected_value)
            except Exception as exc:
                record_ids = attr_extr.get_values_by_field(rcd, '001') + attr_extr.get_values_by_field(rcd, '009')
                marc_reader_logger.error('Could not process MARC record %s (%s): %s', counter, ', '.join(record_ids), exc)


def dump_to_csv(records):
    with CSV_OUTPUT_PATH.open('w', newline='', encoding='utf-8') as fp:
        csv_writer = csv.writer(fp, delimiter=',', quoting=csv.QUOTE_ALL)
        for record in records:
            csv_writer.writerow(record.as_sanitized_for_csv_dict().values())


def export_all_records(records):
    from csv_to_xlsx import EXPORT_COLUMNS, convert_csv_to_xlsx

    csv_path = FULL_CSV_OUTPUT_PATH
    xlsx_path = csv_path.with_suffix('.xlsx')
    with TemporaryDirectory(dir=csv_path.parent) as temp_dir:
        staged_csv = Path(temp_dir) / csv_path.name
        staged_xlsx = Path(temp_dir) / xlsx_path.name
        count = 0
        with staged_csv.open('w', encoding='utf-8-sig', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=EXPORT_COLUMNS, quoting=csv.QUOTE_ALL)
            writer.writeheader()
            for record in records:
                writer.writerow(record.as_sanitized_for_csv_dict())
                count += 1

        convert_csv_to_xlsx(staged_csv, staged_xlsx)
        previous_csv = Path(temp_dir) / 'previous.csv'
        if csv_path.exists():
            copyfile(csv_path, previous_csv)
        staged_csv.replace(csv_path)
        try:
            staged_xlsx.replace(xlsx_path)
        except OSError:
            if previous_csv.exists():
                previous_csv.replace(csv_path)
            else:
                csv_path.unlink()
            raise

    marc_reader_logger.info('Zapisano %s rekordów do %s i %s.', count, csv_path, xlsx_path)


def main(db_config, *, export_all=False):
    # get path to db (and download it, if needed)
    path_to_raw_db = get_raw_db(db_config.get('source_db_name'), db_config.get('skip_download'))
    records = select_and_extract_records_to_csv(path_to_raw_db)
    if export_all:
        export_all_records(records)
        return

    records_buffer = []
    author_counts = Counter()
    for record in records:
        if record:
            authors = {author.strip().rstrip('.').strip() for author in record.data['creator_without_resp']}
            authors.discard('')
            author_counts.update(authors)
            records_buffer.append((record, authors))

    ranked_authors = sorted(author_counts, key=lambda author: (-author_counts[author], author))
    top_ranked_authors = ranked_authors[:TOP_AUTHORS_LIMIT]
    with RANKING_OUTPUT_PATH.open('w', encoding='utf-8') as fp:
        for author in top_ranked_authors:
            ranking_line = f'{author}\t{author_counts[author]}'
            print(ranking_line, file=fp)
            print(ranking_line)

    top_authors = set(top_ranked_authors)
    dump_to_csv(record for record, authors in records_buffer if authors & top_authors)
    write_report(RANKING_OUTPUT_PATH, CSV_OUTPUT_PATH)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Wyeksportuj publikacje dla dzieci i młodzieży z MARC.')
    parser.add_argument('--all', action='store_true', help='zapisz wszystkie pasujące rekordy do CSV i XLSX')
    args = parser.parse_args()

    # set up logging
    formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')

    fhandler = logging.FileHandler(f'root.log', encoding='utf-8')
    strhandler = logging.StreamHandler(sys.stdout)
    fhandler.setFormatter(formatter)
    strhandler.setFormatter(formatter)

    fhandler_2 = logging.FileHandler(f'errors.log', encoding='utf-8')
    fhandler_2.setFormatter(formatter)
    fhandler_2.setLevel(level=logging.ERROR)

    logging.root.addHandler(strhandler)
    logging.root.addHandler(fhandler)
    logging.root.setLevel(level=logging.INFO)

    marc_reader_logger.addHandler(fhandler_2)
    attr_extr.atrributes_extractors_logger.addHandler(fhandler_2)

    # parse configs
    db_config_parsed = load_config('source_db.yaml')

    # run
    main(db_config_parsed, export_all=args.all)
