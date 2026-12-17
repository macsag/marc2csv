"""Convert a UTF-8 MARC export to an Excel workbook."""

import argparse
import csv
from itertools import chain
from pathlib import Path
from tempfile import NamedTemporaryFile

from openpyxl import Workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter


# Column order of the headerless MARC exports, including the later additions.
EXPORT_COLUMNS = (
    'mms_id publication_date publication_country isbn bibliography_nr '
    'language_of_original language_of_intermediate_translation udc other_classification_number '
    'creator creator_without_resp title title_of_original edition publication_place extent '
    'form_of_work audience_characteristics contributor_characteristics genre '
    'cocreator cocreator_without_resp cocreator_only_translator cocreator_only_translator_without_resp '
    'cocreator_without_translator publisher_uniform_name series_personal series_title '
    'is_selected_value field_505 field_490 language_of_publication '
    'field_245 field_260 field_880 publication_country_names language_of_publication_names'
).split()
EXPORT_WIDTHS = {32, 35, len(EXPORT_COLUMNS)}
NUMERIC_COLUMNS = {'publication_date', 'is_selected_value'}
LONG_COLUMNS = {'title', 'title_of_original', 'field_245', 'field_260', 'field_880'}
ID_COLUMNS = {'mms_id', 'isbn', 'bibliography_nr'}


def build_workbook(source: Path) -> Workbook:
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = 'Dane'
    sheet.sheet_view.showGridLines = False
    sheet['B2'] = 'Publikacje dla dzieci i młodzieży'
    sheet['B2'].font = Font(name='Helvetica Neue', size=14, bold=True, color='233B50')
    sheet['B3'] = sheet.title
    sheet['B5'] = 'Liczba rekordów'
    sheet.column_dimensions['A'].width = 2
    sheet.freeze_panes = 'B8'

    text_font = Font(name='Helvetica Neue', size=10)
    header_font = Font(name='Helvetica Neue', size=10, bold=True, color='233B50')
    header_fill = PatternFill('solid', fgColor='F2F2F2')
    middle = Alignment(vertical='center')
    wrapped = Alignment(vertical='center', wrap_text=True)
    sheet['B3'].font = text_font
    sheet['B5'].font = text_font

    with source.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.reader(stream, strict=True)
        first_row = next(reader, None)
        if first_row is None:
            headers, records, first_record = EXPORT_COLUMNS, (), 1
        elif 'mms_id' in first_row:
            headers, records, first_record = first_row, reader, 2
        elif len(first_row) in EXPORT_WIDTHS:
            headers = EXPORT_COLUMNS[:len(first_row)]
            records, first_record = chain((first_row,), reader), 1
        else:
            raise ValueError('Oczekiwano nagłówka z mms_id lub eksportu bez nagłówka z 32, 35 albo 37 kolumnami.')
        if any(not header for header in headers) or len(headers) != len(set(headers)):
            raise ValueError('Nagłówki CSV muszą mieć unikalne, niepuste nazwy.')

        for column, header in enumerate(headers, 2):
            cell = sheet.cell(7, column, header)
            cell.data_type = 's'
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal='center', vertical='center')
            preferred_width = 56 if header in LONG_COLUMNS else 29 if header in ID_COLUMNS else 15
            sheet.column_dimensions[cell.column_letter].width = max(preferred_width, len(header) + 4)

        count = 0
        for record_number, values in enumerate(records, first_record):
            if len(values) != len(headers):
                raise ValueError(f'Rekord CSV {record_number} ma {len(values)} kolumn, oczekiwano {len(headers)}.')
            count += 1
            for column, (header, value) in enumerate(zip(headers, values), 2):
                if not value:
                    continue
                if len(value) > 32767 or ILLEGAL_CHARACTERS_RE.search(value):
                    raise ValueError(f'Rekord CSV {record_number}, kolumna {header!r} zawiera tekst spoza limitów XLSX.')
                cell = sheet.cell(7 + count, column)
                if header in NUMERIC_COLUMNS and value.isascii() and value.isdecimal():
                    cell.value = int(value)
                else:
                    cell.value = value
                    cell.data_type = 's'
                cell.font = text_font
                cell.alignment = wrapped if header in LONG_COLUMNS else middle
                if header in ID_COLUMNS:
                    cell.number_format = '@'

    sheet['C5'] = count
    sheet['C5'].font = text_font
    sheet.auto_filter.ref = f'B7:{get_column_letter(len(headers) + 1)}{7 + count}'
    return workbook


def convert_csv_to_xlsx(source: Path, output: Path):
    if output.suffix.lower() != '.xlsx' or output.resolve() == source.resolve():
        raise ValueError('Podaj osobny plik wynikowy z rozszerzeniem .xlsx.')

    workbook = build_workbook(source)
    with NamedTemporaryFile(dir=output.parent, suffix='.xlsx', delete=False) as stream:
        temporary = Path(stream.name)
    try:
        workbook.save(temporary)
        temporary.replace(output)
    finally:
        workbook.close()
        temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description='Zapisz eksport MARC w UTF-8 jako arkusz XLSX.')
    parser.add_argument('csv', type=Path, help='ścieżka do gotowego eksportu CSV')
    parser.add_argument('-o', '--output', type=Path, help='ścieżka XLSX (domyślnie obok CSV)')
    args = parser.parse_args()
    output = args.output or args.csv.with_suffix('.xlsx')
    try:
        convert_csv_to_xlsx(args.csv, output)
    except (OSError, ValueError, csv.Error) as error:
        parser.error(str(error))
    print(output)


if __name__ == '__main__':
    main()
