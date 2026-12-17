# marc2csv

Eksport danych bibliograficznych z rekordów MARC. Na gałęzi `ik2026-dzieci` eksport dotyczy publikacji dla dzieci i młodzieży.

## Pełny eksport MARC do CSV i XLSX

Przy lokalnym zrzucie umieść plik MARC w katalogu `db`. W `configuration/source_db.yaml` wpisz jego nazwę w `source_db_name` i ustaw `skip_download: true`. Uruchom z katalogu projektu:

```powershell
python -m pip install pymarc requests PyYAML openpyxl
python get_csv_from_marc_db_dump.py --all
```

Wynikiem są `ik2026-dzieci-wszystkie.csv` (UTF-8 z BOM) i `ik2026-dzieci-wszystkie.xlsx`. Oba pliki zawierają wszystkie rekordy spełniające filtry gałęzi, bez limitu top 50 i bez raportu HTML. Ponowne uruchomienie zastępuje oba pliki. Przed eksportem zamknij je w Excelu.

## Konwersja gotowego CSV na XLSX

Potrzebujesz Pythona 3.10 lub nowszego oraz pakietu `openpyxl`. W katalogu projektu uruchom:

```powershell
python -m pip install openpyxl
python csv_to_xlsx.py ik2026-dzieci-wszystkie.csv
```

Wynikiem jest `ik2026-dzieci-wszystkie.xlsx` obok pliku CSV. Aby nadać mu inną nazwę, użyj `--output`:

```powershell
python csv_to_xlsx.py ik2026-dzieci-wszystkie.csv --output publikacje-dla-dzieci.xlsx
```

Skrypt przyjmuje eksport CSV rozdzielany przecinkami, zapisany w UTF-8 z BOM lub bez. Odczytuje nagłówki albo stosuje kolejność kolumn ze starszych eksportów bez nagłówka. Przenosi wszystkie wiersze z CSV i zapisuje MMS ID oraz ISBN jako tekst, zachowując wszystkie cyfry.

Jeśli plik XLSX o podanej nazwie już istnieje, skrypt zastąpi go po pomyślnym zapisie. Przed ponowną konwersją zamknij plik wynikowy w Excelu.
