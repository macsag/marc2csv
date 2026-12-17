# marc2csv

Eksport danych bibliograficznych z rekordów MARC. Na gałęzi `ik2026-dzieci` eksport dotyczy publikacji dla dzieci i młodzieży.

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
