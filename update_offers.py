"""
Tworzy i aktualizuje bazę ofert z Otodom przy możliwie małej liczbie zapytań.

1. Przechodzi listę wyników (72 oferty na zapytanie) i zbiera z niej cenę, metraż itd.
2. Porównuje oferty z bazą: dopisuje nowe, odświeża ceny znanych.
3. Stronę szczegółów pobiera tylko dla ofert, których szczegółów jeszcze nie ma.

Baza to jeden plik na miejsce: oferty_<miejsce>.csv. Jeśli go nie ma, powstaje przy
pierwszym uruchomieniu. Skrypt można uruchamiać dowolnie często i przerywać: następne
uruchomienie uzupełni to, czego brakuje. Zmiany cen są dopisywane do
historia_cen_<miejsce>.csv. Oferty, które zniknęły z serwisu, zostają w bazie;
odróżnia je kolumna "ostatnio widziana".

Strony pobiera kilka wątków. Limit zapytań i zatrzymanie po odmowie dostępu są wspólne
dla wszystkich. Opcjonalna --pauza spowalnia pobieranie niezależnie od liczby wątków.

Przykłady:
    python update_offers.py
    python update_offers.py "Kraków" --limit 800
    python update_offers.py "https://www.otodom.pl/pl/wyniki/sprzedaz/mieszkanie/..."

W notatniku:
    from update_offers import update_offers
    df = update_offers("Kraków", workers=2)
"""

import argparse
import json
import os
import random
import re
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
from pathlib import Path

import pandas as pd
import requests
from tqdm import tqdm

from get_offers import build_search

OFFER_URL = "https://www.otodom.pl/pl/oferta/"
PAGE_SIZE = 72
SAVE_EVERY = 100
MAX_EMPTY_DETAILS = 10  # tyle ofert z rzędu bez danych oznacza zmianę strony, nie przypadek

HISTORY_COLUMNS = ["id", "link", "data", "Cena"]

COLUMNS = [
    "link", "Tytuł oferty", "Cena", "Powierzchnia", "cena za metr",
    "Liczba pokoi", "Rynek", "Piętro", "liczba pięter w budynku",
    "Rodzaj zabudowy", "Rok budowy", "Typ ogłoszeniodawcy",
    "Certyfikat energetyczny", "Materiał budynku", "Okna", "Ogrzewanie",
    "Stan wykończenia", "Czynsz", "Forma własności", "Dostępne od",
    "Opis", "lat", "lon",
    "dzielnica", "data dodania", "ostatnio widziana", "szczegóły pobrane",
]

NUMERIC_COLUMNS = [
    "Cena", "Powierzchnia", "cena za metr", "Liczba pokoi", "Piętro",
    "liczba pięter w budynku", "Rok budowy", "Czynsz", "lat", "lon",
]

# Pola, które lista odświeża także dla znanych ofert.
REFRESHED_COLUMNS = ["Czynsz", "Piętro", "dzielnica", "data dodania"]

NUMBER_WORDS = {
    "ONE": 1, "TWO": 2, "THREE": 3, "FOUR": 4, "FIVE": 5,
    "SIX": 6, "SEVEN": 7, "EIGHT": 8, "NINE": 9, "TEN": 10,
}

# Piętra powyżej 10. zapisujemy jako 11, tak jak w starszych plikach.
FLOOR_WORDS = {
    "GROUND": 0, "FIRST": 1, "SECOND": 2, "THIRD": 3, "FOURTH": 4, "FIFTH": 5,
    "SIXTH": 6, "SEVENTH": 7, "EIGHTH": 8, "NINTH": 9, "TENTH": 10, "ABOVE_TENTH": 11,
}

DETAIL_COLUMNS = {
    "price": "Cena",
    "price_per_m": "cena za metr",
    "rent": "Czynsz",
    "m": "Powierzchnia",
    "rooms_num": "Liczba pokoi",
    "market": "Rynek",
    "building_floors_num": "liczba pięter w budynku",
    "building_type": "Rodzaj zabudowy",
    "build_year": "Rok budowy",
    "energy_certificate": "Certyfikat energetyczny",
    "building_material": "Materiał budynku",
    "windows_type": "Okna",
    "heating": "Ogrzewanie",
    "construction_status": "Stan wykończenia",
    "building_ownership": "Forma własności",
    "free_from": "Dostępne od",
}


NEXT_DATA = re.compile(rb'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', re.DOTALL)


class StopScraping(Exception):
    """Dalsze pobieranie nie ma sensu: blokada, limit zapytań albo zmiana strony."""


class Client:
    """Klient wspólny dla wszystkich wątków: jeden limit, jedno tempo i jeden sygnał stopu."""

    def __init__(self, limit: int, pause: float, workers: int):
        self.limit = limit
        self.pause = pause
        self.workers = workers
        self.used = 0
        self.stop_reason: str | None = None
        self._next_start = 0.0
        self._lock = threading.Lock()
        self._local = threading.local()  # requests.Session nie jest bezpieczna między wątkami

    def stop(self, reason: str) -> None:
        with self._lock:
            self.stop_reason = self.stop_reason or reason

    def _check_stop(self) -> None:
        if self.stop_reason:
            raise StopScraping(self.stop_reason)

    def _wait_for_turn(self) -> None:
        """Rezerwuje termin startu, żeby zapytania wszystkich wątków szły w równych odstępach."""
        with self._lock:
            self._check_stop()
            start = max(time.monotonic(), self._next_start)
            self._next_start = start + self.pause * random.uniform(1, 1.5)
        time.sleep(max(0.0, start - time.monotonic()))

        with self._lock:
            self._check_stop()  # w czasie czekania inny wątek mógł dostać 403
            if self.used >= self.limit:
                self.stop_reason = f"wykorzystano limit {self.limit} zapytań"
                self._check_stop()
            self.used += 1

    def get_page_props(self, url: str, params: dict | None = None) -> dict | None:
        """Zwraca pageProps strony albo None, jeśli tej jednej strony nie da się pobrać."""
        if not hasattr(self._local, "session"):
            self._local.session = requests.Session()

        for attempt in range(3):
            if attempt:
                time.sleep(2 * attempt)
            self._wait_for_turn()
            try:
                r = self._local.session.get(url, params=params, timeout=30)
            except requests.exceptions.RequestException:
                continue
            if r.status_code in (403, 429):
                self.stop(f"Otodom odmówił dostępu (HTTP {r.status_code}); spróbuj za ok. 10 minut")
                self._check_stop()
            if r.status_code >= 500:
                continue
            if r.status_code != 200:  # np. 410: oferta właśnie zniknęła
                return None

            match = NEXT_DATA.search(r.content)
            try:
                return json.loads(match.group(1)).get("props", {}).get("pageProps", {}) if match else None
            except ValueError:  # ucięta lub uszkodzona strona
                return None
        return None

    def map(self, function: Callable, keys: list) -> Iterator[tuple]:
        """
        Wykonuje function(key) w wątkach i oddaje pary (key, wynik) w kolejności ukończenia.
        Po zatrzymaniu nie wysyła nowych zapytań, ale oddaje wyniki tych już rozpoczętych.
        """
        with ThreadPoolExecutor(self.workers) as executor:
            futures = {executor.submit(function, key): key for key in keys}
            try:
                for future in as_completed(futures):
                    try:
                        result = future.result()
                    except StopScraping:
                        continue
                    yield futures[future], result
            except BaseException:  # np. Ctrl+C: nie czekaj na resztę kolejki
                self.stop("przerwano")
                raise


def offer_id(link: str) -> str:
    """Stały identyfikator oferty: reszta linku zmienia się razem z tytułem."""
    match = re.search(r"ID(\w+)$", link)
    return match.group(1) if match else link


def parse_list_item(item: dict) -> dict:
    def amount(key):
        return (item.get(key) or {}).get("value")

    locations = ((item.get("location") or {}).get("reverseGeocoding") or {}).get("locations") or []
    district = next((x["name"] for x in locations if x.get("locationLevel") == "district"), None)
    advertiser = item.get("extendedAdvertiserType")

    return {
        "link": OFFER_URL + item["slug"],
        "Tytuł oferty": item.get("title"),
        "Cena": amount("totalPrice"),
        "Powierzchnia": item.get("areaInSquareMeters"),
        "cena za metr": amount("pricePerSquareMeter"),
        "Liczba pokoi": NUMBER_WORDS.get(item.get("roomsNumber")),
        "Piętro": FLOOR_WORDS.get(item.get("floorNumber")),
        "Typ ogłoszeniodawcy": "private" if advertiser == "private_person" else advertiser,
        "Czynsz": amount("rentPrice"),
        "dzielnica": district,
        "data dodania": (item.get("createdAtFirst") or "")[:10] or None,
    }


def parse_list_page(items: list[dict]) -> tuple[dict[str, dict], set[str]]:
    """Zwraca (oferty, identyfikatory inwestycji). Mieszkania z inwestycji są w relatedAds."""
    offers, investments = {}, set()
    for parent in items:
        for item in [parent, *(parent.get("relatedAds") or [])]:
            key = offer_id(item["slug"])
            if item.get("estate") == "INVESTMENT":
                investments.add(key)
            else:
                # Strona bywa uzupełniana kopią oferty z błędną datą; zostaje pierwszy wpis.
                offers.setdefault(key, parse_list_item(item))
    return offers, investments


def parse_details(ad: dict) -> dict:
    values = {c["key"]: c.get("value") for c in ad.get("characteristics") or []}
    row = {column: values.get(key) for key, column in DETAIL_COLUMNS.items()}

    floor = values.get("floor_no") or ""
    if floor == "ground_floor":
        row["Piętro"] = 0
    elif floor == "floor_higher_10":
        row["Piętro"] = 11
    else:
        row["Piętro"] = floor.removeprefix("floor_")  # suterena i poddasze staną się NaN

    coordinates = (ad.get("location") or {}).get("coordinates") or {}
    row.update({
        "Tytuł oferty": ad.get("title"),
        "Opis": ad.get("description"),
        "Typ ogłoszeniodawcy": ad.get("advertiserType"),
        "lat": coordinates.get("latitude"),
        "lon": coordinates.get("longitude"),
    })
    for column in NUMERIC_COLUMNS:
        if column in row:
            row[column] = pd.to_numeric(row[column], errors="coerce")
    return {k: v for k, v in row.items() if pd.notna(v)}


def file_date(path: Path) -> str:
    return re.search(r"\d{4}_\d{2}_\d{2}", path.name).group().replace("_", "-")


def database_path(location: str = "warszawa") -> Path:
    """Plik bazy dla miejsca podanego tak samo jak w update_offers."""
    url, _ = build_search(location, "sprzedaz", "mieszkanie")
    return Path(f"oferty_{database_name(url)}.csv")


def history_path(location: str = "warszawa") -> Path:
    """Plik z historią cen dla miejsca podanego tak samo jak w update_offers."""
    return database_path(location).with_name(database_path(location).name.replace("oferty_", "historia_cen_", 1))


def pending_path(path: Path) -> Path:
    """Tu trafia baza, gdy jej główny plik jest zablokowany przez inny program."""
    return path.with_suffix(".niezapisane.csv")


def find_source(path: Path) -> Path | None:
    """Plik, z którego wczytać bazę, albo None, jeśli trzeba ją utworzyć od zera."""
    current = [p for p in (path, pending_path(path)) if p.exists()]
    if current:
        return max(current, key=lambda p: p.stat().st_mtime)

    # Bazy jeszcze nie ma: wykorzystaj pliki z datą w nazwie z wcześniejszych wersji.
    day = "[0-9]" * 4 + "_[0-9][0-9]_[0-9][0-9]"
    older = list(Path().glob(f"{path.stem}_{day}.csv"))
    if not older and path.stem == "oferty_warszawa":
        older = list(Path().glob(f"dane_{day}.csv"))
    return max(older, key=file_date, default=None)


def load_database(path: Path | None) -> dict[str, dict]:
    if path is None:
        return {}
    df = pd.read_csv(path, low_memory=False)
    if "szczegóły pobrane" not in df.columns:  # plik ze starego skryptu
        df["szczegóły pobrane"] = df["Rynek"].notna()
        df["ostatnio widziana"] = file_date(path)
    df = df.reindex(columns=COLUMNS)
    for column in NUMERIC_COLUMNS:
        df[column] = pd.to_numeric(df[column], errors="coerce")
    return {offer_id(row["link"]): row for row in df.to_dict("records")}


def save_database(database: dict[str, dict], path: Path) -> None:
    # Zapis przez plik tymczasowy: przerwanie w trakcie nie zniszczy poprzedniej wersji.
    temporary = path.with_suffix(".tmp")
    pd.DataFrame(list(database.values()), columns=COLUMNS).to_csv(temporary, index=False)
    for _ in range(5):  # OneDrive potrafi zablokować plik na chwilę
        try:
            os.replace(temporary, path)
            pending_path(path).unlink(missing_ok=True)
            return
        except PermissionError:
            time.sleep(0.5)
    os.replace(temporary, pending_path(path))
    print(f"Plik {path} jest otwarty w innym programie. Dane czekają w {pending_path(path)}; "
          "następne uruchomienie samo je uwzględni.")


def append_history(records: list[dict], path: Path) -> None:
    pd.DataFrame(records, columns=HISTORY_COLUMNS).to_csv(path, mode="a", index=False, header=not path.exists())


def prepare_history(database: dict[str, dict], path: Path) -> None:
    """Zakłada historię cen i sprawdza, czy da się do niej pisać, zanim pójdą zapytania."""
    try:
        if path.exists():
            path.open("a").close()
        else:
            append_history([
                {"id": key, "link": row["link"], "data": row["ostatnio widziana"], "Cena": row["Cena"]}
                for key, row in database.items() if pd.notna(row["Cena"])
            ], path)
    except PermissionError:
        raise RuntimeError(f"Plik {path} jest otwarty w innym programie. Zamknij go i spróbuj ponownie.")


def fetch_listing(client: Client, url: str, params: dict, max_pages: int | None) -> tuple[dict, bool]:
    """Zwraca (oferty z listy, czy udało się przejść całą listę)."""
    params = {**params, "limit": PAGE_SIZE, "by": "LATEST", "direction": "DESC"}

    def fetch_page(page: int) -> dict:
        props = client.get_page_props(url, {**params, "page": page}) or {}
        return (props.get("data") or {}).get("searchAds") or {}

    def fetch_offers(page: int) -> tuple[dict, set] | None:
        items = fetch_page(page).get("items")
        return parse_list_page(items) if items else None

    # Pierwsza strona osobno: dopiero z niej wiadomo, ile jest pozostałych.
    try:
        first = fetch_page(1)
    except StopScraping as e:
        print(f"Przerwano na pierwszej stronie listy: {e}.")
        return {}, False
    if not first.get("items"):
        raise RuntimeError(f"Brak ofert pod adresem {url}. Zły adres albo zmiana strony Otodom.")
    total = first["pagination"]["totalItems"]
    last_page = min(first["pagination"]["totalPages"], max_pages or float("inf"))

    pages = {1: parse_list_page(first["items"])}
    with tqdm(desc="Lista ofert", unit="str.", total=last_page, initial=1) as bar:
        for page, result in client.map(fetch_offers, list(range(2, last_page + 1))):
            if result:
                pages[page] = result
            bar.update()

    offers, investments = {}, set()
    for page in sorted(pages):  # kolejność stron, nie kolejność odpowiedzi
        page_offers, page_investments = pages[page]
        offers = {**page_offers, **offers}
        investments |= page_investments

    print(f"Na liście: {len(offers)} mieszkań i {len(investments)} inwestycji; Otodom podaje {total} ogłoszeń.")
    if client.stop_reason:
        print(f"Przerwano listę: {client.stop_reason}.")
    if len(pages) < last_page:
        print(f"Brakuje {last_page - len(pages)} z {last_page} stron listy.")
    return offers, len(pages) == last_page and not max_pages


def merge_listing(database: dict[str, dict], listing: dict[str, dict], today: str) -> tuple[int, int, list[dict]]:
    """Wpisuje listę do bazy. Zwraca (liczba nowych, liczba zmian ceny, wpisy do historii cen)."""
    new = changed = 0
    history = []
    for key, fresh in listing.items():
        known = database.get(key)
        price = fresh["Cena"]
        if known is None:
            new += 1
            record_price = pd.notna(price)
            database[key] = {**fresh, "szczegóły pobrane": False, "ostatnio widziana": today}
        else:
            old_price = known["Cena"]
            differs = pd.notna(price) and pd.notna(old_price) and abs(old_price - price) >= 1
            changed += differs
            record_price = differs or (pd.notna(price) and pd.isna(old_price))
            for column in ("link", "Tytuł oferty", "Cena", "cena za metr"):
                known[column] = fresh[column]
            for column in REFRESHED_COLUMNS:
                if pd.notna(fresh[column]):
                    known[column] = fresh[column]
            known["ostatnio widziana"] = today
        if record_price:
            history.append({"id": key, "link": fresh["link"], "data": today, "Cena": price})
    return new, changed, history


def fetch_missing_details(client: Client, database: dict, keys: list[str], path: Path) -> int:
    links = {key: database[key]["link"] for key in keys}

    def fetch_details(key: str) -> dict | None:
        props = client.get_page_props(links[key])
        return None if props is None else parse_details(props.get("ad") or {})

    # Bazę zmienia tylko ta pętla (wątek główny), więc nie potrzebuje ona blokad.
    done = empty_in_a_row = 0
    try:
        with tqdm(desc="Szczegóły nowych ofert", unit="of.", total=len(keys)) as bar:
            for key, details in client.map(fetch_details, keys):
                bar.update()
                if details is None:
                    continue
                if "Rynek" not in details:
                    empty_in_a_row += 1
                    if empty_in_a_row >= MAX_EMPTY_DETAILS:
                        client.stop("kolejne oferty nie mają danych; Otodom mógł zmienić stronę")
                    continue

                empty_in_a_row = 0
                database[key].update(details)
                database[key]["szczegóły pobrane"] = True
                done += 1
                if done % SAVE_EVERY == 0:
                    save_database(database, path)
    except KeyboardInterrupt:
        pass  # client.map ustawił już powód zatrzymania

    if client.stop_reason:
        print(f"Przerwano pobieranie szczegółów: {client.stop_reason}.")
    return done


def database_name(url: str) -> str:
    """Osobna baza dla każdego miejsca i rodzaju ofert, np. 'warszawa' albo 'wynajem_krakow'."""
    transaction, category, *place = url.split("/pl/wyniki/")[1].split("/")
    parts = [p for p in (transaction, category) if p not in ("sprzedaz", "mieszkanie")]
    return "_".join([*parts, place[-1] if place else "cala-polska"])


def update_offers(
    location: str = "warszawa",
    workers: int = 4,
    limit: int = 1200,
    pause: float = 0.0,
    max_pages: int | None = None,
    max_new: int | None = None,
) -> pd.DataFrame:
    """
    Tworzy bazę ofert, a jeśli już istnieje, aktualizuje ją. Zwraca całą bazę jako DataFrame.

    location:  miasto, ścieżka lub link do wyników (jak w get_offers)
    workers:   liczba wątków
    limit:     maks. liczba zapytań w przebiegu
    pause:     min. odstęp w sekundach między zapytaniami, wspólny dla wszystkich wątków (0 = bez przerw)
    max_pages: ogranicza liczbę stron listy, np. do testów
    max_new:   ogranicza liczbę ofert, dla których pobierane są szczegóły
    """
    url, params = build_search(location, "sprzedaz", "mieszkanie")
    client = Client(limit, pause, workers)

    path = database_path(location)
    source = find_source(path)
    database = load_database(source)
    if source is None:
        print(f"Nie ma jeszcze bazy {path}. Tworzę ją od zera.")
    elif source == path:
        print(f"Aktualizuję bazę {path} ({len(database)} ofert).")
    else:
        print(f"Tworzę bazę {path} na podstawie {source} ({len(database)} ofert).")
    prepare_history(database, history_path(location))

    listing, complete = fetch_listing(client, url, params, max_pages)
    if not listing:
        raise RuntimeError("Nie pobrano żadnych ofert, niczego nie zapisuję.")
    new, changed, history = merge_listing(database, listing, date.today().isoformat())
    append_history(history, history_path(location))
    save_database(database, path)
    print(f"Nowe: {new}, zmiana ceny: {changed}.")

    # Od najnowszych, żeby zdążyć przed ich zniknięciem; zaległości nadrabiają kolejne przebiegi.
    missing = [key for key in listing if not database[key]["szczegóły pobrane"]]
    missing.sort(key=lambda key: database[key]["data dodania"] or "", reverse=True)
    try:
        done = fetch_missing_details(client, database, missing[:max_new], path)
    finally:  # nieprzewidziany błąd nie może skasować pobranych już szczegółów
        save_database(database, path)

    print(f"Pobrano szczegóły {done} ofert, bez szczegółów zostało {len(missing) - done}.")
    print(f"Zapisano {len(database)} ofert do {path} (zapytań: {client.used}).")
    if not complete:
        print("Lista była niepełna: brak oferty w tym przebiegu nie oznacza, że zniknęła z rynku.")
    return pd.DataFrame(list(database.values()), columns=COLUMNS)


def main() -> None:
    parser = argparse.ArgumentParser(description="Tworzy lub aktualizuje bazę ofert z Otodom.")
    parser.add_argument("location", nargs="?", default="warszawa", help="miasto, ścieżka lub link do wyników")
    parser.add_argument("--watki", type=int, default=4, help="liczba wątków (domyślnie 4)")
    parser.add_argument("--limit", type=int, default=1200, help="maks. liczba zapytań w przebiegu (domyślnie 1200)")
    parser.add_argument("--pauza", type=float, default=0.0, help="min. odstęp między zapytaniami wszystkich wątków w sekundach (domyślnie 0, bez przerw)")
    parser.add_argument("--max-stron", type=int, help="ogranicza liczbę stron listy, np. do testów")
    parser.add_argument("--max-nowych", type=int, help="ogranicza liczbę pobieranych szczegółów")
    args = parser.parse_args()

    try:
        build_search(args.location, "sprzedaz", "mieszkanie")
    except ValueError as e:
        parser.error(str(e))

    try:
        update_offers(
            args.location,
            workers=args.watki,
            limit=args.limit,
            pause=args.pauza,
            max_pages=args.max_stron,
            max_new=args.max_nowych,
        )
    except RuntimeError as e:
        raise SystemExit(str(e))


if __name__ == "__main__":
    main()
