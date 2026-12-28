from urllib.parse import parse_qsl, urlparse

import requests
from bs4 import BeautifulSoup
from tqdm import tqdm

BASE_URL = "https://www.otodom.pl/pl/wyniki"

# Miasta dostępne po samej nazwie. Dla innych miejscowości podaj ścieżkę lub link:
# powiatu nie da się zgadnąć z nazwy (np. Piaseczno leży w "piaseczynski").
CITIES = {
    "warszawa": "mazowieckie/warszawa/warszawa/warszawa",
    "krakow": "malopolskie/krakow/krakow/krakow",
    "wroclaw": "dolnoslaskie/wroclaw/wroclaw/wroclaw",
    "poznan": "wielkopolskie/poznan/poznan/poznan",
    "gdansk": "pomorskie/gdansk/gdansk/gdansk",
    "gdynia": "pomorskie/gdynia/gdynia/gdynia",
    "lodz": "lodzkie/lodz/lodz/lodz",
    "katowice": "slaskie/katowice/katowice/katowice",
    "cala-polska": "cala-polska",
}

_POLISH_CHARS = str.maketrans("ąćęłńóśźż ", "acelnoszz-")


def build_search(location: str, transaction_type: str, category: str) -> tuple[str, dict]:
    """Zamienia nazwę miasta, ścieżkę lub link z Otodom na (adres, parametry)."""
    location = location.strip()

    if "otodom.pl" in location:
        parsed = urlparse(location if "://" in location else f"https://{location}")
        if not parsed.path.startswith("/pl/wyniki/"):
            raise ValueError(f"To nie jest link do wyników wyszukiwania Otodom: {location}")
        # Numer strony ustawia get_offers; reszta filtrów zostaje bez zmian.
        params = {k: v for k, v in parse_qsl(parsed.query) if k != "page"}
        return f"https://www.otodom.pl{parsed.path.rstrip('/')}", params

    path = location.lower().translate(_POLISH_CHARS).strip("/")
    if "/" not in path:
        if path not in CITIES:
            raise ValueError(
                f"Nie znam lokalizacji '{location}'. Wyszukaj ją na otodom.pl i wklej link "
                f"z paska adresu albo użyj jednej z nazw: {', '.join(CITIES)}."
            )
        path = CITIES[path]
    return f"{BASE_URL}/{transaction_type.lower()}/{category.lower()}/{path}", {}


def get_offers(
    location: str = "warszawa",
    pages: int = 50,
    transaction_type: str = "sprzedaz",
    category: str = "mieszkanie",
    extra_params: dict | None = None,
) -> list[str]:
    """
    Zbiera linki do ofert z wyników wyszukiwania Otodom.

    location przyjmuje:
      - nazwę miasta z CITIES: "Warszawa", "Kraków"
      - ścieżkę: "mazowieckie/warszawa/warszawa/warszawa/mokotow"
      - link do wyników skopiowany z przeglądarki, razem z filtrami; wtedy
        transaction_type i category są brane z linku
    """
    base_url, url_params = build_search(location, transaction_type, category)
    search_params = {**url_params, **(extra_params or {})}
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "pl-PL,pl;q=0.9,en-US;q=0.8,en;q=0.7",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }

    lista_ofert: list[str] = []
    seen: set[str] = set()

    with requests.Session() as session:
        session.headers.update(headers)

        for page in tqdm(range(1, pages + 1), desc="Szukanie ofert"):
            params = search_params.copy()

            if page > 1:
                params["page"] = page

            if page > 1:
                session.headers.update({"Referer": f"{base_url}?page={page}"})

            try:
                r = session.get(base_url, params=params, timeout=10)
                if page == 1 and r.status_code == 404:
                    raise ValueError(f"Otodom nie zna takiego adresu: {base_url}")
                r.raise_for_status()
            except requests.exceptions.RequestException as e:
                print(f"Błąd na stronie {page}: {e}")
                break


            soup = BeautifulSoup(r.content, "html.parser")

            new_paths = [
                link["href"]
                for link in soup.find_all("a", href=True)
                if link["href"].startswith("/pl/oferta/")
            ]

            added_count = 0
            for path in new_paths:
                if path not in seen:
                    seen.add(path)
                    lista_ofert.append(path)
                    added_count += 1

            if added_count == 0:
                print(f"Brak nowych ofert na stronie {page} — zatrzymuję.")
                break

    print(f"Łączna liczba ofert: {len(lista_ofert)}")
    return lista_ofert


if __name__ == "__main__":
    oferty = get_offers(
        location="warszawa",
        pages=5,
    )
    #print(oferty)