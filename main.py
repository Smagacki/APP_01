import requests
import csv
import time
from functools import wraps


def log_time(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        start = time.time()
        print(f"[{func.__name__}] START — {time.strftime('%H:%M:%S')}")
        result = func(*args, **kwargs)
        end = time.time()
        print(f"[{func.__name__}] END   — {time.strftime('%H:%M:%S')} (czas: {end - start:.4f} s)")
        return result
    return wrapper


class DownloadError(Exception):
    def __init__(self, url):
        super().__init__(f"Błąd pobierania pliku z adresu {url}.")

class NotFoundError(DownloadError):
    def __init__(self, url):
        super().__init__(url)
        self.message = f"Plik pod adresem {url} nie istnieje (404)."
        self.args = (self.message,)

class AccessDeniedError(DownloadError):
    def __init__(self, url):
        super().__init__(url)
        self.message = f"Dostęp do pliku pod adresem {url} zabroniony (403)."
        self.args = (self.message,)


def pobierz_plik(url, nazwa_pliku="latest.csv"):
    response = requests.get(url)

    if response.status_code == 404:
        raise NotFoundError(url)
    elif response.status_code == 403:
        raise AccessDeniedError(url)

    response.raise_for_status()

    with open(nazwa_pliku, "wb") as f:
        f.write(response.content)

    print(f"Dane pobrane i zapisane jako: {nazwa_pliku}")


class ETL:
    def __init__(self, input_file):
        self.input_file = input_file

    @log_time
    def extract(self):
        with open(self.input_file, "r", newline="") as f:
            reader = csv.reader(f)
            for row in reader:
                yield row

    @log_time
    def transform(self):
        for row in self.extract():
            id_ = int(row[0])
            values = row[1:]

            dash = [i for i, v in enumerate(values, start=1) if v == "-"]
            amounts = [float(v) for v in values if v != "-"]

            total = sum(amounts)
            average = total / len(amounts) if amounts else 0

            yield id_, total, average, dash

    @log_time
    def load(self):
        with open("values.csv", "w", newline="") as f1, \
                open("missing_values.csv", "w", newline="") as f2:
            writer_values = csv.writer(f1)
            writer_missing = csv.writer(f2)

            writer_values.writerow(["id", "total", "average"])
            writer_missing.writerow(["id", "indexes"])

            for id_, total, average, dash in self.transform():
                writer_values.writerow([id_, total, average])
                writer_missing.writerow([id_, dash])


url_address = "https://oleksandr-fedoruk.com/wp-content/uploads/2025/10/sample.csv"

try:
    pobierz_plik(url_address)
    etl = ETL("latest.csv")
    etl.load()
    print("ETL zakończony – wygenerowano values.csv i missing_values.csv")
except DownloadError as e:
    print(f"Wystąpił błąd pobierania: {e}")
