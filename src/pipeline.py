import os
import logging
from pathlib import Path

import pandas as pd
import requests
import clickhouse_connect
from dotenv import load_dotenv


def extract():
    root = Path.cwd()
    if root.name == "notebooks":
        root = root.parent

    load_dotenv(root / ".env", override=True)
    api_url = os.environ["POTTER_API_BASE_URL"].rstrip("/")
    page_size = int(os.environ["API_PAGE_SIZE"])
    timeout = int(os.environ["API_TIMEOUT"])
    endpoints = ["books", "characters", "spells", "houses"]

    raw = {}

    for endpoint in endpoints:
        raw[endpoint] = []
        page = 1

        while True:
            response = requests.get(
                f"{api_url}/{endpoint}",
                params={"max": page_size, "page": page},
                timeout=timeout,
            )

            if response.status_code == 404 and page > 1:
                if response.json() == {"error": "Invalid Params"}:
                    break

            response.raise_for_status()
            rows = response.json()
            raw[endpoint].extend(rows)

            if len(rows) < page_size:
                break
            page += 1

    return raw


def transform(raw):
    books = pd.DataFrame(raw["books"])
    books = books.drop(columns="index").rename(columns={
        "originalTitle": "original_title",
        "releaseDate": "release_date",
        "cover": "cover_url",
    })
    books = books.drop_duplicates(subset="number")
    books["number"] = books["number"].astype(int)
    books["pages"] = books["pages"].astype(int)

    characters = pd.DataFrame(raw["characters"])
    characters = characters.drop(columns="index").rename(columns={
        "fullName": "full_name",
        "hogwartsHouse": "hogwarts_house",
        "interpretedBy": "interpreted_by",
    })
    characters = characters.drop_duplicates(subset="full_name")

    spells = pd.DataFrame(raw["spells"]).drop(columns="index")
    spells = spells.drop_duplicates(subset="spell")

    houses = pd.DataFrame(raw["houses"]).drop(columns="index")
    houses = houses.drop_duplicates(subset="house")

    tables = {
        "books": books,
        "characters": characters,
        "spells": spells,
        "houses": houses,
    }
    return tables


def load(tables):
    try:
        client = clickhouse_connect.get_client(
            host=os.getenv("CLICKHOUSE_HOST", "127.0.0.1"),
            port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
            username=os.environ["CLICKHOUSE_USER"],
            password=os.environ["CLICKHOUSE_PASSWORD"],
        )
    except Exception:
        logging.exception("Не удалось подключиться к ClickHouse. Проверьте Docker и .env")
        raise

    try:
        for name, frame in tables.items():
            client.command(f"TRUNCATE TABLE potter.{name}")
            client.insert_df(f"potter.{name}", frame)
            logging.info("%s: загружено %s строк", name, len(frame))
    except Exception:
        client.close()
        logging.exception("Ошибка загрузки в ClickHouse")
        raise
    else:
        client.close()
