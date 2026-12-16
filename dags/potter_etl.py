import json
import logging
import os
from datetime import timedelta
from pathlib import Path

import clickhouse_connect
import pandas as pd
import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from src import pipeline


ROOT = Path(__file__).resolve().parents[1]
KEYS = {"books": "number", "characters": "fullName", "spells": "spell", "houses": "house"}


@dag(
    dag_id="potter_etl",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=15)},
    tags=["potter", "hw_2"],
)
def potter_etl():
    @task
    def extract():
        raw = pipeline.extract()
        run_id = get_current_context()["dag_run"].id
        path = ROOT / "batches" / f"run_{run_id}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(raw, ensure_ascii=False), encoding="utf-8")
        temporary.replace(path)
        return str(path)

    @task(retries=0)
    def check_input(path):
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        for name, key in KEYS.items():
            frame = pd.DataFrame(raw[name])
            if frame.empty or frame[key].isna().any() or frame[key].astype(str).str.strip().eq("").any():
                raise ValueError(f"{name}: пустые данные или обязательный ключ")
            if frame[key].duplicated().any():
                raise ValueError(f"{name}: повтор ключа {key}")
        books = pd.DataFrame(raw["books"])
        if books["title"].isna().any() or books["title"].str.strip().eq("").any():
            raise ValueError("books: отсутствует название")
        for column in ("number", "pages"):
            values = pd.to_numeric(books[column], errors="coerce")
            if not (values.between(1, 65535) & values.mod(1).eq(0)).all():
                raise ValueError(f"books: некорректное значение {column}")
        logging.info("PASS: уникальность ключей, обязательные поля, диапазоны number/pages")
        return path

    @task
    def transform_and_load(path):
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        tables = pipeline.transform(raw)
        pipeline.load(tables)
        return path

    @task(retries=0)
    def check_result(path):
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        tables = pipeline.transform(raw)
        client = clickhouse_connect.get_client(
            host=os.getenv("CLICKHOUSE_HOST", "127.0.0.1"),
            port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
            username=os.environ["CLICKHOUSE_USER"],
            password=os.environ["CLICKHOUSE_PASSWORD"],
        )
        try:
            for name, frame in tables.items():
                key = "full_name" if name == "characters" else KEYS[name]
                count, unique = client.query(
                    f"SELECT count(*), uniqExact({key}) FROM potter.{name}"
                ).result_rows[0]
                if count != len(frame) or unique != count:
                    raise ValueError(f"{name}: неверное число строк или дубли")
                actual = client.query_df(f"SELECT * FROM potter.{name} ORDER BY {key}")
                expected = frame.sort_values(key)
                if actual[frame.columns].to_json(orient="records") != expected.to_json(orient="records"):
                    raise ValueError(f"{name}: результат не совпадает с входом")
                logging.info("PASS %s: rows=%s unique=%s; значения совпадают", name, count, unique)
        finally:
            client.close()

    check_result(transform_and_load(check_input(extract())))


potter_etl()
