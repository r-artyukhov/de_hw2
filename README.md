# Домашние задание 2 по курсу DE (ИИ25)

ДЗ2 продолжает проект из ДЗ1: https://github.com/r-artyukhov/de_hw1

## Архитектура

- Источник API - подробное описание в пункте "Описание источника данных"
- Целевая БД: ClickHouse
- Реализация ETL на базе Airflow 

![architecture_airflow.jpg](image/architecture_airflow.jpg)

## Описание источника данных

- Тип источника: API
- Данные: справочная информация по Гарри Поттеру, соответствие представлено в таблице 
- URL: `https://potterapi-fedeperin.vercel.app/en`
- API публичный, ключ не нужен.

| Endpoint API  | Данные                               | Таблица в БД        |
|---------------|--------------------------------------|---------------------|
| `/books`      | Справочная информация по книгам | `potter.books`      |
| `/characters` | Персонажи                            | `potter.characters` |
| `/spells`     | Заклинания                           | `potter.spells`     |
| `/houses`     | Факультеты                           | `potter.houses`     |

## Пример запроса и ответа

Базовый URL задаётся через `POTTER_API_BASE_URL` в `.env`

Запрос первой страницы: `GET /en/books?max=2&page=1`

- Страницы нумеруются с единицы (page=0 также возвращает первую страницу); 
- `max` — размер страницы. 
- Выгрузка заканчивается на неполной/пустой странице либо ответе `404 {"error":"Invalid Params"}` после успешно прочитанных страниц. Другие HTTP-ошибки останавливают загрузку.

Пример ответа:

```json
{
  "number": 1,
  "title": "Harry Potter and the Sorcerer's Stone",
  "originalTitle": "Harry Potter and the Sorcerer's Stone",
  "releaseDate": "Jun 26, 1997",
  "description": "On his birthday, Harry Potter discovers...",
  "pages": 223,
  "cover": "https://raw.githubusercontent.com/fedeperin/potterapi/main/public/images/covers/1.png",
  "index": 0
}
```

## Схема данных

### Книги: potter.books

| Поле API | Тип JSON | Поле таблицы | Тип ClickHouse |
|---|---|---|---|
| number | integer | number | UInt16 |
| title | string | title | String |
| originalTitle | string | original_title | String |
| releaseDate | string | release_date | String |
| description | string | description | String |
| pages | integer | pages | UInt16 |
| cover | string | cover_url | String |

### Персонажи: potter.characters

| Поле API | Тип JSON | Поле таблицы | Тип ClickHouse |
|---|---|---|---|
| fullName | string | full_name | String |
| nickname | string | nickname | String |
| hogwartsHouse | string | hogwarts_house | String |
| interpretedBy | string | interpreted_by | String |
| children | array of strings | children | Array(String) |
| image | string | image | String |
| birthdate | string | birthdate | String |

### Заклинания: potter.spells

| Поле API | Тип JSON | Поле таблицы | Тип ClickHouse |
|---|---|---|---|
| spell | string | spell | String |
| use | string | use | String |

### Факультеты: potter.houses

| Поле API | Тип JSON | Поле таблицы | Тип ClickHouse |
|---|---|---|---|
| house | string | house | String |
| emoji | string | emoji | String |
| founder | string | founder | String |
| colors | array of strings | colors | Array(String) |
| animal | string | animal | String |

## Запуск с нуля

1. Клонируйте репозиторий и перейдите в папку:

   ```text
   git clone <URL-репозитория> de_hw1
   cd de_hw2
   ```

2. Создайте настройки:
   ```shell
   cp .env.example .env
   ```

- CLICKHOUSE_USER - имя пользователя для БД ClickHouse
- CLICKHOUSE_PASSWORD - пароль для БД ClickHouse
- POTTER_API_BASE_URL=https://potterapi-fedeperin.vercel.app/en
- API_PAGE_SIZE - Количество объектов при 1 запросе API (для пагинации)
- API_TIMEOUT - время таймаута (секунды)
- AIRFLOW_DB_PASSWORD - пароль оь внутренней БД AIRFLOW
- AIRFLOW_ADMIN_USER - имя пользователя
- AIRFLOW_ADMIN_PASSWORD - пароль от пользователя 
- AIRFLOW_WEBSERVER_SECRET - секретный ключ для AIRFLOW
- AIRFLOW_PORT - порт

3. Поднимите инфраструктуру:

   ```text
   docker compose up -d
   ```

4. Создайте окружение и установите зависимости.

   ```bash
   python3.12 -m venv .venv
   .venv/bin/python -m pip install -r requirements.txt
   ```

5. Зайти в Airflow: http://localhost:18080/ (Или другой порт, если был изменен)

## Airflow

В `src/pipeline.py` три функции: `extract()`, `transform(raw)` и `load(tables)`.
Они повторяют ДЗ1

DAG всегда получает реальные данные PotterAPI.

DAG: `extract → check_input → transform_and_load → check_result`.

### Слои данных

| Слой | Содержимое и гранулярность | Ключ и обновление |
|---|---|---|
| raw | `batches/run_<id>.json` в постоянном volume Airflow; объект с четырьмя массивами исходных записей API | Внутренний числовой ID запуска Airflow; каждый extract сохраняет свежую выгрузку |
| clean | `potter.books/characters/spells/houses`; одна строка — одна сущность | `number/full_name/spell/house`; полная перезагрузка |
