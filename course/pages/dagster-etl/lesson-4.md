---
title: "Урок 4: ETL с API"
module: dagster_etl
lesson: "4"
readingMode: true
---

# Урок 4: ETL с API

[К оглавлению курса](/dagster-etl)

## Содержание

- [Обзор](#0-overview)
- [API](#1-apis)
- [Ресурс API](#2-api-resource)
- [ETL с API](#3-etl-with-api)
- [Ассеты Dagster для API](#4-api-dagster-assets)
- [Запуск заданий API](#5-triggering-api-jobs)
- [Backfill данных из API](#6-backfilling-from-apis)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

Теперь, когда мы рассмотрели загрузку CSV, перейдём к другому распространённому шаблону: загрузке данных из API. Мы продолжим использовать прежнее место назначения (DuckDB), но познакомимся с новыми возможностями Dagster, чтобы получать данные из внешнего API, немного обрабатывать их и загружать результат в базу данных. Этот шаблон полезен при работе со сторонними сервисами, общедоступными наборами данных или внутренними API, предоставляющими структурированные данные для интеграции.

![ETL через API](/images/dagster-etl/lesson-4/api-etl.png)

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь источник — HTTP API. Разберём получение данных, авторизацию, автоматизацию и повторную загрузку истории.

**Примеры и практические шаги**

Теперь, когда мы рассмотрели загрузку CSV, перейдём к другому распространённому шаблону: загрузке данных из API. Мы продолжим использовать прежнее место назначения (DuckDB), но познакомимся с новыми возможностями Dagster, чтобы получать данные из внешнего API, немного обрабатывать их и загружать результат в базу данных. Этот шаблон полезен при работе со сторонними сервисами, общедоступными наборами данных или внутренними API, предоставляющими структурированные данные для интеграции.

![ETL через API](/images/dagster-etl/lesson-4/api-etl.png)

{% /reading_section %}

## API {% #1-apis %}

{% reading_section mode="original" %}

Построение ETL-пайплайнов для API во многом зависит от конкретного API, поскольку разные API по-разному организуют доступ к данным и их передачу. Каждый API имеет собственную структуру, конечные точки, требования к аутентификации и параметры запросов, которые могут значительно различаться.

Простые API часто возвращают данные в формате JSON в ответ на GET-запрос. При работе с большими наборами данных ответы обычно разбиваются на страницы, то есть для получения всех результатов необходимо выполнить несколько запросов.

Для API, управляющих масштабной или асинхронной обработкой данных, немедленный ответ с данными может быть невозможен. Вместо этого можно инициировать запрос, запускающий экспорт данных, после которого готовые данные попадут в отдельное хранилище (например, S3). Такие API требуют периодического опроса или логики обратного вызова для отслеживания готовности данных.

Поскольку универсального стандарта возврата данных API не существует, первым шагом при построении ETL-пайплайна для любого API должно быть внимательное изучение его структуры и поведения.

### API NASA

В этом уроке мы воспользуемся одним из общедоступных API NASA — NeoWs (Near Earth Object Web Service), предоставляющим сведения об астероидах. Это относительно простой API, возвращающий данные в JSON и не требующий пагинации или асинхронной обработки, поэтому он хорошо подходит для обучения. На его примере мы построим ETL-пайплайн из внешнего API в наше хранилище DuckDB.

**Примечание:** для этого API требуется ключ доступа, но получить его можно быстро и бесплатно. Для начала заполни [короткую форму](https://api.nasa.gov/) на портале NASA API. После отправки ты получишь ключ API, который мы будем использовать далее для аутентификации запросов.

{% /reading_section %}

{% reading_section mode="simple" %}

API — договор между нашей программой и внешним сервисом. Отправляем запрос с параметрами, проверяем статус ответа и разбираем содержимое; учитываем ограничения и ошибки.

**Примеры и практические шаги**

### API NASA

В этом уроке мы воспользуемся одним из общедоступных API NASA — NeoWs (Near Earth Object Web Service), предоставляющим сведения об астероидах. Это относительно простой API, возвращающий данные в JSON и не требующий пагинации или асинхронной обработки, поэтому он хорошо подходит для обучения. На его примере мы построим ETL-пайплайн из внешнего API в наше хранилище DuckDB.

**Примечание:** для этого API требуется ключ доступа, но получить его можно быстро и бесплатно. Для начала заполни [короткую форму](https://api.nasa.gov/) на портале NASA API. После отправки ты получишь ключ API, который мы будем использовать далее для аутентификации запросов.

{% /reading_section %}

## Ресурс API {% #2-api-resource %}

{% reading_section mode="original" %}

При работе с внешними API в Dagster часто лучше начать с создания ресурса. Ресурс предоставляет удобную абстракцию внешних сервисов, упрощая повторное использование логики API в нескольких ассетах. Кроме того, он упрощает тестирование и долгосрочное сопровождение, изолируя специфичную для API логику в одном чётко определённом интерфейсе.

Прежде чем писать код, рассмотрим характеристики API NeoWs (Near Earth Object Web Service). Базовый URL конечной точки:

```bash
https://api.nasa.gov/neo/rest/v1/feed
```

Эта конечная точка поддерживает три параметра запроса:

| Параметр | Тип | Значение по умолчанию | Описание |
| --- | --- | --- | --- |
| start_date | YYYY-MM-DD | отсутствует | Начальная дата поиска астероидов |
| end_date | YYYY-MM-DD | 7 дней после start_date | Конечная дата поиска астероидов |
| api_key | string | DEMO_KEY | Ключ api.nasa.gov для расширенных лимитов использования |

С учётом этой структуры полный запрос API может выглядеть так:

```bash
https://api.nasa.gov/neo/rest/v1/feed?start_date=2015-09-07&end_date=2015-09-08&api_key=DEMO_KEY
```

API вернёт большой JSON-ответ, содержащий различные поля метаданных. Для простоты сосредоточимся только на интересующей нас части — поле `near_earth_objects`. Оно содержит непосредственно данные об астероидах, сгруппированные по датам, и этого достаточно для нашего ETL-пайплайна.

### Реализация ресурса

Теперь, когда мы знаем конечную точку API и параметры вызова, напишем ресурс. Реализовать его можно по-разному, но мы остановимся на простой реализации.

Создадим ресурс `NASAResource`, инициализируемый нашим ключом API. Он будет предоставлять один метод: `get_near_earth_asteroids` с двумя параметрами (start_date, end_date), возвращающий разобранный JSON-ответ API.

Вот как это может выглядеть в файле `resources.py`:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/resources.py
import dagster as dg
import requests


class NASAResource(dg.ConfigurableResource):
    api_key: str

    def get_near_earth_asteroids(self, start_date: str, end_date: str):
        url = "https://api.nasa.gov/neo/rest/v1/feed"
        params = {
            "start_date": start_date,
            "end_date": end_date,
            "api_key": self.api_key,
        }

        resp = requests.get(url, params=params)
        return resp.json()["near_earth_objects"][start_date]
```

Определив ресурс, можно включить его в `Definitions` вместе с ресурсом `DuckDBResource` в файле `resources.py`:

```python
# src/dagster_and_etl/defs/resources.py
@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "nasa": NASAResource(
                api_key=dg.EnvVar("NASA_API_KEY"),
            ),
            "database": DuckDBResource(
                database="data/staging/data.duckdb",
            ),
        },
    )
```

**Примечание:** для запуска пайплайна нужно задать переменную окружения `NASA_API_KEY`. Самый простой способ — создать файл `.env` в корне каталога проекта `dagster_and_etl` со следующим содержимым:

```bash
NASA_API_KEY=your_api_key_here
```

Dagster автоматически загружает файлы `.env` при запуске сервера разработки. Если сервер уже работает, перезапусти его после создания файла.

{% /reading_section %}

{% reading_section mode="simple" %}

Вместо копирования HTTP-кода в каждый ассет создадим ресурс. Он будет отвечать за соединение и настройки, а ассеты — за то, какие именно данные запросить.

**Примеры и практические шаги**

Прежде чем писать код, рассмотрим характеристики API NeoWs (Near Earth Object Web Service). Базовый URL конечной точки:

```bash
https://api.nasa.gov/neo/rest/v1/feed
```

Эта конечная точка поддерживает три параметра запроса:

| Параметр | Тип | Значение по умолчанию | Описание |
| --- | --- | --- | --- |
| start_date | YYYY-MM-DD | отсутствует | Начальная дата поиска астероидов |
| end_date | YYYY-MM-DD | 7 дней после start_date | Конечная дата поиска астероидов |
| api_key | string | DEMO_KEY | Ключ api.nasa.gov для расширенных лимитов использования |

С учётом этой структуры полный запрос API может выглядеть так:

```bash
https://api.nasa.gov/neo/rest/v1/feed?start_date=2015-09-07&end_date=2015-09-08&api_key=DEMO_KEY
```

### Реализация ресурса

Вот как это может выглядеть в файле `resources.py`:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/resources.py
import dagster as dg
import requests


class NASAResource(dg.ConfigurableResource):
    api_key: str

    def get_near_earth_asteroids(self, start_date: str, end_date: str):
        url = "https://api.nasa.gov/neo/rest/v1/feed"
        params = {
            "start_date": start_date,
            "end_date": end_date,
            "api_key": self.api_key,
        }

        resp = requests.get(url, params=params)
        return resp.json()["near_earth_objects"][start_date]
```

Определив ресурс, можно включить его в `Definitions` вместе с ресурсом `DuckDBResource` в файле `resources.py`:

```python
# src/dagster_and_etl/defs/resources.py
@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "nasa": NASAResource(
                api_key=dg.EnvVar("NASA_API_KEY"),
            ),
            "database": DuckDBResource(
                database="data/staging/data.duckdb",
            ),
        },
    )
```

**Примечание:** для запуска пайплайна нужно задать переменную окружения `NASA_API_KEY`. Самый простой способ — создать файл `.env` в корне каталога проекта `dagster_and_etl` со следующим содержимым:

```bash
NASA_API_KEY=your_api_key_here
```

{% /reading_section %}

## ETL с API {% #3-etl-with-api %}

{% reading_section mode="original" %}

Ресурс `NASAResource` позволяет извлекать данные, но теперь ситуация несколько менее однозначна, чем при импорте статических файлов. У файлов есть чёткие границы: один файл заканчивается, другой начинается. При извлечении данных из API эти границы не всегда очевидны, поэтому не так просто определить структуру ассетов.

### Ограничение по времени

При работе с API NASA и нашим ресурсом для получения данных необходимо передавать диапазон дат. Некоторые API позволяют фильтровать данные с точностью до минуты или даже секунды, но API NASA работает с точностью до дня. Поэтому удобно организовать загрузку так, чтобы каждый раз получать данные за целый день.

Но когда следует запускать процесс? Если попытаться получить данные за сегодня, нельзя быть уверенным, что все они уже опубликованы. Наиболее безопасный подход — запрашивать у API данные предыдущего дня, используя скользящее окно без перекрытий.

![Скользящее окно](/images/dagster-etl/lesson-4/rolling-windows.png)

Другой вариант — реализовать скользящее окно с перекрытиями:

![Скользящее окно с перекрытием](/images/dagster-etl/lesson-4/rolling-windows-overlap.png)

Это может быть полезно в двух основных случаях:

* Если API допускает исправления или обновления данных, например изменения прошлых заказов или запоздалое поступление данных.
* Для повышения устойчивости при сбоях. Если один запуск завершится ошибкой, следующее перекрывающееся окно может успешно получить пропущенные данные.

![Сбой при использовании скользящего окна с перекрытием](/images/dagster-etl/lesson-4/rolling-windows-overlap-failure.png)

Скользящие окна с перекрытиями повышают сложность. Поскольку пересекающиеся периоды обрабатывают одни и те же данные несколько раз, это необходимо учитывать на уровне целевого хранилища. Для этого можно использовать:

* Физическое удаление (hard delete): старые данные за пересекающийся период удаляются перед загрузкой новых.
* Логическое удаление (soft delete): старые записи помечаются как устаревшие и заменяются новыми.

В этом курсе мы будем использовать скользящие окна без перекрытий, обеспечивающие более простую и детерминированную модель загрузки.

{% /reading_section %}

{% reading_section mode="simple" %}

Запросить API — лишь первый шаг. Нужно обработать ответ, привести его к схеме назначения и сохранить так, чтобы повторный запуск не создавал случайных дублей.

**Примеры и практические шаги**

### Ограничение по времени

Но когда следует запускать процесс? Если попытаться получить данные за сегодня, нельзя быть уверенным, что все они уже опубликованы. Наиболее безопасный подход — запрашивать у API данные предыдущего дня, используя скользящее окно без перекрытий.

![Скользящее окно](/images/dagster-etl/lesson-4/rolling-windows.png)

Другой вариант — реализовать скользящее окно с перекрытиями:

![Скользящее окно с перекрытием](/images/dagster-etl/lesson-4/rolling-windows-overlap.png)

Это может быть полезно в двух основных случаях:

* Если API допускает исправления или обновления данных, например изменения прошлых заказов или запоздалое поступление данных.
* Для повышения устойчивости при сбоях. Если один запуск завершится ошибкой, следующее перекрывающееся окно может успешно получить пропущенные данные.

![Сбой при использовании скользящего окна с перекрытием](/images/dagster-etl/lesson-4/rolling-windows-overlap-failure.png)

Скользящие окна с перекрытиями повышают сложность. Поскольку пересекающиеся периоды обрабатывают одни и те же данные несколько раз, это необходимо учитывать на уровне целевого хранилища. Для этого можно использовать:

* Физическое удаление (hard delete): старые данные за пересекающийся период удаляются перед загрузкой новых.
* Логическое удаление (soft delete): старые записи помечаются как устаревшие и заменяются новыми.

В этом курсе мы будем использовать скользящие окна без перекрытий, обеспечивающие более простую и детерминированную модель загрузки.

{% /reading_section %}

## Ассеты Dagster для API {% #4-api-dagster-assets %}

{% reading_section mode="original" %}

Теперь, когда мы лучше понимаем, как организовать извлечение данных из API, можно приступить к написанию кода Dagster. Поскольку мы хотим запускать пайплайн для любой заданной даты, хорошим первым шагом будет создание конфигурации запуска (как в предыдущем уроке), позволяющей указывать целевую дату во время выполнения. Это даёт возможность запускать пайплайн вручную, автоматизировать ежедневную загрузку и при необходимости выполнять backfill исторических данных:

```python
import dagster as dg

class NasaDate(dg.Config):
    date: str
```

Поскольку конфигурации запуска Dagster построены на моделях Pydantic, можно использовать `field_validator`, чтобы убедиться, что переданная строка даты имеет правильный формат (например, `YYYY-MM-DD`). Это добавляет уровень валидации, помогающий обнаруживать проблемы до начала выполнения пайплайна:

```python
# src/dagster_and_etl/defs/assets.py
import datetime
from pydantic import field_validator

class NasaDate(dg.Config):
    date: str

    @field_validator("date")
    @classmethod
    def validate_date_format(cls, v):
        try:
            datetime.datetime.strptime(v, "%Y-%m-%d")
        except ValueError:
            raise ValueError("event_date must be in 'YYYY-MM-DD' format")
        return v
```

### Ассет Dagster

Теперь, когда конфигурация запуска готова, определим ассеты Dagster. Первый ассет будет называться `asteroids`. Он воспользуется ранее определённым ресурсом `NASAResource`, чтобы извлечь данные об астероидах за определённый день. В данном случае — за предыдущий день относительно даты в конфигурации запуска.

Для корректного вызова API необходимо вычислить start_date и end_date на основе входной даты. Ассет вернёт список словарей, каждый из которых представляет астероид, наблюдавшийся в этот период:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
from dagster_and_etl.defs.resources import NASAResource

@dg.asset(
    kinds={"nasa"},
)
def asteroids(
    context: dg.AssetExecutionContext,
    config: NasaDate,
    nasa: NASAResource,
) -> list[dict]:
    anchor_date = datetime.datetime.strptime(config.date, "%Y-%m-%d")
    start_date = (anchor_date - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    return nasa.get_near_earth_asteroids(
        start_date=start_date,
        end_date=config.date,
    )
```

Теперь, когда данные получены из API, следующим шагом станет их загрузка в DuckDB. Один из подходов — выполнить оператор `INSERT` для каждой записи, но такой шаблон не подходит для OLAP-баз данных вроде DuckDB, оптимизированных для пакетной вставки, а не построчных операций.

Более эффективный метод, соответствующий предыдущему уроку, — записать данные в файл, а затем загрузить файл в DuckDB с помощью оператора `COPY` или аналогичного механизма пакетной загрузки.

Поэтому следующий ассет возьмёт список словарей, возвращённый API, и сохранит его в плоский файл (например, CSV). Чтобы упростить результат и не работать с глубоко вложенными структурами JSON, ограничимся следующими полями:

- id
- name
- absolute_magnitude_h
- is_potentially_hazardous_asteroid

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
@dg.asset
def asteroids_file(
    context: dg.AssetExecutionContext,
    asteroids,
) -> Path:
    filename = "asteroid_staging"
    file_path = (
        Path(__file__).absolute().parent / f"../../../data/staging/{filename}.csv"
    )

    # Only load specific fields
    fields = [
        "id",
        "name",
        "absolute_magnitude_h",
        "is_potentially_hazardous_asteroid",
    ]

    with open(file_path, mode="w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields)

        writer.writeheader()
        writer.writerows(
            {key: row[key] for key in fields if key in row} for row in asteroids
        )

    return file_path
```

Последний ассет будет очень похож на созданный в предыдущем уроке. Мы создадим таблицу в DuckDB с четырьмя выбранными полями и воспользуемся оператором `COPY` для загрузки данных из только что записанного файла. Такой подход использует возможности эффективной пакетной загрузки DuckDB и позволяет сохранить ассет простым и производительным. Повторно используя один и тот же шаблон, мы обеспечиваем согласованность ETL-пайплайнов независимо от источника — локального файла или внешнего API:

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    kinds={"duckdb"},
)
def duckdb_table(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    asteroids_file,
) -> None:
    table_name = "raw_asteroid_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                id varchar(10),
                name varchar(100),
                absolute_magnitude_h float,
                is_potentially_hazardous_asteroid boolean
            ) 
        """
        conn.execute(table_query)
        conn.execute(f"copy {table_name} from ?", [str(asteroids_file)])
```

Теперь можно выполнить пайплайн для конкретной даты.

### Проверка данных

Чтобы убедиться, что всё загрузилось правильно, подключись к базе данных DuckDB с помощью [DuckDB CLI](https://duckdb.org/docs/stable/clients/cli/overview.html) и выполни запрос к только что созданной таблице.

```bash
> duckdb data/staging/data.duckdb
D SELECT * FROM raw_asteroid_data;
┌─────────┬───────────────────────┬──────────────────────┬───────────────────────────────────┐
│   id    │         name          │ absolute_magnitude_h │ is_potentially_hazardous_asteroid │
│ varchar │        varchar        │        float         │              boolean              │
├─────────┼───────────────────────┼──────────────────────┼───────────────────────────────────┤
│ 2004034 │ 4034 Vishnu (1986 PA) │                18.49 │ true                              │
└─────────┴───────────────────────┴──────────────────────┴───────────────────────────────────┘
```

{% /reading_section %}

{% reading_section mode="simple" %}

Каждый отдельный набор данных представим ассетом. Ресурс знает, как обращаться к сервису, а функция ассета знает, какую часть данных нужно материализовать.

**Примеры и практические шаги**

Теперь, когда мы лучше понимаем, как организовать извлечение данных из API, можно приступить к написанию кода Dagster. Поскольку мы хотим запускать пайплайн для любой заданной даты, хорошим первым шагом будет создание конфигурации запуска (как в предыдущем уроке), позволяющей указывать целевую дату во время выполнения. Это даёт возможность запускать пайплайн вручную, автоматизировать ежедневную загрузку и при необходимости выполнять backfill исторических данных:

```python
import dagster as dg

class NasaDate(dg.Config):
    date: str
```

Поскольку конфигурации запуска Dagster построены на моделях Pydantic, можно использовать `field_validator`, чтобы убедиться, что переданная строка даты имеет правильный формат (например, `YYYY-MM-DD`). Это добавляет уровень валидации, помогающий обнаруживать проблемы до начала выполнения пайплайна:

```python
# src/dagster_and_etl/defs/assets.py
import datetime
from pydantic import field_validator

class NasaDate(dg.Config):
    date: str

    @field_validator("date")
    @classmethod
    def validate_date_format(cls, v):
        try:
            datetime.datetime.strptime(v, "%Y-%m-%d")
        except ValueError:
            raise ValueError("event_date must be in 'YYYY-MM-DD' format")
        return v
```

### Ассет Dagster

Для корректного вызова API необходимо вычислить start_date и end_date на основе входной даты. Ассет вернёт список словарей, каждый из которых представляет астероид, наблюдавшийся в этот период:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
from dagster_and_etl.defs.resources import NASAResource

@dg.asset(
    kinds={"nasa"},
)
def asteroids(
    context: dg.AssetExecutionContext,
    config: NasaDate,
    nasa: NASAResource,
) -> list[dict]:
    anchor_date = datetime.datetime.strptime(config.date, "%Y-%m-%d")
    start_date = (anchor_date - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    return nasa.get_near_earth_asteroids(
        start_date=start_date,
        end_date=config.date,
    )
```

Теперь, когда данные получены из API, следующим шагом станет их загрузка в DuckDB. Один из подходов — выполнить оператор `INSERT` для каждой записи, но такой шаблон не подходит для OLAP-баз данных вроде DuckDB, оптимизированных для пакетной вставки, а не построчных операций.

Поэтому следующий ассет возьмёт список словарей, возвращённый API, и сохранит его в плоский файл (например, CSV). Чтобы упростить результат и не работать с глубоко вложенными структурами JSON, ограничимся следующими полями:

- id
- name
- absolute_magnitude_h
- is_potentially_hazardous_asteroid

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
@dg.asset
def asteroids_file(
    context: dg.AssetExecutionContext,
    asteroids,
) -> Path:
    filename = "asteroid_staging"
    file_path = (
        Path(__file__).absolute().parent / f"../../../data/staging/{filename}.csv"
    )

    # Only load specific fields
    fields = [
        "id",
        "name",
        "absolute_magnitude_h",
        "is_potentially_hazardous_asteroid",
    ]

    with open(file_path, mode="w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields)

        writer.writeheader()
        writer.writerows(
            {key: row[key] for key in fields if key in row} for row in asteroids
        )

    return file_path
```

Последний ассет будет очень похож на созданный в предыдущем уроке. Мы создадим таблицу в DuckDB с четырьмя выбранными полями и воспользуемся оператором `COPY` для загрузки данных из только что записанного файла. Такой подход использует возможности эффективной пакетной загрузки DuckDB и позволяет сохранить ассет простым и производительным. Повторно используя один и тот же шаблон, мы обеспечиваем согласованность ETL-пайплайнов независимо от источника — локального файла или внешнего API:

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    kinds={"duckdb"},
)
def duckdb_table(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    asteroids_file,
) -> None:
    table_name = "raw_asteroid_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                id varchar(10),
                name varchar(100),
                absolute_magnitude_h float,
                is_potentially_hazardous_asteroid boolean
            ) 
        """
        conn.execute(table_query)
        conn.execute(f"copy {table_name} from ?", [str(asteroids_file)])
```

Теперь можно выполнить пайплайн для конкретной даты.

### Проверка данных

Чтобы убедиться, что всё загрузилось правильно, подключись к базе данных DuckDB с помощью [DuckDB CLI](https://duckdb.org/docs/stable/clients/cli/overview.html) и выполни запрос к только что созданной таблице.

```bash
> duckdb data/staging/data.duckdb
D SELECT * FROM raw_asteroid_data;
┌─────────┬───────────────────────┬──────────────────────┬───────────────────────────────────┐
│   id    │         name          │ absolute_magnitude_h │ is_potentially_hazardous_asteroid │
│ varchar │        varchar        │        float         │              boolean              │
├─────────┼───────────────────────┼──────────────────────┼───────────────────────────────────┤
│ 2004034 │ 4034 Vishnu (1986 PA) │                18.49 │ true                              │
└─────────┴───────────────────────┴──────────────────────┴───────────────────────────────────┘
```

{% /reading_section %}

## Запуск заданий API {% #5-triggering-api-jobs %}

{% reading_section mode="original" %}

Мы следуем тому же шаблону, что и в предыдущем уроке: построили пайплайн, который можно запускать по необходимости для загрузки данных в DuckDB. Однако во многих случаях нужно автоматизировать этот процесс, чтобы поддерживать актуальность данных без ручного вмешательства.

Поскольку всё, что мы построили, привязано ко времени и ежедневному извлечению данных, наиболее подходящий способ автоматизации пайплайна — использование расписания.

Начнём с создания простого задания, включающего три определённых нами ассета. Затем добавим ежедневное расписание для его автоматического запуска:

```python
# src/dagster_and_etl/defs/jobs.py
...

asteroid_job = dg.define_asset_job(
    name="asteroid_job",
    selection=[
        assets.asteroids,
        assets.asteroids_file,
        assets.duckdb_table,
    ],
)
```

В расписании используем только что определённое задание. Первый вопрос — когда должно выполняться расписание? Поскольку ассеты предназначены для обработки данных предыдущего дня, разумно запускать расписание рано утром, когда день уже полностью завершился, например около 6:00.

Мы избегаем запуска слишком близко к полуночи, чтобы данные успели поступить в полном объёме. Как и в любых рабочих процессах на основе API, перед окончательным выбором времени необходимо понимать поведение и задержки конкретного источника данных.

Это расписание будет похоже на написанные ранее, с одним ключевым отличием: оно должно передавать конфигурацию запуска заданию. К счастью, Dagster предоставляет доступ к времени выполнения расписания, которое можно использовать для динамического формирования даты в конфигурации запуска.

Добавь следующее расписание в файл `schedules.py`:

```python
# src/dagster_and_etl/defs/schedules.py
@dg.schedule(job=asteroid_job, cron_schedule="0 6 * * *")
def date_range_schedule(context):
    scheduled_date = context.scheduled_execution_time.strftime("%Y-%m-%d")

    return dg.RunRequest(
        run_config={
            "ops": {
                "asteroids": {
                    "config": {
                        "date": scheduled_date,
                    },
                },
            },
        },
    )
```

Теперь пайплайн автоматизирован и будет выполняться каждое утро, получая данные за предыдущий день.

{% /reading_section %}

{% reading_section mode="simple" %}

Job выбирает нужные ассеты, а расписание или сенсор определяет момент запуска. Не нужно запускать весь граф ради обновления одного API.

**Примеры и практические шаги**

Начнём с создания простого задания, включающего три определённых нами ассета. Затем добавим ежедневное расписание для его автоматического запуска:

```python
# src/dagster_and_etl/defs/jobs.py
...

asteroid_job = dg.define_asset_job(
    name="asteroid_job",
    selection=[
        assets.asteroids,
        assets.asteroids_file,
        assets.duckdb_table,
    ],
)
```

Добавь следующее расписание в файл `schedules.py`:

```python
# src/dagster_and_etl/defs/schedules.py
@dg.schedule(job=asteroid_job, cron_schedule="0 6 * * *")
def date_range_schedule(context):
    scheduled_date = context.scheduled_execution_time.strftime("%Y-%m-%d")

    return dg.RunRequest(
        run_config={
            "ops": {
                "asteroids": {
                    "config": {
                        "date": scheduled_date,
                    },
                },
            },
        },
    )
```

Теперь пайплайн автоматизирован и будет выполняться каждое утро, получая данные за предыдущий день.

{% /reading_section %}

## Backfill данных из API {% #6-backfilling-from-apis %}

{% reading_section mode="original" %}

Наш ETL-пайплайн настроен на постоянную загрузку новых данных из API. Но что насчёт исторических данных? Набор данных NASA охватывает несколько лет, и мы можем захотеть загрузить всю историю в наше хранилище данных.

Лучшая стратегия в этом случае — воспользоваться уже знакомой возможностью Dagster: партициями. Разделив данные по датам, можно использовать встроенную функциональность backfill в Dagster для запуска заданий, обрабатывающих определённые диапазоны дат. Это гораздо более удобный и управляемый подход, чем написание собственных скриптов или запуск огромного монолитного процесса, перебирающего результаты API за несколько лет.

Для начала определим дневные партиции пайплайна загрузки данных об астероидах. Это позволит выполнять backfill по одному дню и отслеживать прогресс за весь исторический период:

```python
nasa_partitions_def = dg.DailyPartitionsDefinition(
    start_date="2025-04-01",
)
```

Далее обновим ассет `asteroids`, чтобы он использовал партицию вместо конфигурации запуска. Для этого создадим отдельный ассет.

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    kinds={"nasa"},
    partitions_def=nasa_partitions_def,
)
def asteroids_partition(
    context: dg.AssetExecutionContext,
    nasa: NASAResource,
) -> list[dict]:
    anchor_date = datetime.datetime.strptime(context.partition_key, "%Y-%m-%d")
    start_date = (anchor_date - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    return nasa.get_near_earth_asteroids(
        start_date=start_date,
        end_date=context.partition_key,
    )
```

Этот ассет возвращает исходные данные об астероидах за дату своей партиции. В полноценном пайплайне нужно добавить нижестоящие ассеты, принимающие `asteroids_partition` на вход и записывающие данные сначала в файл, а затем в DuckDB, по аналогии с ассетами `asteroids_file` и `duckdb_table` из предыдущей части урока. Пока сосредоточимся на одном партиционированном ассете, чтобы показать, как работают backfill и повторные попытки с партициями.

### Ограничения частоты запросов

Ещё одна причина, по которой партиции хорошо подходят для backfill через API, — ограничения частоты запросов (rate limits). API, особенно возвращающие большие объёмы данных, часто устанавливают ограничения для предотвращения чрезмерной нагрузки на свои системы.

Хотя партиции не устраняют ограничения частоты запросов, они значительно упрощают отслеживание прогресса и восстановление после сбоев. Поскольку каждая партиция представляет отдельное временное окно (например, один день), при ошибке запроса из-за превышения лимита затрагивается только эта партиция. Это позволяет не терять результат всего задания и повторно запускать только завершившиеся ошибкой партиции вместо перезапуска всей загрузки. Кроме того, при необходимости проще ограничивать частоту или разносить запуски во времени.

Как мог бы выглядеть наш `NASAResource`, если добавить в него функциональность ограничения частоты запросов?

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/resources.py
import dagster as dg
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class NASAResource(dg.ConfigurableResource):
    api_key: str

    def get_near_earth_asteroids(self, start_date: str, end_date: str):
        url = "https://api.nasa.gov/neo/rest/v1/feed"
        params = {
            "start_date": start_date,
            "end_date": end_date,
            "api_key": self.api_key,
        }

        # Retries
        session = requests.Session()
        retries = Retry(
            total=5,
            backoff_factor=0.5,
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["GET"]
        )
        adapter = HTTPAdapter(max_retries=retries)
        session.mount("https://", adapter)

        resp = session.get(url, params=params)
        return resp.json()["near_earth_objects"][start_date]
```

{% /reading_section %}

{% reading_section mode="simple" %}

Если пропущены исторические даты, можно выбрать диапазон партиций и выполнить backfill. Помни об ограничениях API: несколько запросов за разные периоды не должны перегрузить сервис.

**Примеры и практические шаги**

Для начала определим дневные партиции пайплайна загрузки данных об астероидах. Это позволит выполнять backfill по одному дню и отслеживать прогресс за весь исторический период:

```python
nasa_partitions_def = dg.DailyPartitionsDefinition(
    start_date="2025-04-01",
)
```

Далее обновим ассет `asteroids`, чтобы он использовал партицию вместо конфигурации запуска. Для этого создадим отдельный ассет.

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    kinds={"nasa"},
    partitions_def=nasa_partitions_def,
)
def asteroids_partition(
    context: dg.AssetExecutionContext,
    nasa: NASAResource,
) -> list[dict]:
    anchor_date = datetime.datetime.strptime(context.partition_key, "%Y-%m-%d")
    start_date = (anchor_date - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    return nasa.get_near_earth_asteroids(
        start_date=start_date,
        end_date=context.partition_key,
    )
```

Этот ассет возвращает исходные данные об астероидах за дату своей партиции. В полноценном пайплайне нужно добавить нижестоящие ассеты, принимающие `asteroids_partition` на вход и записывающие данные сначала в файл, а затем в DuckDB, по аналогии с ассетами `asteroids_file` и `duckdb_table` из предыдущей части урока. Пока сосредоточимся на одном партиционированном ассете, чтобы показать, как работают backfill и повторные попытки с партициями.

### Ограничения частоты запросов

Как мог бы выглядеть наш `NASAResource`, если добавить в него функциональность ограничения частоты запросов?

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/resources.py
import dagster as dg
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class NASAResource(dg.ConfigurableResource):
    api_key: str

    def get_near_earth_asteroids(self, start_date: str, end_date: str):
        url = "https://api.nasa.gov/neo/rest/v1/feed"
        params = {
            "start_date": start_date,
            "end_date": end_date,
            "api_key": self.api_key,
        }

        # Retries
        session = requests.Session()
        retries = Retry(
            total=5,
            backoff_factor=0.5,
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["GET"]
        )
        adapter = HTTPAdapter(max_retries=retries)
        session.mount("https://", adapter)

        resp = session.get(url, params=params)
        return resp.json()["near_earth_objects"][start_date]
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
