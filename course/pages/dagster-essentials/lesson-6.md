---
title: 'Урок 6: Ресурсы'
module: 'dagster_essentials'
lesson: '6'
---

# Урок 6: Ресурсы

[К оглавлению курса](/dagster-essentials)

## Содержание

- [Обзор](#0-overview)
- [Что такое ресурс?](#1-whats-a-resource)
- [Настройка ресурса базы данных](#2-setting-up-a-database-resource)
- [Использование ресурсов в ассетах](#3-using-resources-in-assets)
- [Практика: рефакторинг ассетов для использования ресурсов](#4-coding-practice-refactoring-assets)
- [Анализ использования ресурсов через интерфейс Dagster](#5-analyzing-resources-dagster-ui)
- [Итоги урока](#6-recap)

## Обзор {% #0-overview %}

В предыдущих уроках ты познакомился с ассетами, научился связывать их для представления пайплайна данных и запускать их материализацию.

Dagster служит единым окном для наблюдения за всеми пайплайнами данных в организации. Для этого Dagster должен знать о сервисах и системах, используемых в твоих пайплайнах, например об облачном хранилище или хранилище данных. В этом уроке мы покажем, как этого добиться с помощью лучших практик разработки программного обеспечения.

В частности, мы сосредоточимся на принципе **Don't Repeat Yourself (DRY)** — «не повторяйся». Согласно этому принципу, разработчики должны определять каждую часть функциональности только один раз, сокращая дублирование и избыточность. Осознанное применение DRY помогает уменьшить количество ошибок, облегчить понимание кодовой базы проекта и сделать более прозрачным использование логики и функциональности.

Ещё одна практика разработки, которую поддерживает Dagster, — тестирование в процессе разработки. По мере усложнения пайплайнов создавать и изменять их становится труднее. Тестирование в ходе разработки и наличие отдельного окружения для проверки изменений критически важны для уверенности в коде перед его развёртыванием в рабочей среде. В инженерии данных это традиционно было сложной задачей из-за тесной связи кода и окружения.

В Dagster подключения к базам данных можно заменять подключениями к локальным базам, а внешние подключения настраивать по-разному для каждого окружения. Можно воспроизвести рабочее окружение в среде разработки, чтобы создавать и изменять пайплайны без необходимости полагаться на догадки.

## Что такое ресурс? {% #1-whats-a-resource %}

Ресурсы — это инструменты и сервисы, которые ты используешь для создания ассетов. Для наглядности вернёмся к примеру с печеньем.

При выпечке используются различные кухонные принадлежности и приборы. Для приготовления печенья тебе понадобятся миска и ложка, чтобы смешивать ингредиенты, противень, чтобы разложить печенье, и духовка, чтобы его испечь. Всё это можно считать **ресурсами**.

Если добавить эти ресурсы на нашу кухню, пайплайн приготовления печенья будет выглядеть так:

![Новые ресурсы, выделенные тёмно-зелёным цветом, добавлены в пайплайн приготовления печенья](/images/dagster-essentials/lesson-6/resources-not-dry-ru.svg)

В данном случае миска и ложка, противень и духовка многократно используются разными ассетами. Не только сложно определить, сколько раз понадобится противень или какие ассеты требуют духовку, но и возникает **дублирование**. Вместо нескольких экземпляров каждого ресурса можно иметь по одному и использовать их повторно.

Если изменить подход в соответствии с принципом DRY, можно упростить пайплайн и централизовать конфигурацию. Для этого определим ресурсы в одном месте и добавим ссылки на них там, где они используются:

![Пайплайн, построенный по принципу DRY, прост и эффективен](/images/dagster-essentials/lesson-6/cookie-resources-dry-ru.svg)

---

### Ресурсы в Dagster

Как и выпечка, построение пайплайнов данных требует ресурсов. Например, простой ETL-пайплайн (Extract, Transform, Load — извлечение, преобразование и загрузка) получает данные из API, загружает их в базу данных и обновляет дашборд. Такой пайплайн может использовать следующие внешние инструменты и сервисы:

- API, из которого получаются данные.
- Бакет AWS S3, в котором сохраняется ответ API.
- Учётную запись Snowflake, Databricks или BigQuery, в которую загружаются данные.
- BI-инструмент, в котором создан дашборд.

Всё перечисленное — ресурсы. В инженерии данных ресурсами называют внешние сервисы, инструменты и хранилища, используемые для выполнения работы. Оркестратор данных должен знать, какие инструменты используются, где и каким образом.

Поэтому ресурсы Dagster помогают стандартизировать подключения к этим инструментам и интеграции с ними. В интерфейсе Dagster также можно увидеть, где и как используются и настраиваются ресурсы.

В этом уроке ты немного отрефакторишь существующий проект, чтобы управлять подключениями к DuckDB с помощью ресурса.

## Настройка ресурса базы данных {% #2-setting-up-a-database-resource %}

На протяжении курса ты использовал DuckDB для хранения и преобразования данных. Каждый раз, когда DuckDB использовалась в ассете, требовалось установить подключение к ней. Например:

```python
# src/dagster_essentials/defs/assets/trips.py
@dg.asset(
    deps=["taxi_trips_file"],
)
def taxi_trips() -> None:
    ...
    conn = backoff(
        fn=duckdb.connect,
        retry_on=(RuntimeError, duckdb.IOException),
        kwargs={
            "database": os.getenv("DUCKDB_DATABASE"),
        },
        max_retries=10,
    )
    ...
```

Каждый ассет, выполняющий запросы к DuckDB, содержит строку `duckdb.connect`. Как уже отмечалось, с ростом проекта такой код становится хрупким и подверженным ошибкам: увеличивается число использующих его ассетов или сложность подключений, например к MotherDuck, определённому бакету S3, либо возникает необходимость загрузить расширение. В частности, проблема затрагивает следующие ассеты:

- `taxi_zones`
- `taxi_trips`
- `manhattan_stats`
- `trips_by_week`

Воспользуемся ресурсом Dagster для управления этим подключением и его совместного использования всеми соответствующими ассетами.

---

### Определение ресурса

С помощью `dg` можно создать каркас ресурса примерно так же, как мы создавали каркасы ассетов в уроке 3.

```bash
dg scaffold defs dagster.resources resources.py
```

Эта команда добавляет файл `resources.py` внутри модуля `dagster_essentials`.

```
.
└── src
    └── dagster_essentials
        └── defs
            └── resources.py
```

В только что созданный файл добавь следующий код:

```python
# src/dagster_essentials/defs/resources.py
from dagster_duckdb import DuckDBResource


database_resource = DuckDBResource(
    database="data/staging/data.duckdb"
)
```

Этот фрагмент кода импортирует ресурс `DuckDBResource` из библиотеки интеграции Dagster `dagster_duckdb`. Затем создаётся экземпляр этого ресурса и сохраняется в переменной `database_resource`.

---

### Использование переменных окружения

При работе в разных окружениях или с конфиденциальными значениями, такими как пароли, переменные окружения представляют собой стандартный способ хранения конфигурации и учётных данных. Переменные окружения не являются особенностью Python: это значения, хранящиеся вне программного обеспечения и используемые внутри него. Для знакомства с переменными окружения в Python прочитай [эту статью в нашем блоге](https://dagster.io/blog/python-environment-variables).

При настройке ресурсов рекомендуется загружать конфигурацию и секреты в программы из переменных окружения. Ты уже следовал этому подходу, используя `os.getenv` для получения переменных окружения из файла `.env`, входящего в состав проекта. Файл `.env` — распространённый способ определения переменных окружения на уровне проекта. Его **не следует** добавлять в git, поскольку такие файлы часто содержат пароли и конфиденциальную информацию.

Однако в этом проекте файл `.env` содержит только одну переменную окружения: `DUCKDB_DATABASE`. В ней задан путь к файлу базы данных DuckDB — `data/staging/data.duckdb`. Упростим код с помощью вспомогательного класса Dagster `EnvVar`.

В файле `resources.py` замени значение параметра `database` на `EnvVar`, как показано ниже:

```python
# src/dagster_essentials/defs/resources.py
from dagster_duckdb import DuckDBResource
import dagster as dg

database_resource = DuckDBResource(
    database=dg.EnvVar("DUCKDB_DATABASE")      # replaced with environment variable
)
```

`EnvVar` похож на метод `os.getenv`, который ты использовал ранее, но есть важное различие при конфигурировании ресурса:

- `EnvVar` получает значение переменной окружения **при запуске выполнения**.
- `os.getenv`, вызванный в определении ресурса, получает значение переменной окружения **при загрузке расположения кода**.

Используя `EnvVar` вместо `os.getenv`, можно динамически изменять конфигурацию ресурса. Например, изменить используемую базу DuckDB без перезапуска веб-сервера Dagster, если новое значение доступно окружению процесса выполнения.

---

### Обновление объекта Definitions

В предыдущем уроке ты узнал, что такое расположения кода, как они работают и как объединять ассеты и другие определения Dagster с помощью объекта `Definitions`.

Ты видел, что при создании каркаса проекта с помощью `dg` объект `Definitions` автоматически загружает ассеты внутри модуля. То же самое справедливо для ресурсов, однако в файл `resources.py` необходимо внести ещё одно изменение.

1. Добавь в файл `resources.py` следующий код:

   ```python
   # src/dagster_essentials/defs/resources.py
   ...

   @dg.definitions
   def resources() -> dg.Definitions:
       return dg.Definitions(resources={"database": database_resource})
   ```

   Это сообщает Dagster, как сопоставлять ресурсы с конкретными именами ключей. В данном случае только что определённый ресурс `database_resource` сопоставляется с ключом `database`.

   Теперь файл `resources.py` должен выглядеть так:

   ```python
   # src/dagster_essentials/defs/resources.py
   from dagster_duckdb import DuckDBResource
   import dagster as dg

   database_resource = DuckDBResource(
       database=dg.EnvVar("DUCKDB_DATABASE")
   )

   @dg.definitions
   def resources() -> dg.Definitions:
       return dg.Definitions(resources={"database": database_resource})
   ```

2. В интерфейсе Dagster нажми **Deployment**.

3. На вкладке **Code locations** нажми кнопку **Reload** рядом с расположением кода `dagster_essentials`.

4. Нажми на расположение кода, чтобы открыть его.

5. На открывшейся странице расположения кода перейди на вкладку **Definitions**.

6. Нажми **Resources** на левой боковой панели и выбери ресурс с именем **database**.

   Обрати внимание, что вкладка **Uses** вверху пока показывает **0**. Ресурс уже определён и загружен, но ни один из ассетов в расположении кода пока его не использует.

Теперь, когда ресурс настроен, пора использовать его в проекте. В следующем разделе ты узнаешь, как отрефакторить ассеты для работы с ресурсами.

## Использование ресурсов в ассетах {% #3-using-resources-in-assets %}

Теперь, когда ресурс определён, отрефакторим ассет `taxi_trips`, чтобы использовать его.

Для начала сравним код до и после изменения.

---

### До добавления ресурса

Следующий код показывает, как сейчас выглядит ассет `taxi_trips` без использования ресурса:

```python
# src/dagster_essentials/defs/assets/trips.py
import requests
import duckdb
import os
from dagster_essentials.defs.assets import constants
import dagster as dg

... # other assets

@dg.asset(
    deps=["taxi_trips_file"],
)
def taxi_trips() -> None:
    query = """
        create or replace table taxi_trips as (
          select
            VendorID as vendor_id,
            PULocationID as pickup_zone_id,
            DOLocationID as dropoff_zone_id,
            RatecodeID as rate_code_id,
            payment_type as payment_type,
            tpep_dropoff_datetime as dropoff_datetime,
            tpep_pickup_datetime as pickup_datetime,
            trip_distance as trip_distance,
            passenger_count as passenger_count,
            total_amount as total_amount
          from 'data/raw/taxi_trips_2023-03.parquet'
        );
    """

    conn = backoff(
        fn=duckdb.connect,
        retry_on=(RuntimeError, duckdb.IOException),
        kwargs={
            "database": os.getenv("DUCKDB_DATABASE"),
        },
        max_retries=10,
    )
    conn.execute(query)
```

---

### После добавления ресурса

После добавления ресурса ассет `taxi_trips` выглядит следующим образом.

```python
# src/dagster_essentials/defs/assets/trips.py
import requests
from dagster_duckdb import DuckDBResource
from dagster_essentials.defs.assets import constants
import dagster as dg

... # other assets

@dg.asset(
    deps=["taxi_trips_file"],
)
def taxi_trips(database: DuckDBResource) -> None:
    query = """
        create or replace table taxi_trips as (
          select
            VendorID as vendor_id,
            PULocationID as pickup_zone_id,
            DOLocationID as dropoff_zone_id,
            RatecodeID as rate_code_id,
            payment_type as payment_type,
            tpep_dropoff_datetime as dropoff_datetime,
            tpep_pickup_datetime as pickup_datetime,
            trip_distance as trip_distance,
            passenger_count as passenger_count,
            total_amount as total_amount
          from 'data/raw/taxi_trips_2023-03.parquet'
        );
    """

    with database.get_connection() as conn:
        conn.execute(query)
```

Чтобы отрефакторить `taxi_trips` для использования ресурса `database`, необходимо было:

1. Заменить импорт `duckdb` на `from dagster_duckdb import DuckDBResource`, чтобы добавить аннотации типов в проект Dagster.
2. Обновить определение функции ассета `taxi_trips`, добавив параметр `database: DuckDBResource`. Эта аннотация типа нужна, чтобы Dagster понимал, что зависимость является ресурсом, а не ассетом.
3. Заменить строки, устанавливающие подключение к DuckDB и выполняющие запрос:

   ```python
   conn = backoff(
       fn=duckdb.connect,
       retry_on=(RuntimeError, duckdb.IOException),
       kwargs={
           "database": os.getenv("DUCKDB_DATABASE"),
       },
       max_retries=10,
   )
   conn.execute(query)
   ```

   На следующие строки, использующие ресурс `database`:

   ```python
   with database.get_connection() as conn:
       conn.execute(query)
   ```

   Обрати внимание, что больше не нужно использовать функцию `backoff`. Ресурс Dagster `DuckDBResource` берёт эту функциональность на себя.

---

### Перед продолжением

Прежде чем двигаться дальше, убедись, что ты:

1. Обновил файл `defs/assets/trips.py`, добавив отрефакторенный код ассета `taxi_trips`.
2. Перезагрузил определения в интерфейсе Dagster.
3. Повторно материализовал ассет `taxi_trips`.

## Практика: рефакторинг ассетов для использования ресурсов {% #4-coding-practice-refactoring-assets %}

Следующие ассеты используют базу данных DuckDB:

- `taxi_zones`
- `manhattan_stats`
- `trips_by_week`

Обнови эти ассеты, чтобы они использовали `DuckDBResource`.

---

### Проверь свою работу

Обновлённые ассеты должны выглядеть примерно как в следующих фрагментах кода. Нажми **Посмотреть ответ**, чтобы посмотреть ответы.

В оставшейся части курса мы будем предполагать, что твой код выглядит как приведённый ниже. Если твой вариант отличается от предоставленных решений, приведи код в соответствие с ответами и повторно материализуй эти ассеты, чтобы подготовиться к следующей части урока.

#### В файле assets/trips.py:

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
@dg.asset(
    deps=["taxi_zones_file"],
)
def taxi_zones(database: DuckDBResource) -> None:
    """
      The raw taxi zones dataset, loaded into a DuckDB database.
    """

    query = f"""
      create or replace table zones as (
        select
          LocationID as zone_id,
          zone,
          borough,
          the_geom as geometry
        from '{constants.TAXI_ZONES_FILE_PATH}'
      );
    """

    with database.get_connection() as conn:
        conn.execute(query)
```

#### В файле assets/metrics.py:

Обнови импорты в файле `defs/assets/metrics.py` следующим образом:

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/metrics.py
from datetime import datetime, timedelta

import dagster as dg
from dagster_duckdb import DuckDBResource
import geopandas as gpd
import pandas as pd
import matplotlib.pyplot as plt

from dagster_essentials.defs.assets import constants
```

Обнови ассет `manhattan_stats`:

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/metrics.py
@dg.asset(
    deps=["taxi_trips", "taxi_zones"]
)
def manhattan_stats(database: DuckDBResource) -> None:
    """
      Metrics on taxi trips in Manhattan
    """

    query = """
      select
        zones.zone,
        zones.borough,
        zones.geometry,
        count(1) as num_trips,
      from trips
      left join zones on trips.pickup_zone_id = zones.zone_id
      where geometry is not null
      group by zone, borough, geometry
    """

    with database.get_connection() as conn:
        trips_by_zone = conn.execute(query).fetch_df()

    trips_by_zone["geometry"] = gpd.GeoSeries.from_wkt(trips_by_zone["geometry"])
    trips_by_zone = gpd.GeoDataFrame(trips_by_zone)

    with open(constants.MANHATTAN_STATS_FILE_PATH, 'w') as output_file:
        output_file.write(trips_by_zone.to_json())
```

Обнови ассет `trips_by_week`:

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/metrics.py
@dg.asset(
    deps = ["taxi_trips"]
)
def trips_by_week(database: DuckDBResource) -> None:

    current_date = datetime.strptime("2023-01-01", constants.DATE_FORMAT)
    end_date = datetime.now()

    result = pd.DataFrame()

    while current_date < end_date:
        current_date_str = current_date.strftime(constants.DATE_FORMAT)
        query = """
          select
            vendor_id, total_amount, trip_distance, passenger_count
          from trips
          where pickup_datetime >= ? and pickup_datetime < ?::date + interval '1 week'
        """

        with database.get_connection() as conn:
            data_for_week = conn.execute(
                query, [current_date_str, current_date_str]
            ).fetch_df()

        aggregate = data_for_week.agg({
            "vendor_id": "count",
            "total_amount": "sum",
            "trip_distance": "sum",
            "passenger_count": "sum"
        }).rename({"vendor_id": "num_trips"}).to_frame().T # type: ignore

        aggregate["period"] = current_date

        result = pd.concat([result, aggregate])

        current_date += timedelta(days=7)

    # clean up the formatting of the dataframe
    result['num_trips'] = result['num_trips'].astype(int)
    result['passenger_count'] = result['passenger_count'].astype(int)
    result['total_amount'] = result['total_amount'].round(2).astype(float)
    result['trip_distance'] = result['trip_distance'].round(2).astype(float)
    result = result[["period", "num_trips", "total_amount", "trip_distance", "passenger_count"]]
    result = result.sort_values(by="period")

    result.to_csv(constants.TRIPS_BY_WEEK_FILE_PATH, index=False)
```

## Анализ использования ресурсов через интерфейс Dagster {% #5-analyzing-resources-dagster-ui %}

Ранее мы кратко упоминали вкладку **Resources** на странице **Overview**. Мы уделили ей немного времени, поскольку до этого она не приносила пользы. Теперь, когда ассеты используют ресурс базы данных, с её помощью можно подробнее изучить свои ресурсы.

{% table %}

- Открытие вкладки Resources

---

- {% width="60%" %}

  1. В интерфейсе Dagster нажми **Deployment**, затем выбери расположение кода `dagster_essentials`.
  2. Далее перейди на вкладку **Definitions**, затем выбери **Resources** на боковой панели навигации.
  3. В столбце **Name** нажми на `database`. Теперь, когда ассеты обновлены для использования ресурса `database`, столбец **Uses** показывает **4**.

- ![Вкладка Resources для расположения кода dagster_university](/images/dagster-essentials/lesson-6/resources-tab-2.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр сведений о ресурсе

---

- {% width="60%" %}
  Эта страница содержит подробные сведения о ресурсе, например его тип и конфигурацию.

- ![Вкладка Configuration страницы сведений о ресурсе](/images/dagster-essentials/lesson-6/resource-details.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр использования ресурса

---

- {% width="60%" %}
  Нажми вкладку **Uses**, чтобы просмотреть информацию об ассетах, использующих этот ресурс.

  Эта страница важна для понимания того, какие ресурсы доступны и как они используются. Типичные сценарии применения этой информации:

  - Определение возможных последствий миграции базы данных.
  - Исследование роста стоимости сервисов и поиск причины увеличения расходов.

- ![Вкладка Uses страницы сведений о ресурсе](/images/dagster-essentials/lesson-6/resource-uses-tab.png) {% rowspan=2 %}

{% /table %}

## Итоги урока {% #6-recap %}

Dagster предоставляет множество готовых ресурсов и интеграций. Однако для использования своих инструментов в Dagster библиотека интеграции не обязательна.

Можно передать произвольный объект или подключение в объект `Definitions` своего расположения кода и добавить его как ресурс. Для обычного объекта потребуется указать `ResourceParam[<ClassName>]` в аннотации типа аргумента функции ассета, чтобы Dagster понимал, что имеется в виду ресурс.

Подробнее обо всех интеграциях Dagster можно узнать в [документации Dagster](https://docs.dagster.io/integrations).

{% callout %}

> ‼️ Прежде чем продолжать, обязательно приведи свой код в соответствие с ответом на практическое задание!

{% /callout %}

---

[← Урок 5: Definitions и расположения кода](/dagster-essentials/lesson-5) · [К оглавлению курса](/dagster-essentials) · [Урок 7: Расписания →](/dagster-essentials/lesson-7)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
