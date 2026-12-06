---
title: 'Урок 4: Зависимости ассетов'
module: 'dagster_essentials'
lesson: '4'
readingMode: true
---

# Урок 4: Зависимости ассетов

[К оглавлению курса](/dagster-essentials)

## Содержание

- [Обзор](#0-overview)
- [Что такое зависимость?](#1-whats-a-dependency)
- [Ассеты и вычисления в базе данных](#2-assets-and-database-execution)
- [Загрузка данных в базу данных](#3-loading-data-into-a-database)
- [Практика: создание ассета taxi_zones](#4-coding-practice-taxi-zones-asset)
- [Ассеты с вычислениями в оперативной памяти](#5-assets-with-in-memory-computations)
- [Практика: создание ассета trips_by_week](#6-coding-practice-trips-by-week-asset)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

В предыдущем уроке ты узнал, что такое ассет, и применил эти знания для создания первых ассетов в Dagster. Теперь ты узнаешь, как расширить проект Dagster и построить пайплайн данных.

Пайплайны данных — это цепочки событий, создающие ассеты данных. Как было показано в [уроке 1](https://www.notion.so/Lesson-1-Introduction-43c6dcd35f6b4a6bb0729d3fd185ce88?pvs=21), Dagster позволяет эффективно создавать пайплайны данных, производящие несколько ассетов.

Теперь ты построишь полноценный пайплайн данных, который:

- Загружает скачанные файлы в базу данных.
- Объединяет и агрегирует данные, вычисляя показатели поездок на такси.
- Визуализирует эти показатели и сохраняет отчёт.

В процессе ты научишься определять зависимости между ассетами в Dagster для построения пайплайнов.

{% /reading_section %}

{% reading_section mode="simple" %}

Два скачанных файла ещё не отчёт. Чтобы получить полезную статистику, их надо загрузить в базу, объединить, посчитать показатели и нарисовать карту. В этом уроке мы добавим новые ассеты, связанные с уже созданными. Dagster сможет показать последовательность преобразований и запускать их в правильном порядке.

{% /reading_section %}

## Что такое зависимость? {% #1-whats-a-dependency %}

{% reading_section mode="original" %}

**Зависимость** — это связь между ассетами. Ассеты в этой связи могут быть:

- **Нижестоящими (downstream)** — ассет зависит от другого ассета.
- **Вышестоящими (upstream)** — другой ассет зависит от данного ассета.

Для наглядности рассмотрим часть пайплайна приготовления печенья.

{% table %}

- {% width="60%; fixed" %}
  В этом примере **мука**, **тесто для печенья** и **печенье** — наши ассеты. Разберём, что происходит:

  - Для приготовления **теста для печенья** требуется **мука**. Поэтому **тесто для печенья** является нижестоящим ассетом относительно **муки**, то есть зависит от неё.
  - Для приготовления **печенья** требуется **тесто для печенья**. Поэтому **тесто для печенья** является вышестоящим ассетом относительно **печенья**, то есть его зависимостью.

- ![Пайплайн приготовления печенья с обозначениями типов зависимостей](/images/dagster-essentials/lesson-4/cookie-dependencies-ru.svg) {% rowspan=2 %}

---

- {% width="60%" %}
  Другой способ описать зависимости — использовать термины **родитель (parent)**, **потомок (child)** и **предок (ancestor)**. Ещё раз рассмотрим пайплайн приготовления печенья. Поскольку эти термины определяются относительно конкретного ассета, рассмотрим их с точки зрения ассета **печенье**.

  - **Дочерний ассет** является нижестоящим относительно своего _родительского_ ассета. В этом примере **печенье** — дочерний ассет относительно своего родителя, **теста для печенья**.
  - **Предок** — родитель родительского ассета. В этом примере **мука** — предок **печенья**, поскольку **мука** является родителем **теста для печенья**, которое, в свою очередь, является родителем **печенья**.

- ![Обозначения зависимостей относительно ассета «печенье»](/images/dagster-essentials/lesson-4/parent-child-ancestor-ru.svg) {% rowspan=2 %}

{% /table %}

{% /reading_section %}

{% reading_section mode="simple" %}

Если таблица trips получается из файла taxi_trips_file, бессмысленно пытаться создать таблицу до появления файла. Такую связь называют зависимостью. Файл — upstream относительно таблицы, таблица — downstream относительно файла. В графе стрелка идёт от источника данных к результату.

Можно объявить зависимость параметром функции (когда нужно получить значение через IO manager) или через deps (когда код сам читает файл или базу). Объявление deps задаёт связь и порядок, но не передаёт содержимое файла автоматически. Это особенно важно для SQL.

**Практические материалы**

{% table %}

- {% width="60%; fixed" %}
  В этом примере **мука**, **тесто для печенья** и **печенье** — наши ассеты. Разберём, что происходит:

  - Для приготовления **теста для печенья** требуется **мука**. Поэтому **тесто для печенья** является нижестоящим ассетом относительно **муки**, то есть зависит от неё.
  - Для приготовления **печенья** требуется **тесто для печенья**. Поэтому **тесто для печенья** является вышестоящим ассетом относительно **печенья**, то есть его зависимостью.

- ![Пайплайн приготовления печенья с обозначениями типов зависимостей](/images/dagster-essentials/lesson-4/cookie-dependencies-ru.svg) {% rowspan=2 %}

---

- {% width="60%" %}
  Другой способ описать зависимости — использовать термины **родитель (parent)**, **потомок (child)** и **предок (ancestor)**. Ещё раз рассмотрим пайплайн приготовления печенья. Поскольку эти термины определяются относительно конкретного ассета, рассмотрим их с точки зрения ассета **печенье**.

  - **Дочерний ассет** является нижестоящим относительно своего _родительского_ ассета. В этом примере **печенье** — дочерний ассет относительно своего родителя, **теста для печенья**.
  - **Предок** — родитель родительского ассета. В этом примере **мука** — предок **печенья**, поскольку **мука** является родителем **теста для печенья**, которое, в свою очередь, является родителем **печенья**.

- ![Обозначения зависимостей относительно ассета «печенье»](/images/dagster-essentials/lesson-4/parent-child-ancestor-ru.svg) {% rowspan=2 %}

{% /table %}

{% /reading_section %}

## Ассеты и вычисления в базе данных {% #2-assets-and-database-execution %}

{% reading_section mode="original" %}

В конце предыдущего урока ты создал два независимых ассета: `taxi_trips_file` в ходе урока и `taxi_zones_file` в разделе **Практическое задание**. В этом разделе ты создашь дополнительные ассеты, зависящие от них.

Прежде чем выполнять какие-либо операции с этими файлами, загрузим их в базу данных для эффективной обработки и хранения. К счастью, в исходном шаблоне проекта уже установлена DuckDB.

DuckDB обладает рядом возможностей, упрощающих загрузку данных, например позволяет выполнять запросы непосредственно к файлам. Чтобы загрузить файл `taxi_trips` в базу DuckDB, можно выполнить следующий SQL-запрос:

```sql
create or replace table trips as (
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
```

Пока не беспокойся о том, как выполнить этот запрос. Мы разберём это в следующем разделе.

{% /reading_section %}

{% reading_section mode="simple" %}

Большие данные необязательно выгружать в Python, чтобы обработать: база умеет это делать сама. В нашем проекте DuckDB читает Parquet и выполняет SQL. Python задаёт запрос, а результатом ассета становится таблица в базе. Dagster управляет запуском, но не исполняет SQL вместо DuckDB.

Такой подход удобен, когда данные уже лежат в хранилище и вычисления лучше выполнить рядом с ними.

**Практические материалы**

```sql
create or replace table trips as (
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
```

{% /reading_section %}

## Загрузка данных в базу данных {% #3-loading-data-into-a-database %}

{% reading_section mode="original" %}

Теперь, когда у тебя есть запрос, создающий ассет, воспользуемся Dagster для управления его материализацией. Когда Dagster управляет определением и материализацией ассетов данных, легко определить, когда изменяется таблица и сколько времени занимает её обновление.

1. В начале файла `trips.py` импортируй `duckdb` и `os` для управления расположением файла базы DuckDB, а также `backoff` из `dagster._utils`, который поможет эффективнее работать с DuckDB:

   ```python
   import duckdb
   import os
   import dagster as dg
   from dagster._utils.backoff import backoff
   ```

2. Скопируй приведённый ниже код в конец файла `trips.py`. Обрати внимание, насколько он похож на код определения ассетов `taxi_trips_file` и `taxi_zones`:

   ```python
   # src/dagster_essentials/defs/assets/trips.py
   @dg.asset(
       deps=["taxi_trips_file"]
   )
   def taxi_trips() -> None:
       """
         The raw taxi trips dataset, loaded into a DuckDB database
       """
       query = """
           create or replace table trips as (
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

   Разберём, что делает этот код:

   1. С помощью декоратора `@dg.asset` создаётся ассет с именем `taxi_trips`.

   2. Через аргумент `deps` ассет `taxi_trips_file` определяется как зависимость ассета `taxi_trips`.

   3. Создаётся переменная `query`, содержащая SQL-запрос. Он создаёт таблицу `trips` на основе данных файла `data/raw/taxi_trips_2023-03.parquet`, который создаётся ассетом `taxi_trips_file`.

   4. Создаётся переменная `conn`, представляющая подключение к базе DuckDB в проекте. Для этого сначала используется вспомогательная функция Dagster `backoff`. Она позволяет повторять попытки подключения, если ресурс DuckDB временно заблокирован другим ассетом. Функция принимает вызываемую функцию (в данном случае метод `.connect` библиотеки `duckdb`), типы ошибок, при которых нужно повторить попытку (`RuntimeError` и `duckdb.IOException`), максимальное число повторных попыток и аргументы метода `.connect`. Здесь передаётся переменная окружения `DUCKDB_DATABASE`, указывающая DuckDB расположение базы данных.

      Переменная окружения `DUCKDB_DATABASE` из файла `.env` проекта имеет значение `data/staging/data.duckdb`. **Примечание:** этот файл был настроен в уроке 2. При необходимости вернись к нему. Если файл настроен неправильно, материализация завершится ошибкой.

   5. Наконец, вызывается метод DuckDB `execute` объекта `conn`, которому передаётся SQL-запрос (`query`). Таким образом, при материализации ассет подключается к базе DuckDB и выполняет запрос из переменной `query`.

3. Сохрани изменения в файле.

4. В интерфейсе Dagster перейди на страницу **Global asset lineage**:

   ![Граф ассетов taxi_trips_file и taxi_zones_file в интерфейсе Dagster](/images/dagster-essentials/lesson-4/asset-graph.png)

   Похоже, возникла проблема: новый ассет `taxi_trips` не отображается. Дело в том, что необходимо перезагрузить Definitions в твоём **code location**, чтобы новый ассет появился.

   Подробнее о code locations поговорим в одном из следующих уроков, а пока можно вручную перезагрузить Definitions, нажав кнопку **Reload Definitions** в правом верхнем углу страницы.

После перезагрузки ассет `taxi_trips` появится на графе ассетов:

![Ассет taxi_trips на графе ассетов в интерфейсе Dagster](/images/dagster-essentials/lesson-4/taxi-trips-in-asset-graph.png)

Обрати внимание на стрелку от файлового ассета `taxi_trips_file` к ассету `taxi_trips`: она обозначает зависимость `taxi_trips` от `taxi_trips_file`.

{% callout %}

> 💡 **Когда нужно перезагружать Definitions?** Если ты установил зависимости командой `pip install -e ".[dev]"`, перезагрузка Definitions потребуется только при добавлении новых ассетов или других объектов Dagster, например расписаний. Благодаря флагу редактируемой установки `-e` Dagster может подхватывать изменения кода функций ассетов без повторной перезагрузки code location.
> {% /callout %}

---

### Материализация пайплайна

Нажми **Materialize all** в правом верхнем углу графа, чтобы создать запуск, материализующий все ассеты. Когда запуск начнётся, нажми ссылку на него в ассете, чтобы открыть страницу **Run details**. Здесь можно наблюдать за выполнением запуска.

На этой странице будут видны все три материализуемых ассета. Ассеты `taxi_trips_file` и `taxi_zones_file` должны материализоваться параллельно, а материализация `taxi_trips` начнётся только после завершения материализации `taxi_trips_file`:

![Временная шкала материализации taxi_trips_file, taxi_zones_file и taxi_trips: первые два ассета выполняются параллельно, а taxi_trips ожидает успешной материализации taxi_trips_file](/images/dagster-essentials/lesson-4/materialization-graph.png)

Это происходит потому, что с помощью аргумента deps= ты указал Dagster, что taxi_trips зависит от taxi_trips_file. В этом запуске ассет taxi_trips ожидает успешной материализации taxi_trips_file, прежде чем начать собственную материализацию.

#### Дополнительно: проверка материализации

Чтобы убедиться в успешной материализации ассета `taxi_trips`, можно обратиться к созданной таблице `trips` в DuckDB. В новом сеансе терминала открой интерактивный интерпретатор Python и выполни следующий код:

```python
import duckdb
conn = duckdb.connect(database="data/staging/data.duckdb") # assumes you're writing to the same destination as specified in .env.example
conn.execute("select count(*) from trips").fetchall()
```

Команда должна успешно выполниться и вернуть количество строк загруженных данных о поездках на такси. Закончив проверку, обязательно останови процесс в терминале перед продолжением, иначе может возникнуть ошибка. Для остановки используй `Control+C` или `Command+C`.

Поздравляем! Ты написал простой пайплайн данных, который получает данные из внешнего источника и загружает их в базу данных.

{% /reading_section %}

{% reading_section mode="simple" %}

Открой trips.py. Добавь импорты duckdb, os и backoff. Создай ассет taxi_trips с зависимостью deps от taxi_trips_file: исходный Parquet мы уже умеем получать. SQL создаёт таблицу trips из файла, а Python открывает подключение к DuckDB и выполняет запрос. backoff помогает повторить подключение при временной ошибке блокировки.

Закрой соединение после использования. Перезагрузи Definitions и материализуй новый ассет. Теперь на графе должен появиться путь от файла к таблице. Посмотри на код и проверь результат в базе: наличие стрелки не означает, что Dagster сам перенёс данные.

**Практические материалы**

```python
import duckdb
import os
import dagster as dg
from dagster._utils.backoff import backoff
```

```python
# src/dagster_essentials/defs/assets/trips.py
@dg.asset(
    deps=["taxi_trips_file"]
)
def taxi_trips() -> None:
    """
      The raw taxi trips dataset, loaded into a DuckDB database
    """
    query = """
        create or replace table trips as (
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

![Граф ассетов taxi_trips_file и taxi_zones_file в интерфейсе Dagster](/images/dagster-essentials/lesson-4/asset-graph.png)

![Ассет taxi_trips на графе ассетов в интерфейсе Dagster](/images/dagster-essentials/lesson-4/taxi-trips-in-asset-graph.png)

![Временная шкала материализации taxi_trips_file, taxi_zones_file и taxi_trips: первые два ассета выполняются параллельно, а taxi_trips ожидает успешной материализации taxi_trips_file](/images/dagster-essentials/lesson-4/materialization-graph.png)

```python
import duckdb
conn = duckdb.connect(database="data/staging/data.duckdb") # assumes you're writing to the same destination as specified in .env.example
conn.execute("select count(*) from trips").fetchall()
```

{% /reading_section %}

## Практика: создание ассета taxi_zones {% #4-coding-practice-taxi-zones-asset %}

{% reading_section mode="original" %}

Применим полученные знания о зависимостях между ассетами, чтобы потренироваться создавать ассет с зависимостями.

В уроке 3 ты создал ассет `taxi_zones_file`, скачивающий CSV с данными о зонах такси Нью-Йорка.

Теперь создай ассет `taxi_zones`, использующий файл, созданный ассетом `taxi_zones_file`, для создания таблицы `zones` в базе DuckDB. В новой таблице должно быть четыре столбца:

- `zone_id` — переименованный столбец `LocationID`.
- `zone`.
- `borough`.
- `geometry` — переименованный столбец `the_geom`.

---

### Проверь свою работу {% #4-coding-practice-taxi-zones-asset-check-answer %}

Созданный ассет должен выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с ассетом ниже и внеси необходимые изменения: в следующих уроках этот ассет будет использоваться в таком виде.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
@dg.asset(
    deps=["taxi_zones_file"]
)
def taxi_zones() -> None:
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

{% /reading_section %}

{% reading_section mode="simple" %}

Ту же операцию нужно выполнить для справочника районов. Создай в trips.py ассет taxi_zones, который зависит от taxi_zones_file, читает CSV и создаёт таблицу zones в DuckDB. Используй путь из constants и тот же способ подключения, что для taxi_trips. Сначала напиши самостоятельно, затем сравни с ответом и материализуй.

Справочник понадобится для объединения с поездками. В таблице должны быть zone_id (из LocationID), zone, borough и geometry (из the_geom).

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
@dg.asset(
    deps=["taxi_zones_file"]
)
def taxi_zones() -> None:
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

{% /reading_section %}

## Ассеты с вычислениями в оперативной памяти {% #5-assets-with-in-memory-computations %}

{% reading_section mode="original" %}

До сих пор при написании ассетов ты управлял вычислениями в базе данных и выполнял простые операции в Python, например скачивание файла. В этом разделе ты научишься с помощью Dagster управлять вычислениями на Python: генерировать и преобразовывать данные и строить отчёт.

#### Создание метрик с помощью ассетов

Управлять всеми ассетами в одном файле становится сложно. Разделим ассеты по назначению и поместим ассеты, предназначенные для анализа, в отдельный файл, отдельно от ассетов загрузки данных.

1. С помощью `dg` создай новый файл для ассетов, вычисляющих метрики:

    ```bash
    dg scaffold defs dagster.asset assets/metrics.py
    ```

2. В начале файла `src/dagster_essentials/defs/assets/metrics.py` добавь следующие импорты:

   ```python
   import dagster as dg

   import matplotlib.pyplot as plt
   import geopandas as gpd

   import duckdb
   import os

   from dagster_essentials.defs.assets import constants
   ```

   Некоторые импорты могут быть тебе незнакомы, но мы рассмотрим их по мере использования.

3. Далее определи ассет `manhattan_stats` и его зависимости. Скопируй следующий код в конец файла `metrics.py`:

   ```python
   @dg.asset(
       deps=["taxi_trips", "taxi_zones"]
   )
   def manhattan_stats() -> None:
   ```

4. Теперь добавим логику вычисления `manhattan_stats`. Обнови определение ассета `manhattan_stats` следующим образом:

   ```python
   # src/dagster_essentials/defs/assets/metrics.py
   @dg.asset(
       deps=["taxi_trips", "taxi_zones"]
   )
   def manhattan_stats() -> None:
       query = """
           select
               zones.zone,
               zones.borough,
               zones.geometry,
               count(1) as num_trips,
           from trips
           left join zones on trips.pickup_zone_id = zones.zone_id
           where borough = 'Manhattan' and geometry is not null
           group by zone, borough, geometry
       """

       conn = duckdb.connect(os.getenv("DUCKDB_DATABASE"))
       trips_by_zone = conn.execute(query).fetch_df()

       trips_by_zone["geometry"] = gpd.GeoSeries.from_wkt(trips_by_zone["geometry"])
       trips_by_zone = gpd.GeoDataFrame(trips_by_zone)

       with open(constants.MANHATTAN_STATS_FILE_PATH, 'w') as output_file:
           output_file.write(trips_by_zone.to_json())
   ```

   Разберём код. Он:

   1. Формирует SQL-запрос, объединяющий таблицы `trips` и `zones`, оставляющий только поездки на Манхэттене и агрегирующий данные для вычисления количества поездок по каждому району.
   2. Выполняет запрос к той же базе DuckDB, в которую были загружены данные в других ассетах.
   3. Использует библиотеку [GeoPandas](https://geopandas.org/en/stable/) для преобразования координат в формат, пригодный для других библиотек.
   4. Сохраняет преобразованные данные в файл GeoJSON.

---

### Материализация метрик

Перезагрузи Definitions в интерфейсе. Ассет `manhattan_stats` должен появиться на графе ассетов. Выбери его и нажми **Materialize selected**.

После успешного завершения материализации убедись, что по пути `data/staging/manhattan_stats.geojson` находится большой, но корректный JSON-файл.

---

### Создание карты

В этом разделе ты создашь ассет, зависящий от `manhattan_stats`, загружающий его данные GeoJSON и создающий на их основе визуализацию.

1. Скопируй следующий код в конец файла `metrics.py`:

   ```python
   # src/dagster_essentials/defs/assets/metrics.py
   @dg.asset(
       deps=["manhattan_stats"],
   )
   def manhattan_map() -> None:
       trips_by_zone = gpd.read_file(constants.MANHATTAN_STATS_FILE_PATH)

       fig, ax = plt.subplots(figsize=(10, 10))
       trips_by_zone.plot(column="num_trips", cmap="plasma", legend=True, ax=ax, edgecolor="black")
       ax.set_title("Number of Trips per Taxi Zone in Manhattan")

       ax.set_xlim(-74.05, -73.90)  # Adjust longitude range
       ax.set_ylim(40.70, 40.82)  # Adjust latitude range
       
       # Save the image
       plt.savefig(constants.MANHATTAN_MAP_FILE_PATH, format="png", bbox_inches="tight")
       plt.close(fig)
   ```

   Приведённый код выполняет следующие действия:

   1. Определяет новый ассет `manhattan_map`, зависящий от `manhattan_stats`.
   2. Загружает файл GeoJSON обратно в оперативную память.
   3. Создаёт карту для визуализации данных с помощью библиотеки [Matplotlib](https://matplotlib.org/).
   4. Сохраняет визуализацию в формате PNG.

2. В интерфейсе нажми **Reload Definitions**, чтобы Dagster обнаружил новый ассет.

3. На графе ассетов выбери `manhattan_map` и нажми **Materialize selected**.

4. Открой файл `data/outputs/manhattan_map.png`, чтобы убедиться в успешной материализации. Файл должен выглядеть следующим образом:

   ![Материализованная карта Манхэттена с количеством поездок по зонам такси](/images/dagster-essentials/lesson-4/materialized-map.png)

{% /reading_section %}

{% reading_section mode="simple" %}

SQL удобен для отбора и агрегирования, но карту на нём рисовать неудобно. Разделим задачу: manhattan_stats готовит геоданные, manhattan_map превращает их в изображение. Создай assets/metrics.py, добавь импорты из примеров. Первый ассет зависит от таблиц поездок и зон, вычисляет статистику, объединяет её с геометрией и сохраняет GeoJSON в data/staging/manhattan_stats.geojson.

Перезагрузи Definitions, материализуй его и проверь файл. Второй ассет объяви с deps=["manhattan_stats"]: он читает GeoJSON, рисует карту через Matplotlib и сохраняет data/outputs/manhattan_map.png. Материализуй его и открой картинку. Теперь можно обновить только карту, если исходные данные уже готовы.

**Практические материалы**

```bash
dg scaffold defs dagster.asset assets/metrics.py
```

```python
import dagster as dg

import matplotlib.pyplot as plt
import geopandas as gpd

import duckdb
import os

from dagster_essentials.defs.assets import constants
```

```python
@dg.asset(
    deps=["taxi_trips", "taxi_zones"]
)
def manhattan_stats() -> None:
```

```python
# src/dagster_essentials/defs/assets/metrics.py
@dg.asset(
    deps=["taxi_trips", "taxi_zones"]
)
def manhattan_stats() -> None:
    query = """
        select
            zones.zone,
            zones.borough,
            zones.geometry,
            count(1) as num_trips,
        from trips
        left join zones on trips.pickup_zone_id = zones.zone_id
        where borough = 'Manhattan' and geometry is not null
        group by zone, borough, geometry
    """

    conn = duckdb.connect(os.getenv("DUCKDB_DATABASE"))
    trips_by_zone = conn.execute(query).fetch_df()

    trips_by_zone["geometry"] = gpd.GeoSeries.from_wkt(trips_by_zone["geometry"])
    trips_by_zone = gpd.GeoDataFrame(trips_by_zone)

    with open(constants.MANHATTAN_STATS_FILE_PATH, 'w') as output_file:
        output_file.write(trips_by_zone.to_json())
```

```python
# src/dagster_essentials/defs/assets/metrics.py
@dg.asset(
    deps=["manhattan_stats"],
)
def manhattan_map() -> None:
    trips_by_zone = gpd.read_file(constants.MANHATTAN_STATS_FILE_PATH)

    fig, ax = plt.subplots(figsize=(10, 10))
    trips_by_zone.plot(column="num_trips", cmap="plasma", legend=True, ax=ax, edgecolor="black")
    ax.set_title("Number of Trips per Taxi Zone in Manhattan")

    ax.set_xlim(-74.05, -73.90)  # Adjust longitude range
    ax.set_ylim(40.70, 40.82)  # Adjust latitude range

    # Save the image
    plt.savefig(constants.MANHATTAN_MAP_FILE_PATH, format="png", bbox_inches="tight")
    plt.close(fig)
```

![Материализованная карта Манхэттена с количеством поездок по зонам такси](/images/dagster-essentials/lesson-4/materialized-map.png)

{% /reading_section %}

## Практика: создание ассета trips_by_week {% #6-coding-practice-trips-by-week-asset %}

{% reading_section mode="original" %}

Чтобы закрепить изученное, создай в файле `metrics.py` ассет с именем `trips_by_week`. Он должен создавать CSV-файл, который:

- Сохраняется по пути `constants.TRIPS_BY_WEEK_FILE_PATH`.
- Имеет следующую схему:
  - `period` — строка, представляющая воскресенье, с которого начинается неделя агрегации, например `2023-03-05`.
  - `num_trips` — общее количество поездок, начавшихся на этой неделе.
  - `passenger_count` — общее количество пассажиров такси за эту неделю.
  - `total_amount` — суммарная выручка от поездок за эту неделю.
  - `trip_distance` — суммарное расстояние в милях всех поездок за эту неделю.

{% callout %}

> 💡 **Дополнительное задание!** Если хочешь усложнить задачу, учти следующее ограничение:
> Представь, что все данные `trips` не помещаются в оперативную память, а данные за одну неделю помещаются без проблем. Как организовать функцию ассета с учётом этого ограничения?

{% /callout %}

---

### Подсказки

- Всё необходимое для решения задачи о Dagster уже было рассмотрено.
- Есть много способов решить задачу, например выполнить вычисления в базе данных или агрегировать DataFrame.
- Дополнительные импорты не обязательны, но можно импортировать всё необходимое.
- Для удобства и учёта проблем с качеством данных можно жёстко задать даты начала и конца анализа в пределах имеющихся данных (например, с `2023-03-05` по `2023-04-01`).
- DuckDB поддерживает сравнение дат и добавление временных интервалов: `+ interval ‘1 week’`.

Числа могут не совпадать в точности, но результат может выглядеть следующим образом:

```shell
period,num_trips,total_amount,trip_distance,passenger_count
2023-03-05,679681,18495110.72,2358944.42,886486
2023-03-12,686461,19151177.45,2664123.87,905296
2023-03-19,640158,17908993.09,2330611.91,838066
```

---

### Проверь свою работу {% #6-coding-practice-trips-by-week-asset-check-answer %}

Созданный ассет должен выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Примечание:** приведённое ниже решение — лишь один из многих способов выполнить задание. Твой вариант вполне может быть правильным и даже более производительным! Эта задача также сложнее, чем предыдущие примеры ассетов.

В оставшейся части курса мы будем предполагать, что твой код выглядит как приведённый ниже. Хотя это не самый качественный код, он достаточно гибок для расширения в одном из следующих разделов.

**Если есть различия**, сравни свой код с ассетом ниже, внеси изменения и повторно материализуй ассет, чтобы подготовиться к следующему уроку.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/metrics.py
from datetime import datetime, timedelta
from dagster_essentials.defs.assets import constants

import pandas as pd
import dagster as dg
from dagster._utils.backoff import backoff

@dg.asset(
    deps=["taxi_trips"]
)
def trips_by_week() -> None:
    conn = backoff(
        fn=duckdb.connect,
        retry_on=(RuntimeError, duckdb.IOException),
        kwargs={
            "database": os.getenv("DUCKDB_DATABASE"),
        },
        max_retries=10,
    )

    current_date = datetime.strptime("2023-03-05", constants.DATE_FORMAT)
    end_date = datetime.strptime("2023-04-01", constants.DATE_FORMAT)

    result = pd.DataFrame()

    while current_date < end_date:
        current_date_str = current_date.strftime(constants.DATE_FORMAT)
        query = """
            select
                vendor_id, total_amount, trip_distance, passenger_count
            from trips
            where pickup_datetime >= ?::date
              and pickup_datetime < ?::date + interval '1 week'
        """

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

---

{% /reading_section %}

{% reading_section mode="simple" %}

Создай в assets/metrics.py ассет trips_by_week, который рассчитывает недельную статистику поездок из taxi_trips. Выбери интервал с 2023-03-05 по 2023-04-01, чтобы не включать неполные недели и аномальные даты. SQL умеет группировать записи и работать с интервалом в неделю; альтернативно можно агрегировать данные в DataFrame.

В CSV нужны period (дата воскресенья), num_trips, passenger_count, total_amount и trip_distance. Попробуй также обрабатывать по одной неделе, если все данные не помещаются в память. Материализуй ассет и проверь CSV по constants.TRIPS_BY_WEEK_FILE_PATH.

Сохрани имена из ответа для следующих уроков.

**Практические материалы**

{% callout %}

> 💡 **Дополнительное задание!** Если хочешь усложнить задачу, учти следующее ограничение:
> Представь, что все данные `trips` не помещаются в оперативную память, а данные за одну неделю помещаются без проблем. Как организовать функцию ассета с учётом этого ограничения?

{% /callout %}

```shell
period,num_trips,total_amount,trip_distance,passenger_count
2023-03-05,679681,18495110.72,2358944.42,886486
2023-03-12,686461,19151177.45,2664123.87,905296
2023-03-19,640158,17908993.09,2330611.91,838066
```

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/metrics.py
from datetime import datetime, timedelta
from dagster_essentials.defs.assets import constants

import pandas as pd
import dagster as dg
from dagster._utils.backoff import backoff

@dg.asset(
    deps=["taxi_trips"]
)
def trips_by_week() -> None:
    conn = backoff(
        fn=duckdb.connect,
        retry_on=(RuntimeError, duckdb.IOException),
        kwargs={
            "database": os.getenv("DUCKDB_DATABASE"),
        },
        max_retries=10,
    )

    current_date = datetime.strptime("2023-03-05", constants.DATE_FORMAT)
    end_date = datetime.strptime("2023-04-01", constants.DATE_FORMAT)

    result = pd.DataFrame()

    while current_date < end_date:
        current_date_str = current_date.strftime(constants.DATE_FORMAT)
        query = """
            select
                vendor_id, total_amount, trip_distance, passenger_count
            from trips
            where pickup_datetime >= ?::date
              and pickup_datetime < ?::date + interval '1 week'
        """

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

{% /reading_section %}

[← Урок 3: Программно определяемые ассеты (SDA)](/dagster-essentials/lesson-3) · [К оглавлению курса](/dagster-essentials) · [Урок 5: Definitions и code locations →](/dagster-essentials/lesson-5)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
