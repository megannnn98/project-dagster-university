---
title: 'Урок 8: Партиции и backfill'
module: 'dagster_essentials'
lesson: '8'
readingMode: true
---

# Урок 8: Партиции и backfill

[К оглавлению курса](/dagster-essentials)

## Содержание

- [Обзор](#0-overview)
- [Что такое партиции и backfill?](#1-what-are-partitions-and-backfills)
- [Создание партиции](#2-creating-a-partition)
- [Практика: создание недельной партиции](#3-coding-practice-weekly-partition)
- [Добавление партиций к ассетам](#4-adding-partitions-to-assets)
- [Практика: партиционирование ассета taxi_trips](#5-coding-practice-partition-taxi-trips)
- [Создание расписания с партициями по дате](#6-creating-a-schedule-with-a-date-based-partition)
- [Практика: партиционирование ассета trips_by_week](#7-coding-practice-partition-trips-by-week)
- [Партиции и backfill в интерфейсе Dagster](#8-partitions-backfills-dagster-ui)
- [Итоги](#9-recap)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

В предыдущем уроке ты познакомился с расписаниями и регулярным запуском пайплайнов. Вернёмся к аналогии с печеньем: представь, что твой бизнес процветает и ты начал принимать предварительные заказы. Выпекать печенье сразу после поступления каждого заказа неудобно. Например, заказ на сегодня более срочный, чем заказ на следующую неделю. В одни дни может поступать 100 заказов, а в другие — ни одного.

Поэтому ты группируешь заказы по дням, когда покупатели должны их забрать. Каждое утро ты проверяешь заказы на этот день и выпекаешь печенье только для них.

Рассматривая каждый день отдельно, ты выполняешь **партиционирование** заказов. В этом уроке ты узнаешь, зачем партиционировать ассеты данных и как делать это в Dagster на примере данных о поездках на такси.

{% /reading_section %}

{% reading_section mode="simple" %}

У нас есть автоматические запуски, но код всё ещё умеет скачивать только март 2023 года. Нужен способ сказать Dagster: обнови именно январь, февраль или конкретную неделю. Для этого ассет делят на партиции. Научимся обновлять отдельные части данных, а затем загружать целый исторический диапазон через backfill.

{% /reading_section %}

## Что такое партиции и backfill? {% #1-what-are-partitions-and-backfills %}

{% reading_section mode="original" %}

Начнём с определения партиций и backfill.

---

### Партиции

Партиции позволяют разделить данные на более мелкие и удобные для работы части. Разделение данных даёт следующие преимущества:

- **Экономичность**: обрабатывай только необходимые данные и управляй отдельными срезами. Например, свежие заказы можно хранить в горячем хранилище, а старые — в более дешёвом холодном.
- **Ускорение вычислений**: разделяй большие наборы данных на более управляемые части, чтобы ускорить запросы.
- **Масштабируемость**: по мере роста данных можно распределять их между несколькими серверами или системами хранения, либо обрабатывать несколько партиций параллельно.
- **Параллельная обработка**: увеличивай скорость вычислений за счёт параллелизма, существенно сокращая время и стоимость обработки.
- **Ускорение отладки**: проверяй отдельную партицию перед обработкой больших диапазонов данных.

Партиции — одновременно концептуальная модель и физическое представление. В примере с заказами печенья заказы являются ассетом. В нашей модели и интерфейсе Dagster существует только один ассет `orders`, независимо от того, на сколько дней разделены заказы. Физический способ хранения может отличаться. Если представить заказы в базе данных, это может быть одна таблица `orders`. Если же сохранять их в Amazon Web Services (AWS) S3 в формате Parquet, хорошей практикой будет создавать отдельный файл для каждого дня или партиции.

Таким образом, партиции в Dagster позволяют выполнять вычисления над отдельными срезами данных, а способ чтения и записи в хранилище остаётся гибким.

---

### Backfill

Backfill — процесс запуска заданий для определённых диапазонов. Например, можно выполнить backfill для партиций ассета, которые ещё не обработаны или требуют обновления.

Backfill часто используется при первоначальной настройке пайплайна: может потребоваться материализовать исторические данные, чтобы привести ассеты в актуальное состояние. Другая распространённая причина — изменение логики ассета, после которого необходимо пересчитать исторические данные по новой логике.

{% /reading_section %}

{% reading_section mode="simple" %}

Представь таблицу со всеми поездками за десять лет. Если данные за один месяц испортились, пересчитывать десять лет неразумно. Партиция — логическая часть ассета с собственным ключом, например 2023-03-01 для марта. Dagster отслеживает материализацию отдельных ключей, поэтому видно, какие месяцы готовы.

Партиция не обязательно отдельный файл или таблица: способ хранения выбираешь ты. Это позволяет пересчитывать только нужные данные, распределять работу и быстрее отлаживать. Backfill — запуск материализации для группы партиций, обычно исторических. Например, загрузить все месяцы 2023 года.

Dagster организует набор запусков, а код ассета должен корректно работать с каждым ключом.

{% /reading_section %}

## Создание партиции {% #2-creating-a-partition %}

{% reading_section mode="original" %}

В предыдущем уроке ты создал ежемесячное и еженедельное расписания материализации ассетов. Теперь ты изменишь ассеты, чтобы партиционировать данные о поездках на такси и добавлять новую партицию при каждом запуске по расписанию.

К счастью, данные о поездках хранятся в файлах Parquet, разделённых по месяцам, но NYC OpenData содержит исторические сведения о такси начиная с 2009 года. В этом примере мы загрузим и партиционируем только данные с начала 2023 года, чтобы экономить вычислительные ресурсы и время.

---

### Создание определения партиций

Первый шаг при партиционировании ассета — настройка определения партиций. В Dagster есть готовые определения часовых, дневных, недельных и месячных партиций для данных, разделяемых по датам. Согласно рекомендациям Dagster по структуре проекта, определения партиций следует размещать в отдельном модуле. В данном проекте все определения партиций будут находиться в файле `defs/partitions.py`.

Кроме того, проект Dagster содержит файл `assets/constants.py`. В нём определены переменные `START_DATE` и `END_DATE`, вместе задающие диапазон дат данных о поездках, которые необходимо загрузить в пайплайн.

Теперь у тебя есть всё необходимое для создания партиций. Рассмотрим пример:

```python
# src/dagster_essentials/defs/partitions.py
import dagster as dg
from dagster_essentials.defs.assets import constants

start_date = constants.START_DATE
end_date = constants.END_DATE

monthly_partition = dg.MonthlyPartitionsDefinition(
    start_date=start_date,
    end_date=end_date
)
```

С помощью определения месячных партиций Dagster мы создали объект `monthly_partition`, передав начальную и конечную даты в качестве параметров.

---

### Очистка существующего хранилища

Прежде чем продолжить, следует удалить историю материализации существующих ассетов в Dagster. Это требуется только при локальном запуске.

В терминале останови работающий сервер сочетанием `Ctrl+C`, затем снова выполни команду `dagster dev`. При использовании временного локального хранилища история будет сброшена.

{% /reading_section %}

{% reading_section mode="simple" %}

Определим календарь доступных частей. В defs/partitions.py создай monthly_partition через MonthlyPartitionsDefinition, передав START_DATE и END_DATE из assets/constants.py. Именно эти даты ограничат диапазон курса: не надо загружать весь архив с 2009 года.

Пока это только определение допустимых ключей, ни одного файла оно не создаёт. Для локального учебного окружения останови временный сервер и запусти его снова, как в исходной инструкции: при временном хранилище история предыдущих непартиционированных материализаций сбросится.

Не удаляй рабочую базу данных вслепую.

**Практические материалы**

```python
# src/dagster_essentials/defs/partitions.py
import dagster as dg
from dagster_essentials.defs.assets import constants

start_date = constants.START_DATE
end_date = constants.END_DATE

monthly_partition = dg.MonthlyPartitionsDefinition(
    start_date=start_date,
    end_date=end_date
)
```

{% /reading_section %}

## Практика: создание недельной партиции {% #3-coding-practice-weekly-partition %}

{% reading_section mode="original" %}

Чтобы закрепить изученное, создай `weekly_partition` с помощью `WeeklyPartitionsDefinition` Dagster, используя те же начальную и конечную даты.

---

### Проверь свою работу {% #3-coding-practice-weekly-partition-check-answer %}

Созданное определение партиций должно выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с определением ниже и внеси изменения: в следующих уроках оно будет использоваться в таком виде.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/partitions.py
import dagster as dg
from dagster_essentials.defs.assets import constants

start_date = constants.START_DATE
end_date = constants.END_DATE

weekly_partition = dg.WeeklyPartitionsDefinition(
    start_date=start_date,
    end_date=end_date
)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Создай в том же partitions.py второй календарь. Он должен называться weekly_partition и использовать WeeklyPartitionsDefinition с теми же начальной и конечной датами. Сравни готовый код с ответом. Разница с monthly_partition только в размере интервала, а не в назначении объекта.

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/partitions.py
import dagster as dg
from dagster_essentials.defs.assets import constants

start_date = constants.START_DATE
end_date = constants.END_DATE

weekly_partition = dg.WeeklyPartitionsDefinition(
    start_date=start_date,
    end_date=end_date
)
```

{% /reading_section %}

## Добавление партиций к ассетам {% #4-adding-partitions-to-assets %}

{% reading_section mode="original" %}

В этом разделе ты обновишь ассеты в файле `src/dagster_essentials/defs/assets/trips.py`, чтобы использовать партиции.

Начнём с `taxi_trips_file`. Сейчас код ассета должен выглядеть следующим образом:

```python
# src/dagster_essentials/defs/assets/trips.py
@dg.asset
def taxi_trips_file() -> None:
    """
      The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal.
    """
    month_to_fetch = '2023-03'
    raw_trips = requests.get(
        f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
    )

    with open(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb") as output_file:
        output_file.write(raw_trips.content)
```

В этом ассете `month_to_fetch` задан как `2023-03` для получения данных за март 2023 года. С помощью `monthly_partition` можно обновить ассет так, чтобы получать данные за три месяца по отдельным партициям.

Чтобы добавить партиции к ассету:

1. Импортируй `monthly_partition` из модуля `partitions`, добавив следующий код в начало файла `src/dagster_essentials/defs/assets/trips.py`:

   ```python
   from dagster_essentials.defs.partitions import monthly_partition
   ```

2. В декораторе ассета (`@dg.asset`) добавь параметр `partitions_def`, равный `monthly_partition`:

   ```python
   @dg.asset(
       partitions_def=monthly_partition
   )
   ```

3. В Dagster аргумент `context` предоставляет метаданные о текущей материализации. Чтобы получить к ним доступ, добавь его первым аргументом функции определения ассета. Для аннотации типа укажи `dg.AssetExecutionContext` в сигнатуре функции. Например, обновлённое определение ассета должно выглядеть так:

   ```python
   @dg.asset(
       partitions_def=monthly_partition
   )
   def taxi_trips_file(context: dg.AssetExecutionContext) -> None:
   ```

   **Примечание:** аргумент `context` не является специфичным для партиций. Однако в Dagster University ты используешь его впервые. Он предоставляет информацию о том, как Dagster выполняет и материализует ассет. Например, можно узнать, какую партицию Dagster материализует, какое задание инициировало материализацию или какие метаданные были добавлены при предыдущих материализациях.

4. В исходном коде ассета логика получения данных за март 2023 года была жёстко задана (`'2023-03'`). Используй свойство `partition_key` аргумента `context`, чтобы динамически получать данные за месяц конкретной партиции:

   ```python
   @dg.asset(
       partitions_def=monthly_partition
   )
   def taxi_trips_file(context: dg.AssetExecutionContext) -> None:
       partition_date_str = context.partition_key
   ```

5. В источнике NYC OpenData имена файлов поездок содержат даты в формате `YYYY-MM`. Однако `context.partition_key` возвращает дату материализуемой партиции в виде строки формата `YYYY-MM-DD`. Возьми срез строки, чтобы привести её к формату источника, и замени существующее объявление переменной `month_to_fetch`:

   ```python
   @dg.asset(
       partitions_def=monthly_partition
   )
   def taxi_trips_file(context: dg.AssetExecutionContext) -> None:
       partition_date_str = context.partition_key
       month_to_fetch = partition_date_str[:-3]
   ```

После выполнения этих шагов ассет `taxi_trips_file` должен выглядеть примерно как следующий фрагмент:

```python
# src/dagster_essentials/defs/assets/trips.py
from dagster_essentials.defs.partitions import monthly_partition

@dg.asset(
    partitions_def=monthly_partition
)
def taxi_trips_file(context: dg.AssetExecutionContext) -> None:
  """
      The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal.
  """

  partition_date_str = context.partition_key
  month_to_fetch = partition_date_str[:-3]

  raw_trips = requests.get(
      f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
  )

  with open(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb") as output_file:
      output_file.write(raw_trips.content)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Привяжем календарь к taxi_trips_file. Импортируй monthly_partition, укажи partitions_def в декораторе и добавь параметр context: dg.AssetExecutionContext. Когда запускается материализация, context.partition_key содержит ключ выбранной партиции. Для месячной партиции это дата в формате YYYY-MM-DD, а имя файла TLC требует YYYY-MM.

Возьми первые семь символов и используй их вместо жёстко заданного 2023-03 как в URL, так и в пути сохранения. Тогда март и апрель не перезапишут друг друга. После перезагрузки Definitions попробуй выбрать конкретный месяц в интерфейсе.

**Практические материалы**

```python
# src/dagster_essentials/defs/assets/trips.py
@dg.asset
def taxi_trips_file() -> None:
    """
      The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal.
    """
    month_to_fetch = '2023-03'
    raw_trips = requests.get(
        f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
    )

    with open(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb") as output_file:
        output_file.write(raw_trips.content)
```

```python
from dagster_essentials.defs.partitions import monthly_partition
```

```python
@dg.asset(
    partitions_def=monthly_partition
)
```

```python
@dg.asset(
    partitions_def=monthly_partition
)
def taxi_trips_file(context: dg.AssetExecutionContext) -> None:
```

```python
@dg.asset(
    partitions_def=monthly_partition
)
def taxi_trips_file(context: dg.AssetExecutionContext) -> None:
    partition_date_str = context.partition_key
```

```python
@dg.asset(
    partitions_def=monthly_partition
)
def taxi_trips_file(context: dg.AssetExecutionContext) -> None:
    partition_date_str = context.partition_key
    month_to_fetch = partition_date_str[:-3]
```

```python
# src/dagster_essentials/defs/assets/trips.py
from dagster_essentials.defs.partitions import monthly_partition

@dg.asset(
    partitions_def=monthly_partition
)
def taxi_trips_file(context: dg.AssetExecutionContext) -> None:
  """
      The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal.
  """

  partition_date_str = context.partition_key
  month_to_fetch = partition_date_str[:-3]

  raw_trips = requests.get(
      f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
  )

  with open(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb") as output_file:
      output_file.write(raw_trips.content)
```

{% /reading_section %}

## Практика: партиционирование ассета taxi_trips {% #5-coding-practice-partition-taxi-trips %}

{% reading_section mode="original" %}

Чтобы закрепить изученное, раздели ассет `taxi_trips` на месячные партиции, следуя рекомендациям:

- Поскольку файл Parquet за месяц может содержать исторические данные за пределами этого месяца, рекомендуется партиционировать данные по месяцу файла Parquet, а не по месяцу поездки.

- При материализации каждой партиции добавляй новые данные в таблицу `taxi_trips`.

- Для удобства добавь столбец `partition_date`, указывающий, из какой партиции была добавлена запись.

  {% callout %}
  Из-за нового столбца `partition_date` потребуется удалить существующую учебную таблицу `taxi_trips`. В интерактивном интерпретаторе Python или отдельном скрипте выполни:

  ```
  import duckdb
  conn = duckdb.connect(database="data/staging/data.duckdb")
  conn.execute("drop table trips;")
  ```
  {% /callout %}

- Поскольку после материализации первой партиции таблица `taxi_trips` уже будет существовать, SQL-запрос потребуется изменить.

- В этом ассете необходимо выполнить три действия:
  - Создать таблицу `taxi_trips`, если она ещё не существует.
  - Удалить старые данные соответствующей `partition_date`, чтобы избежать дублирования при backfill.
  - Добавить новые записи из файла Parquet за месяц.

---

### Проверь свою работу {% #5-coding-practice-partition-taxi-trips-check-answer %}

Обновлённый ассет должен выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с ассетом ниже и внеси изменения: в следующих уроках он будет использоваться в таком виде.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg
from dagster_duckdb import DuckDBResource
from dagster_essentials.defs.partitions import monthly_partition

@dg.asset(
  deps=["taxi_trips_file"],
  partitions_def=monthly_partition,
)
def taxi_trips(context: dg.AssetExecutionContext, database: DuckDBResource) -> None:
  """
    The raw taxi trips dataset, loaded into a DuckDB database, partitioned by month.
  """

  partition_date_str = context.partition_key
  month_to_fetch = partition_date_str[:-3]

  create_query = """
    create table if not exists trips (
      vendor_id integer, pickup_zone_id integer, dropoff_zone_id integer,
      rate_code_id double, payment_type integer, dropoff_datetime timestamp,
      pickup_datetime timestamp, trip_distance double, passenger_count double,
      total_amount double, partition_date varchar
    );
  """

  delete_query = "delete from trips where partition_date = ?;"

  insert_query = """
    insert into trips
    select
      VendorID, PULocationID, DOLocationID, RatecodeID, payment_type, tpep_dropoff_datetime,
      tpep_pickup_datetime, trip_distance, passenger_count, total_amount, ? as partition_date
    from read_parquet(?);
  """

  with database.get_connection() as conn:
      conn.execute(create_query)
      conn.execute(delete_query, [month_to_fetch])
      conn.execute(
          insert_query,
          [month_to_fetch, constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch)],
      )
```

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь и таблица taxi_trips должна обновляться по месяцам. Она зависит от партиционированного файла. Используй monthly_partition и context.partition_key, чтобы определить входной файл. Добавь partition_date — месяц источника Parquet, а не дату поездки: в исходном файле иногда встречаются записи за другие месяцы.

SQL должен создать таблицу при первом запуске, удалить старые записи именно этой партиции, если они есть, и добавить новые. Иначе повторная материализация создаст дубли либо уничтожит другие месяцы. Сверь все три операции с ответом.

**Практические материалы**

```
import duckdb
conn = duckdb.connect(database="data/staging/data.duckdb")
conn.execute("drop table trips;")
```

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg
from dagster_duckdb import DuckDBResource
from dagster_essentials.defs.partitions import monthly_partition

@dg.asset(
  deps=["taxi_trips_file"],
  partitions_def=monthly_partition,
)
def taxi_trips(context: dg.AssetExecutionContext, database: DuckDBResource) -> None:
  """
    The raw taxi trips dataset, loaded into a DuckDB database, partitioned by month.
  """

  partition_date_str = context.partition_key
  month_to_fetch = partition_date_str[:-3]

  create_query = """
    create table if not exists trips (
      vendor_id integer, pickup_zone_id integer, dropoff_zone_id integer,
      rate_code_id double, payment_type integer, dropoff_datetime timestamp,
      pickup_datetime timestamp, trip_distance double, passenger_count double,
      total_amount double, partition_date varchar
    );
  """

  delete_query = "delete from trips where partition_date = ?;"

  insert_query = """
    insert into trips
    select
      VendorID, PULocationID, DOLocationID, RatecodeID, payment_type, tpep_dropoff_datetime,
      tpep_pickup_datetime, trip_distance, passenger_count, total_amount, ? as partition_date
    from read_parquet(?);
  """

  with database.get_connection() as conn:
      conn.execute(create_query)
      conn.execute(delete_query, [month_to_fetch])
      conn.execute(
          insert_query,
          [month_to_fetch, constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch)],
      )
```

{% /reading_section %}

## Создание расписания с партициями по дате {% #6-creating-a-schedule-with-a-date-based-partition %}

{% reading_section mode="original" %}

В предыдущем уроке ты создал задание `trip_update_job`, которое обновляет большинство ассетов. Для него настроено расписание обновления ассетов в полночь пятого числа каждого месяца.

Теперь, когда соответствующие ассеты разделены на партиции, можно изменить расписание так, чтобы получать только данные за последний месяц, не обновляя весь ассет. Это хорошая практика: обработка только новых данных экономит вычислительное время.

Сейчас `trip_update_job` в файле `jobs.py` должно выглядеть так:

```python
# src/dagster_essentials/defs/jobs.py
trips_by_week = dg.AssetSelection.assets("trips_by_week")

trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    selection=dg.AssetSelection.all() - trips_by_week
)
```

Чтобы добавить партиционирование к заданию, внеси следующие изменения:

1. Импортируй `monthly_partition` из модуля `partitions`:

   ```python
   from dagster_essentials.defs.partitions import monthly_partition
   ```

2. Добавь к заданию параметр `partitions_def`, равный `monthly_partition`:

   ```python
   partitions_def=monthly_partition,
   ```

Теперь задание должно выглядеть так:

```python
# src/dagster_essentials/defs/jobs.py
import dagster as dg
from dagster_essentials.defs.partitions import monthly_partition

trips_by_week = dg.AssetSelection.assets("trips_by_week")

trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    partitions_def=monthly_partition, # partitions added here
    selection=dg.AssetSelection.all() - trips_by_week
)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Планировщик теперь должен знать не только время запуска, но и какую партицию обновлять. Импортируй monthly_partition в jobs.py и укажи partitions_def у trip_update_job, как в примере. Существующее расписание пятого числа месяца теперь работает с партиционированным job.

Проверь, какой ключ выбирается при вычислении расписания. Проверь также, что недельный отчёт не входит в месячный job. Для исторического диапазона смотри backfill — расписание не означает автоматическую загрузку всех прошлых месяцев.

**Практические материалы**

```python
# src/dagster_essentials/defs/jobs.py
trips_by_week = dg.AssetSelection.assets("trips_by_week")

trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    selection=dg.AssetSelection.all() - trips_by_week
)
```

```python
from dagster_essentials.defs.partitions import monthly_partition
```

```python
partitions_def=monthly_partition,
```

```python
# src/dagster_essentials/defs/jobs.py
import dagster as dg
from dagster_essentials.defs.partitions import monthly_partition

trips_by_week = dg.AssetSelection.assets("trips_by_week")

trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    partitions_def=monthly_partition, # partitions added here
    selection=dg.AssetSelection.all() - trips_by_week
)
```

{% /reading_section %}

## Практика: партиционирование ассета trips_by_week {% #7-coding-practice-partition-trips-by-week %}

{% reading_section mode="original" %}

Чтобы закрепить изученное, обнови `weekly_update_job` и `trips_by_week`, разделив их на недельные партиции. Используй существующее определение `weekly_partition` из предыдущего практического задания.

---

### Проверь свою работу {% #7-coding-practice-partition-trips-by-week-check-answer %}

Обновлённый ассет и задание должны выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с приведённым ниже и внеси изменения: в следующих уроках он будет использоваться в таком виде.

#### В файле assets/metrics.py:

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/metrics.py
from dagster_essentials.defs.partitions import weekly_partition

@dg.asset(
    deps=["taxi_trips"],
    partitions_def=weekly_partition
)
def trips_by_week(context: dg.AssetExecutionContext, database: DuckDBResource) -> None:
    """
      The number of trips per week, aggregated by week.
    """

    period_to_fetch = context.partition_key

    # get all trips for the week
    query = """
        select vendor_id, total_amount, trip_distance, passenger_count
        from trips
        where pickup_datetime >= ?
            and pickup_datetime < ?::date + interval '1 week'
    """

    with database.get_connection() as conn:
        data_for_week = conn.execute(
            query, [period_to_fetch, period_to_fetch]
        ).fetch_df()

    aggregate = data_for_week.agg({
        "vendor_id": "count",
        "total_amount": "sum",
        "trip_distance": "sum",
        "passenger_count": "sum"
    }).rename({"vendor_id": "num_trips"}).to_frame().T # type: ignore

    # clean up the formatting of the dataframe
    aggregate["period"] = period_to_fetch
    aggregate['num_trips'] = aggregate['num_trips'].astype(int)
    aggregate['passenger_count'] = aggregate['passenger_count'].astype(int)
    aggregate['total_amount'] = aggregate['total_amount'].round(2).astype(float)
    aggregate['trip_distance'] = aggregate['trip_distance'].round(2).astype(float)
    aggregate = aggregate[["period", "num_trips", "total_amount", "trip_distance", "passenger_count"]]

    try:
        # If the file already exists, append to it, but replace the existing month's data
        existing = pd.read_csv(constants.TRIPS_BY_WEEK_FILE_PATH)
        existing = existing[existing["period"] != period_to_fetch]
        existing = pd.concat([existing, aggregate]).sort_values(by="period")
        existing.to_csv(constants.TRIPS_BY_WEEK_FILE_PATH, index=False)
    except FileNotFoundError:
        aggregate.to_csv(constants.TRIPS_BY_WEEK_FILE_PATH, index=False)
```

#### В файле `jobs.py`:

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/jobs.py
import dagster as dg
from dagster_essentials.defs.partitions import weekly_partition

trips_by_week = dg.AssetSelection.assets("trips_by_week")

weekly_update_job = dg.define_asset_job(
    name="weekly_update_job",
    partitions_def=weekly_partition,
    selection=trips_by_week,
)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Для недельного отчёта нужен другой календарь. В metrics.py назначь trips_by_week weekly_partition и получи дату начала недели из context.partition_key и используй полуоткрытый интервал до следующей недели. Запрос должен обрабатывать только этот интервал; для повторной материализации используй подход из ответа, чтобы не создать дубли.

В jobs.py привяжи weekly_update_job к недельным партициям. Месячные исходные данные и недельный результат имеют разные ключи — время поездки позволяет выбрать нужные записи, а не просто сравнить ключи.

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/metrics.py
from dagster_essentials.defs.partitions import weekly_partition

@dg.asset(
    deps=["taxi_trips"],
    partitions_def=weekly_partition
)
def trips_by_week(context: dg.AssetExecutionContext, database: DuckDBResource) -> None:
    """
      The number of trips per week, aggregated by week.
    """

    period_to_fetch = context.partition_key

    # get all trips for the week
    query = """
        select vendor_id, total_amount, trip_distance, passenger_count
        from trips
        where pickup_datetime >= ?
            and pickup_datetime < ?::date + interval '1 week'
    """

    with database.get_connection() as conn:
        data_for_week = conn.execute(
            query, [period_to_fetch, period_to_fetch]
        ).fetch_df()

    aggregate = data_for_week.agg({
        "vendor_id": "count",
        "total_amount": "sum",
        "trip_distance": "sum",
        "passenger_count": "sum"
    }).rename({"vendor_id": "num_trips"}).to_frame().T # type: ignore

    # clean up the formatting of the dataframe
    aggregate["period"] = period_to_fetch
    aggregate['num_trips'] = aggregate['num_trips'].astype(int)
    aggregate['passenger_count'] = aggregate['passenger_count'].astype(int)
    aggregate['total_amount'] = aggregate['total_amount'].round(2).astype(float)
    aggregate['trip_distance'] = aggregate['trip_distance'].round(2).astype(float)
    aggregate = aggregate[["period", "num_trips", "total_amount", "trip_distance", "passenger_count"]]

    try:
        # If the file already exists, append to it, but replace the existing month's data
        existing = pd.read_csv(constants.TRIPS_BY_WEEK_FILE_PATH)
        existing = existing[existing["period"] != period_to_fetch]
        existing = pd.concat([existing, aggregate]).sort_values(by="period")
        existing.to_csv(constants.TRIPS_BY_WEEK_FILE_PATH, index=False)
    except FileNotFoundError:
        aggregate.to_csv(constants.TRIPS_BY_WEEK_FILE_PATH, index=False)
```

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/jobs.py
import dagster as dg
from dagster_essentials.defs.partitions import weekly_partition

trips_by_week = dg.AssetSelection.assets("trips_by_week")

weekly_update_job = dg.define_asset_job(
    name="weekly_update_job",
    partitions_def=weekly_partition,
    selection=trips_by_week,
)
```

{% /reading_section %}

## Партиции и backfill в интерфейсе Dagster {% #8-partitions-backfills-dagster-ui %}

{% reading_section mode="original" %}

Теперь, когда ты создал партиции, использовал их в ассетах и обновил задания для создания расписания с партиционированием, посмотрим, как это выглядит в интерфейсе Dagster. Если `dagster dev` всё ещё работает, нажми **Reload definitions**, чтобы партиции стали видны.

---

### Просмотр и материализация ассетов с партициями

{% table %}

- Шаг 1

---

- {% width="60%" %}
  Перейди в **Lineage**. На графе ассетов ты увидишь, что ассеты `taxi_trips` теперь содержат информацию о партициях.

- ![Ассеты с партициями в интерфейсе Dagster](/images/dagster-essentials/lesson-8/ui-assets-with-partitions.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Если подробнее рассмотреть ассет `taxi_trips_file`, можно увидеть три партиции, соответствующие трём месяцам.

  - **&#10003;&#x20DD; 0** — ни одна партиция пока не материализована успешно.
  - **&#x20E0; All** — все три партиции ещё не материализованы.
  - **!&#x20DD; 0** — нет партиций с ошибками.

  Эти сведения позволяют быстро оценить состояние ассета.

- ![Ассет taxi_trips_file с новыми партициями](/images/dagster-essentials/lesson-8/ui-taxi-trips-file-asset.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  При нажатии **Materialize all** появится всплывающее окно с информацией о партициях.

  Здесь можно выбрать партиции для материализации или запустить backfill, материализующий несколько партиций одновременно.

{% /table %}

---

### Запуск backfill

{% table %}

- Шаг 1

---

- {% width="60%" %}
  Для начала backfill нажми **Launch backfill** во всплывающем окне из предыдущего раздела. По умолчанию диапазон дат не выбран. Нажми **All**, чтобы выбрать весь диапазон дат.

  Затем перейди в **Overview > Backfills**, чтобы просмотреть информацию о backfill.

- ![Всплывающее окно с информацией о партициях ассета в интерфейсе Dagster](/images/dagster-essentials/lesson-8/ui-asset-partition-info.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Нажми на backfill, чтобы открыть страницу сведений о нём. На этой странице отображаются все материализуемые в рамках backfill ассеты и их статусы.

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  Вернись на страницу **Global Asset Lineage**. На графе ассетов ты увидишь обновлённые статусы партиционированных и непартиционированных ассетов.

{% /table %}

---

### Просмотр сведений о партициях ассета

{% table %}

- Шаг 1

---

- {% width="60%" %}
  На графе ассетов нажми на ассет `taxi_trips` и открой его в **Asset Catalog**. Каждый месяц представлен отдельной партицией, которую можно изучить.

- ![Страница сведений о партициях ассета в интерфейсе Dagster](/images/dagster-essentials/lesson-8/ui-asset-partition-details.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Выбери **2023-03-01**, чтобы просмотреть конкретную партицию. Здесь можно увидеть сведения именно об этой партиции ассета, включая происхождение исходных данных. В данном случае источник — `taxi_trips_file`.

{% /table %}

{% /reading_section %}

{% reading_section mode="simple" %}

Открой Global Asset Lineage и выбери taxi_trips_file. У партиционированного ассета появились сведения о количестве готовых и отсутствующих частей. Нажми Materialize и выбери один месяц, чтобы проверить код на малом объёме. Затем выдели диапазон партиций и запусти backfill.

В диалоге Dagster показывает выбранные ключи; проверь их до запуска. После создания backfill следи за его статусом и ошибками отдельных запусков. На странице ассета открой сведения о партициях: можно выбрать конкретный ключ и посмотреть события его материализации.

Если одна часть не удалась, не обязательно повторять всю историю.

**Практические материалы**

{% table %}

- Шаг 1

---

- {% width="60%" %}
  Перейди в **Lineage**. На графе ассетов ты увидишь, что ассеты `taxi_trips` теперь содержат информацию о партициях.

- ![Ассеты с партициями в интерфейсе Dagster](/images/dagster-essentials/lesson-8/ui-assets-with-partitions.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Если подробнее рассмотреть ассет `taxi_trips_file`, можно увидеть три партиции, соответствующие трём месяцам.

  - **&#10003;&#x20DD; 0** — ни одна партиция пока не материализована успешно.
  - **&#x20E0; All** — все три партиции ещё не материализованы.
  - **!&#x20DD; 0** — нет партиций с ошибками.

  Эти сведения позволяют быстро оценить состояние ассета.

- ![Ассет taxi_trips_file с новыми партициями](/images/dagster-essentials/lesson-8/ui-taxi-trips-file-asset.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  При нажатии **Materialize all** появится всплывающее окно с информацией о партициях.

  Здесь можно выбрать партиции для материализации или запустить backfill, материализующий несколько партиций одновременно.

{% /table %}

{% table %}

- Шаг 1

---

- {% width="60%" %}
  Для начала backfill нажми **Launch backfill** во всплывающем окне из предыдущего раздела. По умолчанию диапазон дат не выбран. Нажми **All**, чтобы выбрать весь диапазон дат.

  Затем перейди в **Overview > Backfills**, чтобы просмотреть информацию о backfill.

- ![Всплывающее окно с информацией о партициях ассета в интерфейсе Dagster](/images/dagster-essentials/lesson-8/ui-asset-partition-info.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Нажми на backfill, чтобы открыть страницу сведений о нём. На этой странице отображаются все материализуемые в рамках backfill ассеты и их статусы.

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  Вернись на страницу **Global Asset Lineage**. На графе ассетов ты увидишь обновлённые статусы партиционированных и непартиционированных ассетов.

{% /table %}

{% table %}

- Шаг 1

---

- {% width="60%" %}
  На графе ассетов нажми на ассет `taxi_trips` и открой его в **Asset Catalog**. Каждый месяц представлен отдельной партицией, которую можно изучить.

- ![Страница сведений о партициях ассета в интерфейсе Dagster](/images/dagster-essentials/lesson-8/ui-asset-partition-details.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Выбери **2023-03-01**, чтобы просмотреть конкретную партицию. Здесь можно увидеть сведения именно об этой партиции ассета, включая происхождение исходных данных. В данном случае источник — `taxi_trips_file`.

{% /table %}

{% /reading_section %}

## Итоги {% #9-recap %}

{% reading_section mode="original" %}

В этом уроке ты разделил данные на партиции по времени. Однако Dagster позволяет партиционировать данные по любым имеющимся измерениям. Можно использовать статический список значений или динамический список, логику формирования которого ты определяешь сам.

---

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь одна функция ассета умеет создавать данные для разных периодов. PartitionsDefinition задаёт набор ключей, context сообщает текущий ключ, а backfill помогает обработать исторический диапазон. Перед следующим уроком проверь, что месячные файлы и таблицы действительно созданы, а недельный отчёт обновляется независимо.

{% /reading_section %}

[← Урок 7: Расписания](/dagster-essentials/lesson-7) · [К оглавлению курса](/dagster-essentials) · [Урок 9: Сенсоры →](/dagster-essentials/lesson-9)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
