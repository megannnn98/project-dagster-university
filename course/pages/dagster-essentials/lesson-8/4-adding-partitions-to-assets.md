---
title: 'Урок 8: Добавление партиций к ассетам'
module: 'dagster_essentials'
lesson: '8'
readingMode: true
---

# Добавление партиций к ассетам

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

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
