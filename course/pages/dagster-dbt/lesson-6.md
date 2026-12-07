---
title: "Урок 6: Партиционирование моделей dbt через Dagster"
module: dbt_dagster
lesson: "6"
readingMode: true
---

# Урок 6: Партиционирование моделей dbt через Dagster

[К оглавлению курса](/dagster-dbt)

## Содержание

- [Обзор](#1-overview)
- [Создание инкрементальной модели](#2-creating-a-simple-incremental-model)
- [Создание партиционированного ассета dbt](#3-creating-a-partitioned-dbt-asset)
- [Итоги](#4-lesson-recap)

## Обзор {% #1-overview %}

{% reading_section mode="original" %}

При материализации типа `table` dbt заменяет старую таблицу новой, построенной по модели. Однако часто нужно добавлять данные к существующим. Для этого dbt предоставляет материализацию `incremental`, позволяющую обрабатывать только выбранную новую часть данных.

Обычная инкрементальная модель может быть хрупкой:

1. **Повторный запуск не обязательно воспроизводит тот же результат.** Один запуск может добавить десять миллионов строк, а следующий — ни одной. Откатить изменения тоже непросто: границы вставляемых данных динамические и не отслеживаются dbt как отдельные партиции.
2. **Пересчёт исторических данных может потребовать `full refresh`.** Например, если источник данных за несколько прошлых запусков был неверным, а затем его исправили, типичная модель, выбирающая только новые записи, не подхватит исправления. Без дополнительной логики придётся перестраивать всю таблицу. Для больших инкрементальных моделей это долго и дорого.

Инкрементальные модели полезны, но управлять ими удобнее, когда можно предсказуемо повторять обработку конкретной части данных без полного пересчёта таблицы.

---

### Как помогают партиции Dagster

{% callout %}
> 💡 **Нужно освежить знания о партициях?** Посмотрите [короткое видео Dagster](https://www.youtube.com/watch?v=zfLBHFCbocE) на YouTube.
{% /callout %}

Партиции задают явные границы данных, например месяц или местоположение. Это позволяет понять, какие данные должна обработать каждая материализация, и организовать повторяемые запуски при соответствующей логике записи.

Партиции можно выполнять независимо. Если проблема затронула одну из них, достаточно повторно материализовать её, сохранив остальные части ассета.

В этом уроке создадим инкрементальную модель dbt и упростим управление ею с помощью партиционирования.

{% /reading_section %}

{% reading_section mode="simple" %}

Полный пересчёт большой таблицы дорог. Инкрементальные модели обновляют только часть данных, а Dagster partitions позволяют явно управлять периодами.

**Примеры и практические шаги**

Обычная инкрементальная модель может быть хрупкой:

1. **Повторный запуск не обязательно воспроизводит тот же результат.** Один запуск может добавить десять миллионов строк, а следующий — ни одной. Откатить изменения тоже непросто: границы вставляемых данных динамические и не отслеживаются dbt как отдельные партиции.
2. **Пересчёт исторических данных может потребовать `full refresh`.** Например, если источник данных за несколько прошлых запусков был неверным, а затем его исправили, типичная модель, выбирающая только новые записи, не подхватит исправления. Без дополнительной логики придётся перестраивать всю таблицу. Для больших инкрементальных моделей это долго и дорого.

### Как помогают партиции Dagster

{% callout %}
> 💡 **Нужно освежить знания о партициях?** Посмотрите [короткое видео Dagster](https://www.youtube.com/watch?v=zfLBHFCbocE) на YouTube.
{% /callout %}

{% /reading_section %}

## Создание инкрементальной модели {% #2-creating-a-simple-incremental-model %}

{% reading_section mode="original" %}

Партиции расширяют возможности инкрементальных моделей. Сначала напишем инкрементальную модель dbt, затем настроим её партиционирование через Dagster.

Модель будет вычислять статистику поездок на такси в Нью-Йорке. Ежедневно пересчитывать всю историю дорого из-за объёма данных и стоимости вычисления некоторых метрик, поэтому используем инкрементальную материализацию.

В проекте dbt создайте `daily_metrics.sql` в каталоге `src/dagster_and_dbt/analytics/models/marts` и добавьте:

```sql
{{
  config(
    materialized='incremental',
    unique_key='date_of_business'
  )
}}

with
    trips as (
        select *
        from {{ ref('stg_trips') }}
    ),
    daily_summary as (
        select
            date_trunc('day', pickup_datetime) as date_of_business,
            count(*) as trip_count,
            sum(duration) as total_duration,
            sum(duration) / count(*) as average_duration,
            sum(total_amount) as total_amount,
            sum(total_amount) / count(*) as average_amount,
            sum(case when duration > 30 then 1 else 0 end) / count(*) as pct_over_30_min
        from trips
        group by all
    )
select *
from daily_summary
{% if is_incremental() %}
    where date_of_business > (select max(date_of_business) from {{ this }})
{% /if %}
```

Рассмотрим условие инкрементальной обработки:

```jsx
{% if is_incremental() %}
    where date_of_business > (select max(date_of_business) from {{ this }})
{% /if %}
```

Такое условие `where` выбирает только даты позднее максимальной уже обработанной даты. Это распространённый подход, но он затрудняет повторную обработку исторических данных.

Мы настроим партиционирование и передадим dbt явные границы выбираемых записей. Например, при обработке диапазона Dagster с 1 по 22 января 2024 года модель должна выбирать данные только за заданный период. Для этого изменим условие фильтрации.

{% /reading_section %}

{% reading_section mode="simple" %}

Инкрементальная модель при первом запуске создаёт таблицу, а затем добавляет или обновляет нужные строки. SQL должен учитывать повторные запуски и критерий выбора новых данных.

**Примеры и практические шаги**

В проекте dbt создайте `daily_metrics.sql` в каталоге `src/dagster_and_dbt/analytics/models/marts` и добавьте:

```sql
{{
  config(
    materialized='incremental',
    unique_key='date_of_business'
  )
}}

with
    trips as (
        select *
        from {{ ref('stg_trips') }}
    ),
    daily_summary as (
        select
            date_trunc('day', pickup_datetime) as date_of_business,
            count(*) as trip_count,
            sum(duration) as total_duration,
            sum(duration) / count(*) as average_duration,
            sum(total_amount) as total_amount,
            sum(total_amount) / count(*) as average_amount,
            sum(case when duration > 30 then 1 else 0 end) / count(*) as pct_over_30_min
        from trips
        group by all
    )
select *
from daily_summary
{% if is_incremental() %}
    where date_of_business > (select max(date_of_business) from {{ this }})
{% /if %}
```

Рассмотрим условие инкрементальной обработки:

```jsx
{% if is_incremental() %}
    where date_of_business > (select max(date_of_business) from {{ this }})
{% /if %}
```

{% /reading_section %}

## Создание партиционированного ассета dbt {% #3-creating-a-partitioned-dbt-asset %}

{% reading_section mode="original" %}

Основа со стороны dbt готова. Теперь изменим код Dagster: зададим партиции для инкрементальных моделей и передадим dbt границы обрабатываемых данных.

Поскольку партиционировать нужно только часть моделей, создадим несколько определений `@dbt_assets`.

Сначала зададим партиции в определении `@dbt_assets`. При запуске получим временное окно активной партиции и передадим его в dbt. Затем изменим модель dbt, чтобы она выбирала записи из этого окна.

---

### Селектор инкрементальных моделей

В `defs/assets/dbt.py`:

1. Добавьте импорты:

   ```python
   from dagster_and_dbt.defs.partitions import daily_partition
   import json
   ```

   Мы импортировали `daily_partition` из `defs/partitions.py` и стандартный модуль `json`, который поможет передать границы партиции в dbt.

2. Определите константу `INCREMENTAL_SELECTOR` для выбора и исключения инкрементальных моделей:

   ```python
   INCREMENTAL_SELECTOR = "config.materialized:incremental"
   ```

   Строка использует синтаксис выбора dbt и выбирает все инкрементальные модели. В своих проектах можно ограничить выбор конкретными моделями, которые нужно партиционировать.

---

### Новая функция с @dbt_assets

Первое определение `@dbt_assets` описывало ассеты проекта dbt. Новое определение будет описывать _партиционированные_ ассеты выбранной группы моделей того же проекта.

1. В `defs/assets/dbt.py` после исходной функции определите `incremental_dbt_models`, используя тот же манифест:

   ```python
   @dbt_assets(
       manifest=dbt_project.manifest_path,
       dagster_dbt_translator=CustomizedDagsterDbtTranslator()
   )
   def incremental_dbt_models(
       context: dg.AssetExecutionContext,
       dbt: DbtCliResource
   ):
       yield from dbt.cli(["build"], context=context).stream()
   ```

2. Добавьте аргументы выбора моделей `select` и определения партиций `partitions_def`:

   ```python
   # src/dagster_and_dbt/defs/assets/dbt.py
   @dbt_assets(
       manifest=dbt_project.manifest_path,
       dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
       select=INCREMENTAL_SELECTOR,     # select only models with INCREMENTAL_SELECTOR
       partitions_def=daily_partition   # partition those models using daily_partition
   )
   def incremental_dbt_models(
       context: dg.AssetExecutionContext,
       dbt: DbtCliResource
   ):
     yield from dbt.cli(["build"], context=context).stream()
   ```

   Функция теперь выбирает только модели, соответствующие `INCREMENTAL_SELECTOR`, и задаёт им партиционирование `daily_partition`.

---

### Партиционирование incremental_dbt_models

Заполним тело функции. Через `context` можно получить сведения о запуске, в том числе временное окно партиции. Например, от `2023-03-04T00:00:00+00:00` до `2023-03-05T00:00:00+00:00`.

Перед `yield` добавьте:

```bash
time_window = context.partition_time_window
dbt_vars = {
    "min_date": time_window.start.strftime('%Y-%m-%d'),
    "max_date": time_window.end.strftime('%Y-%m-%d')
}
```

Временное окно сохраняется в `time_window`; его границы преобразуются в строки дат для dbt.

Теперь передадим их во время выполнения через `--vars`. Метод `dbt.cli` принимает те же аргументы, что и CLI dbt. Измените строку с `yield`:

```python
yield from dbt.cli(["build", "--vars", json.dumps(dbt_vars)], context=context).stream()
```

---

### Обновление dbt_analytics

У инкрементальных моделей теперь отдельное определение `@dbt_assets`, поэтому их нужно исключить из исходного определения `dbt_analytics`:

```python
# src/dagster_and_dbt/defs/assets/dbt.py
@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
    exclude=INCREMENTAL_SELECTOR, # Add this here
)
def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()
```

Полный файл `defs/assets/dbt.py` должен выглядеть так:

```python
import json

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, dbt_assets

from dagster_and_dbt.defs.partitions import daily_partition
from dagster_and_dbt.defs.project import dbt_project

INCREMENTAL_SELECTOR = "config.materialized:incremental"


class CustomizedDagsterDbtTranslator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props):
        resource_type = dbt_resource_props["resource_type"]
        name = dbt_resource_props["name"]
        if resource_type == "source":
            return dg.AssetKey(f"taxi_{name}")
        else:
            return super().get_asset_key(dbt_resource_props)


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
    exclude=INCREMENTAL_SELECTOR,
)
def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
    select=INCREMENTAL_SELECTOR,
    partitions_def=daily_partition,
)
def incremental_dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    time_window = context.partition_time_window
    dbt_vars = {
        "min_date": time_window.start.strftime('%Y-%m-%d'),
        "max_date": time_window.end.strftime('%Y-%m-%d')
    }

    yield from dbt.cli(
        ["build", "--vars", json.dumps(dbt_vars)], context=context
    ).stream()

```

---

### Обновление модели daily_metrics

Теперь передаваемые при запуске границы партиции можно прочитать в dbt через макрос `var`.

В `src/dagster_and_dbt/analytics/models/marts/daily_metrics.sql` замените условие внутри блока `{% if is_incremental() %}` следующим:

```sql
where date_of_business between '{{ var('min_date') }}' and '{{ var('max_date') }}'
```

Условие выбирает строки между `min_date` и `max_date`.

**Особенности исходного примера:** `between` включает обе границы, тогда как временные окна Dagster обычно имеют исключительную верхнюю границу. Поэтому этот фильтр может захватить начало следующей партиции. Для непересекающихся окон используйте нижнюю границу включительно и верхнюю исключительно. Кроме того, условие находится внутри `is_incremental()`: при первом создании таблицы и `full refresh` оно не применяется, и модель обрабатывает всю историю. Исходные блоки кода здесь сохранены.

---

### Запуск пайплайна

1. Перезагрузите code location в Dagster. В графе появится партиционированный ассет `daily_metrics`:

   ![Ассет daily_metrics в графе Dagster](/images/dagster-dbt/lesson-6/daily-metrics-asset.png)

2. Выберите `daily_metrics` и нажмите **Materialize selected**. Сначала потребуется выбрать партиции.
3. После начала запуска откройте его страницу и изучите журнал. В оригинале курса приведён следующий пример команды:

   ```bash
   dbt build --vars {"min_date": "2023-03-04T00:00:00+00:00", "max_date": "2023-03-05T00:00:00+00:00"} --select config.materialized:incremental
   ```

   В коде выше используется `strftime('%Y-%m-%d')`, поэтому фактические значения `min_date` и `max_date` будут датами вида `2023-03-04`, а не полными временными метками из примера команды.

{% /reading_section %}

{% reading_section mode="simple" %}

Выделим инкрементальные модели и зададим им календарные партиции. Передадим выбранный период из context в переменные dbt, чтобы SQL обрабатывал только нужный диапазон.

**Примеры и практические шаги**

### Селектор инкрементальных моделей

В `defs/assets/dbt.py`:

1. Добавьте импорты:

   ```python
   from dagster_and_dbt.defs.partitions import daily_partition
   import json
   ```

   Мы импортировали `daily_partition` из `defs/partitions.py` и стандартный модуль `json`, который поможет передать границы партиции в dbt.

2. Определите константу `INCREMENTAL_SELECTOR` для выбора и исключения инкрементальных моделей:

   ```python
   INCREMENTAL_SELECTOR = "config.materialized:incremental"
   ```

### Новая функция с @dbt_assets

Первое определение `@dbt_assets` описывало ассеты проекта dbt. Новое определение будет описывать _партиционированные_ ассеты выбранной группы моделей того же проекта.

1. В `defs/assets/dbt.py` после исходной функции определите `incremental_dbt_models`, используя тот же манифест:

   ```python
   @dbt_assets(
       manifest=dbt_project.manifest_path,
       dagster_dbt_translator=CustomizedDagsterDbtTranslator()
   )
   def incremental_dbt_models(
       context: dg.AssetExecutionContext,
       dbt: DbtCliResource
   ):
       yield from dbt.cli(["build"], context=context).stream()
   ```

2. Добавьте аргументы выбора моделей `select` и определения партиций `partitions_def`:

   ```python
   # src/dagster_and_dbt/defs/assets/dbt.py
   @dbt_assets(
       manifest=dbt_project.manifest_path,
       dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
       select=INCREMENTAL_SELECTOR,     # select only models with INCREMENTAL_SELECTOR
       partitions_def=daily_partition   # partition those models using daily_partition
   )
   def incremental_dbt_models(
       context: dg.AssetExecutionContext,
       dbt: DbtCliResource
   ):
     yield from dbt.cli(["build"], context=context).stream()
   ```

### Партиционирование incremental_dbt_models

Перед `yield` добавьте:

```bash
time_window = context.partition_time_window
dbt_vars = {
    "min_date": time_window.start.strftime('%Y-%m-%d'),
    "max_date": time_window.end.strftime('%Y-%m-%d')
}
```

Теперь передадим их во время выполнения через `--vars`. Метод `dbt.cli` принимает те же аргументы, что и CLI dbt. Измените строку с `yield`:

```python
yield from dbt.cli(["build", "--vars", json.dumps(dbt_vars)], context=context).stream()
```

### Обновление dbt_analytics

У инкрементальных моделей теперь отдельное определение `@dbt_assets`, поэтому их нужно исключить из исходного определения `dbt_analytics`:

```python
# src/dagster_and_dbt/defs/assets/dbt.py
@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
    exclude=INCREMENTAL_SELECTOR, # Add this here
)
def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()
```

Полный файл `defs/assets/dbt.py` должен выглядеть так:

```python
import json

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, dbt_assets

from dagster_and_dbt.defs.partitions import daily_partition
from dagster_and_dbt.defs.project import dbt_project

INCREMENTAL_SELECTOR = "config.materialized:incremental"


class CustomizedDagsterDbtTranslator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props):
        resource_type = dbt_resource_props["resource_type"]
        name = dbt_resource_props["name"]
        if resource_type == "source":
            return dg.AssetKey(f"taxi_{name}")
        else:
            return super().get_asset_key(dbt_resource_props)


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
    exclude=INCREMENTAL_SELECTOR,
)
def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
    select=INCREMENTAL_SELECTOR,
    partitions_def=daily_partition,
)
def incremental_dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    time_window = context.partition_time_window
    dbt_vars = {
        "min_date": time_window.start.strftime('%Y-%m-%d'),
        "max_date": time_window.end.strftime('%Y-%m-%d')
    }

    yield from dbt.cli(
        ["build", "--vars", json.dumps(dbt_vars)], context=context
    ).stream()

```

### Обновление модели daily_metrics

В `src/dagster_and_dbt/analytics/models/marts/daily_metrics.sql` замените условие внутри блока `{% if is_incremental() %}` следующим:

```sql
where date_of_business between '{{ var('min_date') }}' and '{{ var('max_date') }}'
```

### Запуск пайплайна

1. Перезагрузите code location в Dagster. В графе появится партиционированный ассет `daily_metrics`:

   ![Ассет daily_metrics в графе Dagster](/images/dagster-dbt/lesson-6/daily-metrics-asset.png)

2. Выберите `daily_metrics` и нажмите **Materialize selected**. Сначала потребуется выбрать партиции.
3. После начала запуска откройте его страницу и изучите журнал. В оригинале курса приведён следующий пример команды:

   ```bash
   dbt build --vars {"min_date": "2023-03-04T00:00:00+00:00", "max_date": "2023-03-05T00:00:00+00:00"} --select config.materialized:incremental
   ```

{% /reading_section %}

## Итоги {% #4-lesson-recap %}

{% reading_section mode="original" %}

Вы:

- Разобрались в преимуществах партиционирования инкрементальных моделей.
- Добавили временные партиции к инкрементальной модели.
- Создали второе определение `@dbt_assets` специально для инкрементальных моделей dbt.

Этот подход можно применить и к другим измерениям: местоположениям, клиентам и так далее. Для таких сценариев изучите свойство `context.partition_key`.

{% callout %}
> 💡 **Совет:** dbt умеет учитывать изменения схемы инкрементальных моделей. Настройка `on_schema_change: "sync_all_columns"` синхронизирует столбцы и в поддерживаемых случаях позволяет обойтись без полного обновления. Уже существующие данные в новых столбцах автоматически не пересчитываются: для этого потребуется отдельная обработка, например backfill через Dagster.
{% /callout %}

{% /reading_section %}

{% reading_section mode="simple" %}

dbt отвечает за изменение таблицы, Dagster — за то, какая партиция и когда выполняется. Вместе они позволяют догружать историю и повторять отдельные периоды.

**Примеры и практические шаги**

Вы:

- Разобрались в преимуществах партиционирования инкрементальных моделей.
- Добавили временные партиции к инкрементальной модели.
- Создали второе определение `@dbt_assets` специально для инкрементальных моделей dbt.

Этот подход можно применить и к другим измерениям: местоположениям, клиентам и так далее. Для таких сценариев изучите свойство `context.partition_key`.

{% callout %}
> 💡 **Совет:** dbt умеет учитывать изменения схемы инкрементальных моделей. Настройка `on_schema_change: "sync_all_columns"` синхронизирует столбцы и в поддерживаемых случаях позволяет обойтись без полного обновления. Уже существующие данные в новых столбцах автоматически не пересчитываются: для этого потребуется отдельная обработка, например backfill через Dagster.
{% /callout %}

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
