---
title: "Урок 5: Зависимости и автоматизация моделей dbt"
module: dbt_dagster
lesson: "5"
readingMode: true
---

# Урок 5: Зависимости и автоматизация моделей dbt

[К оглавлению курса](/dagster-dbt)

## Содержание

- [Обзор](#1-overview)
- [Связывание моделей dbt с ассетами Dagster](#2-connecting-dbt-models-to-dagster-assets)
- [Создание ассетов, зависящих от моделей dbt](#3-creating-assets-that-depend-on-dbt-models)
- [Автоматизация моделей dbt в Dagster](#4-automating-dbt-models-in-dagster)
- [Практика: Группировка моделей dbt по слоям](#coding-practice-grouping-models)

## Обзор {% #1-overview %}

{% reading_section mode="original" %}

В третьем уроке вы загрузили модели проекта dbt в Dagster как ассеты и материализовали часть из них.

Теперь свяжем эти модели с остальным проектом Dagster. Вы используете существующие ассеты Dagster как источники dbt и настроите отображение проекта dbt с помощью класса `DagsterDbtTranslator`. В завершение автоматизируем запуск моделей dbt через Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

До сих пор модели были отдельной группой. Теперь свяжем их с Python-ассетами и научимся автоматически обновлять нужные части графа.

{% /reading_section %}

## Связывание моделей dbt с ассетами Dagster {% #2-connecting-dbt-models-to-dagster-assets %}

{% reading_section mode="original" %}

### Нужен ли собственный транслятор?

Это зависит от того, совпадают ли имена источников dbt с ключами существующих ассетов Dagster.

Класс `DagsterDbtTranslator` управляет тем, как Dagster интерпретирует узлы проекта dbt: модели, источники, seed и snapshot. Он задаёт ключи ассетов, группы, теги и метаданные. По умолчанию модель `stg_trips` получает ключ `stg_trips`, а источник `trips` из `raw_taxis` — ключ `raw_taxis/trips`.

**Стандартного транслятора достаточно**, если проект dbt самостоятельный и имена его источников уже соответствуют ключам ассетов. Это часто бывает в новых проектах, где Dagster и dbt настраиваются одновременно.

**Собственный транслятор нужен**, когда:

- Имена источников dbt не соответствуют существующим ключам Dagster. Именно это мы исправим: ассет Dagster называется `taxi_trips`, а ключ источника dbt по умолчанию — `raw_taxis/trips`.
- Нужно распределять модели по группам ассетов на основе каталогов, тегов или типов материализации dbt. Такой пример есть в практическом задании в конце урока.
- Нужно добавлять единообразные теги или метаданные всем ассетам dbt.

Переопределяйте только необходимые методы, а в остальных случаях используйте `super()`. В [справочнике API](https://docs.dagster.io/_apidocs/libraries/dagster-dbt#dagster_dbt.DagsterDbtTranslator) перечислены доступные методы: `get_asset_key`, `get_group_name`, `get_tags`, `get_metadata` и другие.

---

Источники проекта dbt — это таблицы DuckDB, созданные ассетами Dagster. Однако использующие их staging-модели (`stg_trips`, `stg_zones`) пока не связаны с ассетами (`taxi_trips`, `taxi_zones`), которые создали эти таблицы:

![Модели dbt без связей с ассетами Dagster](/images/dagster-dbt/lesson-5/unconnected-sources-assets.png)

Сообщим Dagster, что источники dbt соответствуют таблицам, создаваемым ассетами `taxi_trips` и `taxi_zones`. Для этого сопоставим ключи ассетов. При совпадении ключей Dagster объединит представления одного и того же ассета.

Например, исходный ключ источника dbt — `raw_taxis/trips`, а ключ создающего таблицу ассета Dagster — `taxi_trips`. Изменим ключ источника dbt на `taxi_trips`.

Правила преобразования узлов проекта dbt в ассеты интеграция `dagster-dbt` задаёт через `DagsterDbtTranslator`.

---

### Настройка интерпретации проекта dbt

Dagster вызывает методы `DagsterDbtTranslator` для узлов проекта и использует возвращаемые значения при настройке ассетов.

Чтобы изменить правила, создайте класс-наследник и переопределите нужные методы. Подробности — в [справочнике API](https://docs.dagster.io/_apidocs/libraries/dagster-dbt#dagster_dbt.DagsterDbtTranslator) пакета `dagster-dbt`.

Сейчас переопределим `get_asset_key`, управляющий ключами ассетов.

Откройте `defs/assets/dbt.py`:

1. Добавьте импорт `DagsterDbtTranslator` из `dagster_dbt`. Класс `AssetKey` доступен через уже импортированный модуль `dagster` под именем `dg`.
2. После импортов создайте класс `CustomizedDagsterDbtTranslator`, наследующий `DagsterDbtTranslator`:

   ```python
   class CustomizedDagsterDbtTranslator(DagsterDbtTranslator):
   ```

3. Определите в классе метод `get_asset_key`.

   Это метод экземпляра, поэтому первым параметром будет `self` согласно [соглашениям Python](https://builtin.com/software-engineering-perspectives/python-guide). Второй параметр, `dbt_resource_props`, — словарь свойств узла dbt из манифеста. Метод должен возвращать объект `AssetKey`.

    ```python
    class CustomizedDagsterDbtTranslator(DagsterDbtTranslator):
        def get_asset_key(self, dbt_resource_props):
    ```

4. Реализуйте собственные правила формирования ключей:

   1. Получите свойства `resource_type` (например, model, source, seed или snapshot) и `name` (например, `trips` или `stg_trips`) из `dbt_resource_props` и сохраните в `resource_type` и `name`:

      ```python
      def get_asset_key(self, dbt_resource_props):
          resource_type = dbt_resource_props["resource_type"]
          name = dbt_resource_props["name"]
      ```

   2. Существующие ассеты Dagster называются `taxi_trips` и `taxi_zones`, а источники dbt — `trips` и `zones`. Для совпадения ключей добавим префикс `taxi_`:

      ```python
      def get_asset_key(self, dbt_resource_props):
          resource_type = dbt_resource_props["resource_type"]
          name = dbt_resource_props["name"]
      
          return dg.AssetKey(f"taxi_{name}")
      ```

   3. Переименовывать нужно только источники, сохранив стандартные ключи моделей. Воспользуемся `super()`, чтобы для остальных узлов вызвать реализацию родительского класса:

      ```python
      def get_asset_key(self, dbt_resource_props):
          resource_type = dbt_resource_props["resource_type"]
          name = dbt_resource_props["name"]
          if resource_type == "source":
              return dg.AssetKey(f"taxi_{name}")
          else:
              return super().get_asset_key(dbt_resource_props)
      ```

      Первый собственный транслятор готов.

      {% callout %}
      > 💡 **Важно:** ключи ассетов Dagster должны быть уникальны. Если возникает `DuplicateKeyError`, добавьте журналирование и проверьте, не возвращает ли `get_asset_key` один и тот же ключ для разных узлов.
      {% /callout %}

5. Передайте экземпляр `CustomizedDagsterDbtTranslator` в аргумент `dagster_dbt_translator` декоратора `@dbt_assets`. **Обязательно создайте экземпляр класса**, добавив скобки:

   ```python
   @dbt_assets(
       manifest=dbt_project.manifest_path,
       dagster_dbt_translator=CustomizedDagsterDbtTranslator()
   )
   def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
       yield from dbt.cli(["build"], context=context).stream()
   ```

Полный файл `defs/assets/dbt.py` должен выглядеть так:

```python
# src/dagster_and_dbt/defs/assets/dbt.py
import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, dbt_assets

from dagster_and_dbt.defs.project import dbt_project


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
)
def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()
```

{% /reading_section %}

{% reading_section mode="simple" %}

Чтобы source dbt и Python-ассет стали одним узлом, их ключи должны совпадать. DagsterDbtTranslator позволяет настроить отображение имён моделей и источников в ключи ассетов.

**Примеры и практические шаги**

### Нужен ли собственный транслятор?

**Собственный транслятор нужен**, когда:

- Имена источников dbt не соответствуют существующим ключам Dagster. Именно это мы исправим: ассет Dagster называется `taxi_trips`, а ключ источника dbt по умолчанию — `raw_taxis/trips`.
- Нужно распределять модели по группам ассетов на основе каталогов, тегов или типов материализации dbt. Такой пример есть в практическом задании в конце урока.
- Нужно добавлять единообразные теги или метаданные всем ассетам dbt.

Переопределяйте только необходимые методы, а в остальных случаях используйте `super()`. В [справочнике API](https://docs.dagster.io/_apidocs/libraries/dagster-dbt#dagster_dbt.DagsterDbtTranslator) перечислены доступные методы: `get_asset_key`, `get_group_name`, `get_tags`, `get_metadata` и другие.

Источники проекта dbt — это таблицы DuckDB, созданные ассетами Dagster. Однако использующие их staging-модели (`stg_trips`, `stg_zones`) пока не связаны с ассетами (`taxi_trips`, `taxi_zones`), которые создали эти таблицы:

![Модели dbt без связей с ассетами Dagster](/images/dagster-dbt/lesson-5/unconnected-sources-assets.png)

### Настройка интерпретации проекта dbt

Dagster вызывает методы `DagsterDbtTranslator` для узлов проекта и использует возвращаемые значения при настройке ассетов.

Чтобы изменить правила, создайте класс-наследник и переопределите нужные методы. Подробности — в [справочнике API](https://docs.dagster.io/_apidocs/libraries/dagster-dbt#dagster_dbt.DagsterDbtTranslator) пакета `dagster-dbt`.

Откройте `defs/assets/dbt.py`:

1. Добавьте импорт `DagsterDbtTranslator` из `dagster_dbt`. Класс `AssetKey` доступен через уже импортированный модуль `dagster` под именем `dg`.
2. После импортов создайте класс `CustomizedDagsterDbtTranslator`, наследующий `DagsterDbtTranslator`:

   ```python
   class CustomizedDagsterDbtTranslator(DagsterDbtTranslator):
   ```

3. Определите в классе метод `get_asset_key`.

   Это метод экземпляра, поэтому первым параметром будет `self` согласно [соглашениям Python](https://builtin.com/software-engineering-perspectives/python-guide). Второй параметр, `dbt_resource_props`, — словарь свойств узла dbt из манифеста. Метод должен возвращать объект `AssetKey`.

    ```python
    class CustomizedDagsterDbtTranslator(DagsterDbtTranslator):
        def get_asset_key(self, dbt_resource_props):
    ```

4. Реализуйте собственные правила формирования ключей:

   1. Получите свойства `resource_type` (например, model, source, seed или snapshot) и `name` (например, `trips` или `stg_trips`) из `dbt_resource_props` и сохраните в `resource_type` и `name`:

      ```python
      def get_asset_key(self, dbt_resource_props):
          resource_type = dbt_resource_props["resource_type"]
          name = dbt_resource_props["name"]
      ```

   2. Существующие ассеты Dagster называются `taxi_trips` и `taxi_zones`, а источники dbt — `trips` и `zones`. Для совпадения ключей добавим префикс `taxi_`:

      ```python
      def get_asset_key(self, dbt_resource_props):
          resource_type = dbt_resource_props["resource_type"]
          name = dbt_resource_props["name"]
      
          return dg.AssetKey(f"taxi_{name}")
      ```

   3. Переименовывать нужно только источники, сохранив стандартные ключи моделей. Воспользуемся `super()`, чтобы для остальных узлов вызвать реализацию родительского класса:

      ```python
      def get_asset_key(self, dbt_resource_props):
          resource_type = dbt_resource_props["resource_type"]
          name = dbt_resource_props["name"]
          if resource_type == "source":
              return dg.AssetKey(f"taxi_{name}")
          else:
              return super().get_asset_key(dbt_resource_props)
      ```

      Первый собственный транслятор готов.

      {% callout %}
      > 💡 **Важно:** ключи ассетов Dagster должны быть уникальны. Если возникает `DuplicateKeyError`, добавьте журналирование и проверьте, не возвращает ли `get_asset_key` один и тот же ключ для разных узлов.
      {% /callout %}

5. Передайте экземпляр `CustomizedDagsterDbtTranslator` в аргумент `dagster_dbt_translator` декоратора `@dbt_assets`. **Обязательно создайте экземпляр класса**, добавив скобки:

   ```python
   @dbt_assets(
       manifest=dbt_project.manifest_path,
       dagster_dbt_translator=CustomizedDagsterDbtTranslator()
   )
   def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
       yield from dbt.cli(["build"], context=context).stream()
   ```

Полный файл `defs/assets/dbt.py` должен выглядеть так:

```python
# src/dagster_and_dbt/defs/assets/dbt.py
import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, dbt_assets

from dagster_and_dbt.defs.project import dbt_project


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
)
def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()
```

{% /reading_section %}

## Создание ассетов, зависящих от моделей dbt {% #3-creating-assets-that-depend-on-dbt-models %}

{% reading_section mode="original" %}

Вы загрузили модели dbt как ассеты Dagster и связали их с исходными ассетами. Но модель dbt не всегда завершает пайплайн: после неё может потребоваться построить график, обновить дашборд или отправить данные в Salesforce.

Создадим ассет Dagster, зависящий от модели dbt. Сначала рассчитаем метрики в dbt, затем построим по ним график на Python.

В агломерации Нью-Йорка есть три крупных аэропорта: JFK, LGA и EWR. Проверим, как аэропорт прибытия связан с конечным районом поездки. Например, сколько поездок в Куинс началось в LGA?

---

### Создание модели dbt

Определим модель, вычисляющую метрики по созданным ранее staging-моделям.

В каталоге `src/dagster_and_dbt/analytics/models`:

1. Создайте каталог `marts`.
2. Создайте в нём файл `location_metrics.sql`.
3. Добавьте следующий код:

    ```sql
    with
        trips as (
            select *
            from {{ ref('stg_trips') }}
        ),
        zones as (
            select *
            from {{ ref('stg_zones') }}
        ),
        trips_by_zone as (
            select
                pickup_zones.zone_name as zone,
                dropoff_zones.borough as destination_borough,
                pickup_zones.is_airport as from_airport,
                count(*) as trips,
                sum(trips.trip_distance) as total_distance,
                sum(trips.duration) as total_duration,
                sum(trips.total_amount) as fare,
                sum(case when duration > 30 then 1 else 0 end) as trips_over_30_min
            from trips
            left join zones as pickup_zones on trips.pickup_zone_id = pickup_zones.zone_id
            left join zones as dropoff_zones on trips.dropoff_zone_id = dropoff_zones.zone_id
            group by all
        )
    select *
    from trips_by_zone
    ```

4. В интерфейсе Dagster перезагрузите code location.
5. Найдите и материализуйте новый ассет dbt `location_metrics`:

   ![Новый ассет dbt location_metrics в Dagster](/images/dagster-dbt/lesson-5/new-location-metrics-asset.png)

---

### Создание ассета Dagster

Создадим ассет, использующий столбцы `location_metrics` для отображения числа поездок из каждого аэропорта по районам назначения.

#### Добавление константы

В конец `defs/assets/constants.py` добавьте строковую константу, задающую путь к графику:

```python
AIRPORT_TRIPS_FILE_PATH = get_path_for_env(os.path.join("data", "outputs", "airport_trips.png"))
``` 

Вспомогательная функция `get_path_for_env` определена в этом файле и не относится к API Dagster. Она понадобится в седьмом уроке при развёртывании проекта Dagster и dbt.

#### Создание ассета airport_trips

1. Откройте `defs/assets/metrics.py`.
2. В конце файла определите функцию `airport_trips`. Она принимает существующий ресурс `database` типа `DuckDBResource` и возвращает `MaterializeResult` с метаданными:

    ```python
    def airport_trips(database: DuckDBResource) -> dg.MaterializeResult:
    ```

3. Добавьте декоратор ассета, указав модель `location_metrics` как зависимость:

    ```python
    @dg.asset(
        deps=["location_metrics"],
    )
    def airport_trips(database: DuckDBResource) -> dg.MaterializeResult:
    ```

   **Примечание:** Dagster рассматривает модели dbt как обычные ассеты, поэтому зависимость задаётся тем же способом.

4. Заполните тело функции: запросите данные, постройте график, сохраните изображение в файл и добавьте предпросмотр в метаданные. Получится следующий ассет:

   ```python
   # src/dagster_and_dbt/defs/assets/metrics.py
   @dg.asset(
       deps=["location_metrics"],
   )
   def airport_trips(database: DuckDBResource) -> dg.MaterializeResult:
       """
           A chart of where trips from the airport go
       """

       query = """
           select
               zone,
               destination_borough,
               trips
           from location_metrics
           where from_airport
       """
       with database.get_connection() as conn:
           airport_trips = conn.execute(query).fetch_df()

       # Plot bars
       fig, ax = plt.subplots(figsize=(10, 6))

       # Group data by destination_borough and plot the bar chart
       airport_trips.groupby(['zone', 'destination_borough']).sum()['trips'].unstack().plot(
           kind='bar', stacked=True, ax=ax
       )

       # Customize the plot
       ax.set_xlabel("Zone")
       ax.set_ylabel("Number of Trips")
       ax.set_title("Trips from Airport by Destination Borough")
       ax.legend(title="Destination Borough")

       # Save the image
       plt.savefig(constants.AIRPORT_TRIPS_FILE_PATH, format="png", bbox_inches="tight")
       plt.close(fig)

       # Convert the image data to base64
       with open(constants.AIRPORT_TRIPS_FILE_PATH, "rb") as file:
           image_data = file.read()

        # Convert the image data to base64
       base64_data = base64.b64encode(image_data).decode('utf-8')
       md_content = f"![Image](data:image/jpeg;base64,{base64_data})"

       return dg.MaterializeResult(
           metadata={
               "preview": dg.MetadataValue.md(md_content)
           }
       )
   ```

5. Перезагрузите code location. Новый ассет `airport_trips` появится в группе `metrics`. Граф покажет его зависимость от ассета dbt `location_metrics`:

   ![Ассет airport_trips в графе Dagster](/images/dagster-dbt/lesson-5/airport-trips-asset.png)

---

### Типичные метаданные MaterializeResult

Ассет `airport_trips` вернул предпросмотр графика, но `MaterializeResult` принимает любые метаданные, полезные для наблюдаемости:

| Назначение | Тип MetadataValue | Пример |
|---|---|---|
| Число строк | `MetadataValue.int()` | `{"row_count": dg.MetadataValue.int(n_rows)}` |
| Предпросмотр таблицы в Markdown | `MetadataValue.md()` | `{"preview": dg.MetadataValue.md(df.to_markdown())}` |
| График или изображение | `MetadataValue.md()` | URI данных в base64, как в примере выше |
| Путь к выходному файлу | `MetadataValue.path()` | `{"output": dg.MetadataValue.path(file_path)}` |
| Внешняя ссылка | `MetadataValue.url()` | `{"dashboard": dg.MetadataValue.url(url)}` |

В одном словаре `metadata` можно объединять несколько значений:

```python
return dg.MaterializeResult(
    metadata={
        "row_count": dg.MetadataValue.int(n_rows),
        "preview": dg.MetadataValue.md(df.head(10).to_markdown()),
    }
)
```

Сами ассеты dbt не используют `MaterializeResult`: при вызове `yield from dbt.cli([...]).stream()` интеграция `dagster-dbt` автоматически передаёт события материализации каждой модели. `MaterializeResult` нужен для написанных вами ассетов Dagster на Python, например `airport_trips`, расположенных ниже по графу зависимостей.

{% /reading_section %}

{% reading_section mode="simple" %}

Python может использовать таблицу, которую создала модель dbt. Объяви зависимость от её ключа, затем читай результат из хранилища.

**Примеры и практические шаги**

### Создание модели dbt

В каталоге `src/dagster_and_dbt/analytics/models`:

1. Создайте каталог `marts`.
2. Создайте в нём файл `location_metrics.sql`.
3. Добавьте следующий код:

    ```sql
    with
        trips as (
            select *
            from {{ ref('stg_trips') }}
        ),
        zones as (
            select *
            from {{ ref('stg_zones') }}
        ),
        trips_by_zone as (
            select
                pickup_zones.zone_name as zone,
                dropoff_zones.borough as destination_borough,
                pickup_zones.is_airport as from_airport,
                count(*) as trips,
                sum(trips.trip_distance) as total_distance,
                sum(trips.duration) as total_duration,
                sum(trips.total_amount) as fare,
                sum(case when duration > 30 then 1 else 0 end) as trips_over_30_min
            from trips
            left join zones as pickup_zones on trips.pickup_zone_id = pickup_zones.zone_id
            left join zones as dropoff_zones on trips.dropoff_zone_id = dropoff_zones.zone_id
            group by all
        )
    select *
    from trips_by_zone
    ```

4. В интерфейсе Dagster перезагрузите code location.
5. Найдите и материализуйте новый ассет dbt `location_metrics`:

   ![Новый ассет dbt location_metrics в Dagster](/images/dagster-dbt/lesson-5/new-location-metrics-asset.png)

#### Добавление константы

В конец `defs/assets/constants.py` добавьте строковую константу, задающую путь к графику:

```python
AIRPORT_TRIPS_FILE_PATH = get_path_for_env(os.path.join("data", "outputs", "airport_trips.png"))
``` 

#### Создание ассета airport_trips

1. Откройте `defs/assets/metrics.py`.
2. В конце файла определите функцию `airport_trips`. Она принимает существующий ресурс `database` типа `DuckDBResource` и возвращает `MaterializeResult` с метаданными:

    ```python
    def airport_trips(database: DuckDBResource) -> dg.MaterializeResult:
    ```

3. Добавьте декоратор ассета, указав модель `location_metrics` как зависимость:

    ```python
    @dg.asset(
        deps=["location_metrics"],
    )
    def airport_trips(database: DuckDBResource) -> dg.MaterializeResult:
    ```

   **Примечание:** Dagster рассматривает модели dbt как обычные ассеты, поэтому зависимость задаётся тем же способом.

4. Заполните тело функции: запросите данные, постройте график, сохраните изображение в файл и добавьте предпросмотр в метаданные. Получится следующий ассет:

   ```python
   # src/dagster_and_dbt/defs/assets/metrics.py
   @dg.asset(
       deps=["location_metrics"],
   )
   def airport_trips(database: DuckDBResource) -> dg.MaterializeResult:
       """
           A chart of where trips from the airport go
       """

       query = """
           select
               zone,
               destination_borough,
               trips
           from location_metrics
           where from_airport
       """
       with database.get_connection() as conn:
           airport_trips = conn.execute(query).fetch_df()

       # Plot bars
       fig, ax = plt.subplots(figsize=(10, 6))

       # Group data by destination_borough and plot the bar chart
       airport_trips.groupby(['zone', 'destination_borough']).sum()['trips'].unstack().plot(
           kind='bar', stacked=True, ax=ax
       )

       # Customize the plot
       ax.set_xlabel("Zone")
       ax.set_ylabel("Number of Trips")
       ax.set_title("Trips from Airport by Destination Borough")
       ax.legend(title="Destination Borough")

       # Save the image
       plt.savefig(constants.AIRPORT_TRIPS_FILE_PATH, format="png", bbox_inches="tight")
       plt.close(fig)

       # Convert the image data to base64
       with open(constants.AIRPORT_TRIPS_FILE_PATH, "rb") as file:
           image_data = file.read()

        # Convert the image data to base64
       base64_data = base64.b64encode(image_data).decode('utf-8')
       md_content = f"![Image](data:image/jpeg;base64,{base64_data})"

       return dg.MaterializeResult(
           metadata={
               "preview": dg.MetadataValue.md(md_content)
           }
       )
   ```

5. Перезагрузите code location. Новый ассет `airport_trips` появится в группе `metrics`. Граф покажет его зависимость от ассета dbt `location_metrics`:

   ![Ассет airport_trips в графе Dagster](/images/dagster-dbt/lesson-5/airport-trips-asset.png)

### Типичные метаданные MaterializeResult

Ассет `airport_trips` вернул предпросмотр графика, но `MaterializeResult` принимает любые метаданные, полезные для наблюдаемости:

| Назначение | Тип MetadataValue | Пример |
|---|---|---|
| Число строк | `MetadataValue.int()` | `{"row_count": dg.MetadataValue.int(n_rows)}` |
| Предпросмотр таблицы в Markdown | `MetadataValue.md()` | `{"preview": dg.MetadataValue.md(df.to_markdown())}` |
| График или изображение | `MetadataValue.md()` | URI данных в base64, как в примере выше |
| Путь к выходному файлу | `MetadataValue.path()` | `{"output": dg.MetadataValue.path(file_path)}` |
| Внешняя ссылка | `MetadataValue.url()` | `{"dashboard": dg.MetadataValue.url(url)}` |

В одном словаре `metadata` можно объединять несколько значений:

```python
return dg.MaterializeResult(
    metadata={
        "row_count": dg.MetadataValue.int(n_rows),
        "preview": dg.MetadataValue.md(df.head(10).to_markdown()),
    }
)
```

{% /reading_section %}

## Автоматизация моделей dbt в Dagster {% #4-automating-dbt-models-in-dagster %}

{% reading_section mode="original" %}

Модели dbt уже включены в регулярное выполнение благодаря существующему расписанию проекта Dagster.

Откройте **Jobs** в интерфейсе Dagster и выберите `trip_update_job`. Среди ассетов задания уже есть модели dbt:

![Ассеты dbt в задании trip_update_job](/images/dagster-dbt/lesson-5/trip-update-job-dbt-assets.png)

Откройте `defs/jobs.py` и рассмотрите определение `trip_update_job`:

```python
# src/dagster_and_dbt/defs/jobs.py
trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    partitions_def=monthly_partition,
    selection=dg.AssetSelection.all() - trips_by_week - adhoc_request
)
```

Модели включены в задание благодаря `AssetSelection.all()`. После загрузки проекта dbt в Dagster его модели становятся ассетами и участвуют в обычном выборе ассетов.

---

### Исключение отдельных моделей dbt

Интеграция Dagster учитывает привычные способы работы с dbt и предоставляет вспомогательные функции с его синтаксисом выбора моделей. Используем одну из них для явного исключения моделей из задания.

Предположим, вы вместе с аналитическим инженером дорабатываете `stg_trips` и планируете добавить зависимые модели. Пока пайплайн нестабилен, нужно исключить `stg_trips` и все нижестоящие модели dbt из регулярного задания. Ваш коллега хорошо знает dbt, но пока мало знаком с Dagster.

Функция [`build_dbt_asset_selection`](https://docs.dagster.io/_apidocs/libraries/dagster-dbt#dagster_dbt.build_dbt_asset_selection) позволяет использовать привычный синтаксис dbt. Она принимает:

- Список определений `@dbt_assets`, из которых выбираются модели.
- Строку выбора моделей в [синтаксисе dbt](https://docs.getdbt.com/reference/node-selection/syntax).

Функция возвращает `AssetSelection` для подходящих моделей dbt.

1. В начало `defs/jobs.py` добавьте импорты `dbt_analytics` из `assets.dbt` и `build_dbt_asset_selection` из `dagster_dbt`:

    ```python
    from dagster_and_dbt.defs.assets.dbt import dbt_analytics
    from dagster_dbt import build_dbt_asset_selection
    ```

2. После остальных выражений выбора определите `dbt_trips_selection`. Передайте `dbt_analytics` и строку, выбирающую `stg_trips` со всеми нижестоящими моделями dbt:

    ```python
    dbt_trips_selection = build_dbt_asset_selection([dbt_analytics], "stg_trips+")
    ```

3. Вычтите `dbt_trips_selection` из аргумента `selection` задания `trip_update_job`:

    ```python
    trip_update_job = dg.define_asset_job(
        name="trip_update_job",
        partitions_def=monthly_partition,
        selection=dg.AssetSelection.all() - trips_by_week - adhoc_request - dbt_trips_selection
    )
    ```

4. Перезагрузите code location и убедитесь, что выбранные модели dbt больше не входят в `trip_update_job`:

   ![Задание trip_update_job после исключения моделей dbt](/images/dagster-dbt/lesson-5/job-with-dbt-models.png)

Ассет `airport_trips` по-прежнему включён в задание: `build_dbt_asset_selection` выбирает только _модели dbt_, не охватывая написанные вами ассеты Dagster.

Чтобы исключить также `airport_trips` и другие нижестоящие ассеты, используйте метод Dagster `.downstream()`. Теперь `+` в селекторе dbt не нужен:

```python
dbt_trips_selection = build_dbt_asset_selection([dbt_analytics], "stg_trips").downstream()
```

Перезагрузите code location и ещё раз проверьте состав `trip_update_job`.

{% callout %}
> 💡 Для быстрого создания задания и расписания на основе выбора моделей dbt можно использовать похожую функцию [`build_schedule_from_dbt_selection`](https://docs.dagster.io/_apidocs/libraries/dagster-dbt#dagster_dbt.build_schedule_from_dbt_selection).
{% /callout %}

{% /reading_section %}

{% reading_section mode="simple" %}

Job выбирает модели по графу, расписание задаёт время. Можно исключить модели, которые обновляются по другим правилам.

**Примеры и практические шаги**

Откройте **Jobs** в интерфейсе Dagster и выберите `trip_update_job`. Среди ассетов задания уже есть модели dbt:

![Ассеты dbt в задании trip_update_job](/images/dagster-dbt/lesson-5/trip-update-job-dbt-assets.png)

Откройте `defs/jobs.py` и рассмотрите определение `trip_update_job`:

```python
# src/dagster_and_dbt/defs/jobs.py
trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    partitions_def=monthly_partition,
    selection=dg.AssetSelection.all() - trips_by_week - adhoc_request
)
```

### Исключение отдельных моделей dbt

Предположим, вы вместе с аналитическим инженером дорабатываете `stg_trips` и планируете добавить зависимые модели. Пока пайплайн нестабилен, нужно исключить `stg_trips` и все нижестоящие модели dbt из регулярного задания. Ваш коллега хорошо знает dbt, но пока мало знаком с Dagster.

Функция [`build_dbt_asset_selection`](https://docs.dagster.io/_apidocs/libraries/dagster-dbt#dagster_dbt.build_dbt_asset_selection) позволяет использовать привычный синтаксис dbt. Она принимает:

- Список определений `@dbt_assets`, из которых выбираются модели.
- Строку выбора моделей в [синтаксисе dbt](https://docs.getdbt.com/reference/node-selection/syntax).

Функция возвращает `AssetSelection` для подходящих моделей dbt.

1. В начало `defs/jobs.py` добавьте импорты `dbt_analytics` из `assets.dbt` и `build_dbt_asset_selection` из `dagster_dbt`:

    ```python
    from dagster_and_dbt.defs.assets.dbt import dbt_analytics
    from dagster_dbt import build_dbt_asset_selection
    ```

2. После остальных выражений выбора определите `dbt_trips_selection`. Передайте `dbt_analytics` и строку, выбирающую `stg_trips` со всеми нижестоящими моделями dbt:

    ```python
    dbt_trips_selection = build_dbt_asset_selection([dbt_analytics], "stg_trips+")
    ```

3. Вычтите `dbt_trips_selection` из аргумента `selection` задания `trip_update_job`:

    ```python
    trip_update_job = dg.define_asset_job(
        name="trip_update_job",
        partitions_def=monthly_partition,
        selection=dg.AssetSelection.all() - trips_by_week - adhoc_request - dbt_trips_selection
    )
    ```

4. Перезагрузите code location и убедитесь, что выбранные модели dbt больше не входят в `trip_update_job`:

   ![Задание trip_update_job после исключения моделей dbt](/images/dagster-dbt/lesson-5/job-with-dbt-models.png)

Чтобы исключить также `airport_trips` и другие нижестоящие ассеты, используйте метод Dagster `.downstream()`. Теперь `+` в селекторе dbt не нужен:

```python
dbt_trips_selection = build_dbt_asset_selection([dbt_analytics], "stg_trips").downstream()
```

Перезагрузите code location и ещё раз проверьте состав `trip_update_job`.

{% callout %}
> 💡 Для быстрого создания задания и расписания на основе выбора моделей dbt можно использовать похожую функцию [`build_schedule_from_dbt_selection`](https://docs.dagster.io/_apidocs/libraries/dagster-dbt#dagster_dbt.build_schedule_from_dbt_selection).
{% /callout %}

{% /reading_section %}

## Практика: Группировка моделей dbt по слоям {% #coding-practice-grouping-models %}

{% reading_section mode="original" %}

Переопределите метод `get_group_name` в `CustomizedDagsterDbtTranslator`, чтобы группировать модели dbt по слоям (`marts` и `staging`).

**Подсказка:** `dbt_resource_props` — словарь Python примерно такой структуры:

```json
{
    "database": "data",
    "schema": "main",
    "name": "stg_trips",
    "resource_type": "model",
    "package_name": "analytics",
    "path": "staging/stg_trips.sql",
    "original_file_path": "models/staging/stg_trips.sql",
    "unique_id": "model.analytics.stg_trips",
    "fqn": ["analytics", "staging", "stg_trips"],
    "alias": "stg_trips",
    ... #other properties
}
```

Метод `get_group_name` должен вернуть строку с именем группы. Какое свойство `dbt_resource_props` можно использовать, возможно обратившись к элементу по индексу, чтобы получить слой модели, например `marts` или `staging`?

---

### Проверка решения

Ваш метод должен выглядеть примерно так. Нажмите **View answer**, чтобы увидеть ответ:

```python {% obfuscated="true" %}
def get_group_name(self, dbt_resource_props):
    return dbt_resource_props["fqn"][1]
```

{% /reading_section %}

{% reading_section mode="simple" %}

Раздели модели на группы по назначению, например staging и итоговые модели. Группы помогают читать граф и выбирать нужный участок для запуска.

**Примеры и практические шаги**

**Подсказка:** `dbt_resource_props` — словарь Python примерно такой структуры:

```json
{
    "database": "data",
    "schema": "main",
    "name": "stg_trips",
    "resource_type": "model",
    "package_name": "analytics",
    "path": "staging/stg_trips.sql",
    "original_file_path": "models/staging/stg_trips.sql",
    "unique_id": "model.analytics.stg_trips",
    "fqn": ["analytics", "staging", "stg_trips"],
    "alias": "stg_trips",
    ... #other properties
}
```

### Проверка решения

Ваш метод должен выглядеть примерно так. Нажмите **View answer**, чтобы увидеть ответ:

```python {% obfuscated="true" %}
def get_group_name(self, dbt_resource_props):
    return dbt_resource_props["fqn"][1]
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
