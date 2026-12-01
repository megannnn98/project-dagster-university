---
title: 'Урок 9: Сенсоры'
module: 'dagster_essentials'
lesson: '9'
---

# Урок 9: Сенсоры

[К оглавлению курса](/dagster-essentials)

## Содержание

- [Обзор](#0-overview)
- [Что такое сенсор?](#1-whats-a-sensor)
- [Настройка создания ассета](#2-configuring-asset-creation)
- [Создание ассета, запускаемого сенсором](#3-creating-an-asset-triggered-by-a-sensor)
- [Создание задания](#4-creating-a-job)
- [Создание сенсора](#5-building-the-sensor)
- [Обновление объекта Definitions](#6-updating-the-definitions-object)
- [Сенсоры в интерфейсе Dagster](#7-sensors-dagster-ui)
- [Включение сенсора](#8-enabling-the-sensor)

## Обзор {% #0-overview %}

В уроке 7 ты написал расписание ежемесячного запуска пайплайнов. Расписания — лишь один из способов инициировать материализацию ассетов в Dagster.

Запуски по событиям часто встречаются в реальной жизни. Например, когда в пекарню доставляют ингредиенты, их нужно перенести на кухню. Как и при приготовлении печенья, пайплайнам данных может требоваться реагировать на события. В Dagster для автоматизации подобных сценариев можно использовать **сенсоры**.

## Что такое сенсор? {% #1-whats-a-sensor %}

Сенсоры позволяют программно отслеживать определённое событие и инициировать запуски на его основе. Сенсоры регулярно выполняют проверку и логику, определяющую, нужно ли инициировать запуск. По умолчанию минимальный интервал проверки сенсоров в Dagster составляет 30 секунд. Они часто используются в ситуациях, когда требуется материализовать ассет после какого-либо события, например:

- В определённом месте, например Amazon S3, появляется новый файл.
- Материализован другой ассет.
- Во внешней системе освободилось место для рабочего процесса.

---

### В этом уроке

Рассмотрим гипотетический сценарий. Допустим, заинтересованные в отчётах о поездках на такси специалисты проводят разовый исследовательский анализ количества поездок в разных районах города (например, Манхэттене или Бруклине) за определённые интервалы времени. Они хотят отвечать на вопросы вроде:

> «Как декабрьские праздники влияют на количество поездок в часы пик на Манхэттене?»

Они регулярно задают похожие вопросы, и это отнимает много твоего времени и ресурсов. Поэтому ты хочешь автоматизировать процесс, предоставив им возможность самостоятельно получать отчёты.

Ты создал форму приёма запросов, которая формирует структурированный JSON с запросом и помещает его в каталог `data/requests` проекта Dagster. Теперь автоматизируем ответы на разовые запросы: сенсор будет отслеживать поступление новых запросов. Когда в каталоге появляется новый JSON-файл, представляющий запрос, сенсор инициирует материализацию ассета. Если сенсор уже материализовал отчёты для всех обновлённых файлов в каталоге, он не инициирует новых материализаций.

Чтобы выполнить эти требования, мы:

1. Напишем механизм настройки материализации ассета для каждого запроса.
2. Создадим новый ассет, формирующий отчёт по каждому запросу.
3. Добавим сенсор, отслеживающий поступление запросов.

## Настройка создания ассета {% #2-configuring-asset-creation %}

Настройка создания ассетов не является особенностью сенсоров. Однако при материализации ассетов может потребоваться настраивать часть логики в зависимости от способа запуска. Например, можно персонализировать письмо, обращаясь к читателю по имени, и отправить его на его адрес.

В данном случае необходимо настраивать материализацию ассета в зависимости от района города и диапазона дат, указанных в запросе.

Такие настройки чаще всего задаются на уровне запуска и могут передаваться из расписаний и сенсоров. Кроме того, при ручном запуске их можно настраивать через интерфейс Dagster.

Напишем новую конфигурацию, которую сможем использовать для настройки материализации ассета.

1. Используй `dg` для создания каркаса файла нового ассета:

   ```bash
   dg scaffold defs dagster.asset assets/requests.py
   ```

2. Добавь следующий импорт в начало файла (`defs/assets/requests.py`):

   ```python
   import dagster as dg
   ```

3. Определи новый подкласс конфигурации `AdhocRequestsConfig` со следующими атрибутами типа `str`:
   - `filename`: имя JSON-файла запроса.
   - `borough`: анализируемый район Нью-Йорка. Значение должно быть одним из следующих: `Manhattan`, `Brooklyn`, `Queens`, `Bronx` или `Staten Island`.
   - `start_date`: начало диапазона дат запроса в формате `YYYY-MM-DD`.
   - `end_date`: конец диапазона дат запроса в формате `YYYY-MM-DD`.

Файл `requests.py` должен выглядеть примерно так:

```python
# src/dagster_essentials/defs/assets/requests.py
import dagster as dg

class AdhocRequestConfig(dg.Config):
    filename: str
    borough: str
    start_date: str
    end_date: str
```
   При создании пользовательских конфигураций в качестве базового класса используется `Config`.

## Создание ассета, запускаемого сенсором {% #3-creating-an-asset-triggered-by-a-sensor %}

Теперь, когда определён способ настройки материализации ассета, создадим ассет для разовых отчётов.

1. Добавь следующие импорты в `defs/assets/requests.py`:

   ```python
   # src/dagster_essentials/defs/assets/requests.py
   import dagster as dg
   from dagster_duckdb import DuckDBResource

   import matplotlib.pyplot as plt

   from dagster_essentials.defs.assets import constants
   ```

2. Создай новый ассет `adhoc_request` со следующими параметрами и зависимостями:

   1. `config` с аннотацией типа `AdhocRequestConfig`.
   2. Ассеты `taxi_zones` и `taxi_trips` в качестве зависимостей.
   3. `database` с аннотацией типа `DuckDBResource` для выполнения запросов к DuckDB.

   На данном этапе ассет должен выглядеть так:

   ```python
   @dg.asset(
       deps=["taxi_zones", "taxi_trips"]
   )
   def adhoc_request(config: AdhocRequestConfig, database: DuckDBResource) -> None:
   ```

3. При сохранении отчёта в файл его имя должно быть похоже на имя запроса. В файле `defs/assets/constants.py` уже предусмотрен шаблон `REQUEST_DESTINATION_TEMPLATE_FILE_PATH`.

   Сформируй имя файла с помощью шаблона, удалив расширение `.json` из имени файла запроса:

   ```python
   file_path = constants.REQUEST_DESTINATION_TEMPLATE_FILE_PATH.format(config.filename.split('.')[0])
   ```

4. Далее напиши SQL-запрос, который:

   - Отфильтровывает поездки, начавшиеся за пределами указанного района или диапазона дат.
   - Агрегирует данные по дню недели и часу начала поездки.

     Например:

     ```python
     query = """
       select
         date_part('hour', pickup_datetime) as hour_of_day,
         date_part('dayofweek', pickup_datetime) as day_of_week_num,
         case date_part('dayofweek', pickup_datetime)
           when 0 then 'Sunday'
           when 1 then 'Monday'
           when 2 then 'Tuesday'
           when 3 then 'Wednesday'
           when 4 then 'Thursday'
           when 5 then 'Friday'
           when 6 then 'Saturday'
         end as day_of_week,
         count(*) as num_trips
       from trips
       left join zones on trips.pickup_zone_id = zones.zone_id
       where pickup_datetime >= ?
       and pickup_datetime < ?
       and pickup_zone_id in (
         select zone_id
         from zones
         where borough = ?
       )
       group by 1, 2
       order by 1, 2 asc
     """
     ```

5. Выполни запрос в DuckDB и сохрани результат в виде DataFrame. Значения конфигурации подставляются вместо заполнителей `?` как параметры запроса, а не форматируются внутри строки SQL. Поэтому содержимое запроса пользователя не может изменить структуру SQL-запроса:

   ```python
   with database.get_connection() as conn:
       results = conn.execute(
           query, [config.start_date, config.end_date, config.borough]
       ).fetch_df()
   ```

6. Теперь, когда данные запроса сохранены в переменной `results` как DataFrame, воспользуйся библиотекой Matplotlib для визуализации количества поездок по времени суток в указанном районе с разбивкой по дням недели:

   ```python
   fig, ax = plt.subplots(figsize=(10, 6))

   # Pivot data for stacked bar chart
   results_pivot = results.pivot(index="hour_of_day", columns="day_of_week", values="num_trips")
   results_pivot.plot(kind="bar", stacked=True, ax=ax, colormap="viridis")

   ax.set_title(f"Number of trips by hour of day in {config.borough}, from {config.start_date} to {config.end_date}")
   ax.set_xlabel("Hour of Day")
   ax.set_ylabel("Number of Trips")
   ax.legend(title="Day of Week")

   plt.xticks(rotation=45)
   plt.tight_layout()
   ```

7. Наконец, сохрани отчёт в целевой файл, указанный в ранее объявленной переменной `file_path`:

   ```python
   plt.savefig(file_path)
   plt.close(fig)
   ```

Убедись, что файл `requests.py` выглядит как следующий код:

```python
# src/dagster_essentials/defs/assets/requests.py
import dagster as dg
from dagster_duckdb import DuckDBResource

import matplotlib.pyplot as plt

from dagster_essentials.defs.assets import constants

class AdhocRequestConfig(dg.Config):
    filename: str
    borough: str
    start_date: str
    end_date: str

@dg.asset(
    deps=["taxi_zones", "taxi_trips"]
)
def adhoc_request(config: AdhocRequestConfig, database: DuckDBResource) -> None:
    """
      The response to an request made in the `requests` directory.
      See `requests/README.md` for more information.
    """

    # strip the file extension from the filename, and use it as the output filename
    file_path = constants.REQUEST_DESTINATION_TEMPLATE_FILE_PATH.format(config.filename.split('.')[0])

    # count the number of trips that picked up in a given borough, aggregated by time of day and hour of day
    query = """
        select
          date_part('hour', pickup_datetime) as hour_of_day,
          date_part('dayofweek', pickup_datetime) as day_of_week_num,
          case date_part('dayofweek', pickup_datetime)
            when 0 then 'Sunday'
            when 1 then 'Monday'
            when 2 then 'Tuesday'
            when 3 then 'Wednesday'
            when 4 then 'Thursday'
            when 5 then 'Friday'
            when 6 then 'Saturday'
          end as day_of_week,
          count(*) as num_trips
        from trips
        left join zones on trips.pickup_zone_id = zones.zone_id
        where pickup_datetime >= ?
        and pickup_datetime < ?
        and pickup_zone_id in (
          select zone_id
          from zones
          where borough = ?
        )
        group by 1, 2
        order by 1, 2 asc
    """

    # pass the config values as query parameters, so they can't change the SQL itself
    with database.get_connection() as conn:
        results = conn.execute(
            query, [config.start_date, config.end_date, config.borough]
        ).fetch_df()

    fig, ax = plt.subplots(figsize=(10, 6))
    
    # Pivot data for stacked bar chart
    results_pivot = results.pivot(index="hour_of_day", columns="day_of_week", values="num_trips")
    results_pivot.plot(kind="bar", stacked=True, ax=ax, colormap="viridis")
    
    ax.set_title(f"Number of trips by hour of day in {config.borough}, from {config.start_date} to {config.end_date}")
    ax.set_xlabel("Hour of Day")
    ax.set_ylabel("Number of Trips")
    ax.legend(title="Day of Week")
    
    plt.xticks(rotation=45)
    plt.tight_layout()
    
    plt.savefig(file_path)
    plt.close(fig)
```

## Создание задания {% #4-creating-a-job %}

Далее создай задание для материализации нового ассета `adhoc_request`. Оно будет практически идентично заданиям из урока 7.

Открой файл `defs/jobs.py` и добавь следующие строки перед `trip_update_job`, чтобы создать задание для разовых запросов:

```python
# src/dagster_essentials/defs/jobs.py
adhoc_request = dg.AssetSelection.assets(["adhoc_request"])

adhoc_request_job = dg.define_asset_job(
    name="adhoc_request_job",
    selection=adhoc_request,
)
```

Также необходимо обновить существующее задание `trip_update_job`. Используемая в нём исходная выборка `AssetSelection.all()` выберет и новый ассет `adhoc_request`, но нам это не нужно. Как и в случае исключения ассета `trips_by_week`, исключим из выборки ассет `adhoc_request`, как показано ниже:

```python
# src/dagster_essentials/defs/jobs.py
trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    partitions_def=monthly_partition,
    selection=dg.AssetSelection.all() - trips_by_week - adhoc_request
)
```

## Создание сенсора {% #5-building-the-sensor %}

Теперь, когда новый ассет и конфигурация настроены, создадим сенсор, реагирующий на события материализацией ассета `adhoc_request`.

В общих чертах мы будем отслеживать появление новых запросов в виде JSON-файлов в каталоге `data/requests`, предполагать, что файл содержит корректные значения, и инициировать запуск `adhoc_request_job`, используя значения запроса в качестве конфигурации. Конфигурация этого запуска будет доступна ассету `adhoc_request` во время материализации.

---

### Курсоры сенсоров

Прежде чем приступить к созданию сенсора, поговорим о его **курсоре (cursor)**.

Курсор — сохранённое значение, используемое для управления состоянием сенсора. Создаваемый сенсор использует курсор, чтобы отслеживать запросы, для которых уже сформированы отчёты. Другие примеры использования курсора — хранение идентификатора последней полученной записи или позиции, на которой закончилось предыдущее вычисление.

Сенсор будет получать все имена файлов в каталоге `data/requests`, сравнивать их со списком уже просмотренных файлов, сохранённым в курсоре, обновлять курсор новыми файлами и инициировать новый запуск для каждого файла.

Большинство сенсоров имеют похожий жизненный цикл:

1. Прочитать курсор.
2. Сделать новое наблюдение и сравнить его с курсором.
3. Если есть изменения, инициировать запуск для каждого нового изменения.
4. Обновить курсор с учётом изменений.

---

### Написание сенсора

Разобравшись с курсорами, приступим к написанию сенсора.

1. Создай каркас файла сенсора:

    ```bash
    dg scaffold defs dagster.sensor sensors.py
    ```

2. Проверь, что всё настроено правильно:

    ```bash
    dg check defs
    ```

3. Добавь следующие импорты в начало файла:

   ```python
   # src/dagster_essentials/defs/sensors.py
   import dagster as dg
   import os
   import json

   from dagster_essentials.defs.jobs import adhoc_request_job
   ```

   Разберём эти импорты:

   - Стандартная библиотека `os` будет использоваться для просмотра файлов в каталоге `data/requests`.
   - Стандартная библиотека `json` будет использоваться для чтения JSON-файлов запросов по мере необходимости.
   - `adhoc_request_job` указывает, что сенсор будет инициировать запуски этого задания.

4. Для определения сенсора создай новую функцию, принимающую параметр `context`. Подобно аргументу контекста ассетов типа `AssetExecutionContext`, определения сенсоров используют `SensorEvaluationContext` для получения информации и метаданных о текущем вычислении сенсора. Код должен выглядеть так:

   ```python
   import dagster as dg

   @dg.sensor
   def adhoc_request_sensor(context: dg.SensorEvaluationContext):
   ```

5. Добавь к функции декоратор `@dg.sensor` и передай `adhoc_request_job` в параметр job. Сейчас код должен выглядеть следующим образом:

   ```python
   @dg.sensor(
       job=adhoc_request_job
   )
   def adhoc_request_sensor(context: dg.SensorEvaluationContext):
   ```

6. Заполним тело функции. Создай переменную, указывающую на каталог `data/requests`, за которым будет наблюдать сенсор:

   ```python
   @dg.sensor(
       job=adhoc_request_job
   )
   def adhoc_request_sensor(context: dg.SensorEvaluationContext):
       PATH_TO_REQUESTS = os.path.join(
       os.path.dirname(__file__),
        "../../../",
       "data/requests",
   )
   ```

7. Определи курсор. Скопируй следующий код в тело функции сенсора:

   ```python
   previous_state = json.loads(context.cursor) if context.cursor else {}
   current_state = {}
   ```

   Разберём, что делает этот код. Аргумент `context` содержит курсор для управления состоянием уже просмотренных сенсором файлов. Курсор может существовать или отсутствовать в зависимости от того, происходили ли ранее тики сенсора.

   Поэтому проверяем наличие `context.cursor` и, если он существует, декодируем его строковое значение из JSON. Кроме того, инициализируем `current_state` пустым объектом, которым заменим курсор после просмотра каталога.

8. Далее инициализируй пустой список `runs_to_request`. В нём будут храниться новые запросы на запуск:

   ```python
   runs_to_request = []
   ```

9. Скопируй следующий код в сенсор, после чего разберём его:

   ```python
   for filename in os.listdir(PATH_TO_REQUESTS):
       file_path = os.path.join(PATH_TO_REQUESTS, filename)
       if filename.endswith(".json") and os.path.isfile(file_path):
           last_modified = os.path.getmtime(file_path)

           current_state[filename] = last_modified

           # if the file is new or has been modified since the last run, add it to the request queue
           if filename not in previous_state or previous_state[filename] != last_modified:
               with open(file_path, "r") as f:
                   request_config = json.load(f)

                   runs_to_request.append(dg.RunRequest(
                       run_key=f"adhoc_request_{filename}_{last_modified}",
                       run_config={
                           "ops": {
                               "adhoc_request": {
                                   "config": {
                                       "filename": filename,
                                       **request_config
                                   }
                               }
                           }
                       }
                   ))
   ```

   **Примечание:** при вставке в сенсор проверь корректность отступов, иначе возникнет ошибка Python.

   Этот пример:

   - Использует `os.listdir` для обхода каталога `data/requests`, проверяет каждый JSON-файл и выясняет по `previous_state`, обновился ли он или был ли ранее просмотрен.
   - Создаёт `RunRequest` для файла, если он обновился или отчёт по нему ещё не запускался.
   - Формирует уникальный `run_key`, включающий имя файла и время его последнего изменения.
   - Передаёт ключ запуска и конфигурацию в `RunRequest`. Через аргумент `run_config` и ключ `adhoc_request` указывается конфигурация, которую должен использовать ассет `adhoc_request`.

10. Сенсоры ожидают возвращаемый объект `SensorResult`, содержащий всю необходимую информацию, например какие запуски инициировать и каким должен быть новый курсор. Добавь следующий код в конец функции сенсора:

   ```python
   return dg.SensorResult(
       run_requests=runs_to_request,
       cursor=json.dumps(current_state),
   )
   ```

Объединив всё вместе, ты должен получить следующий код в файле `sensors.py`:

```python
# src/dagster_essentials/defs/sensors.py
import dagster as dg
import os
import json

from dagster_essentials.defs.jobs import adhoc_request_job

@dg.sensor(
    job=adhoc_request_job
)
def adhoc_request_sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    PATH_TO_REQUESTS = os.path.join(
        os.path.dirname(__file__),
        "../../../",
        "data/requests",
    )
    previous_state = json.loads(context.cursor) if context.cursor else {}
    current_state = {}
    runs_to_request = []

    for filename in os.listdir(PATH_TO_REQUESTS):
        file_path = os.path.join(PATH_TO_REQUESTS, filename)
        if filename.endswith(".json") and os.path.isfile(file_path):
            last_modified = os.path.getmtime(file_path)

            current_state[filename] = last_modified

            # if the file is new or has been modified since the last run, add it to the request queue
            if filename not in previous_state or previous_state[filename] != last_modified:
                with open(file_path, "r") as f:
                    request_config = json.load(f)

                    runs_to_request.append(dg.RunRequest(
                        run_key=f"adhoc_request_{filename}_{last_modified}",
                        run_config={
                            "ops": {
                                "adhoc_request": {
                                    "config": {
                                        "filename": filename,
                                        **request_config
                                    }
                                }
                            }
                        }
                    ))

    return dg.SensorResult(
        run_requests=runs_to_request,
        cursor=json.dumps(current_state),
    )
```

## Обновление объекта Definitions {% #6-updating-the-definitions-object %}

Как и ранее, сенсоры могут автоматически загружаться как часть модуля в объект `Definitions`. Поэтому вносить дополнительные изменения не нужно.

Поздравляем с созданием сенсора! Чуть позже мы обсудим, как включить сенсор, но сначала посмотрим на интерфейс Dagster.

## Сенсоры в интерфейсе Dagster {% #7-sensors-dagster-ui %}

Теперь, когда сенсор создан, изучим интерфейс Dagster.

{% table %}

- Шаг 1

---

- {% width="60%" %}
  Перейди на страницу **Global Asset Lineage**, где должен отображаться новый ассет `adhoc_request`.

  **Примечание:** если ассет не виден, сначала нажми **Reload definitions**.

- ![Новый ассет adhoc_request в интерфейсе Dagster](/images/dagster-essentials/lesson-9/ui-asset-lineage-with-sensors.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Нажми **Automation**. На этой вкладке ты увидишь `adhoc_request_sensor` вместе с ранее созданными расписаниями.

  Обрати внимание, что переключатель **Running** показывает, что сенсор выключен. По умолчанию при первой загрузке сенсоры и расписания выключены.

- ![Вкладка сенсоров в интерфейсе Dagster](/images/dagster-essentials/lesson-9/ui-sensors-tab.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  Нажми `adhoc_request_sensor`, чтобы открыть страницу **Sensor details**.

  Здесь можно найти подробные сведения о сенсоре, в том числе связанные задания, историю тиков и запусков и другую информацию.

- ![Страница сведений о сенсоре в интерфейсе Dagster](/images/dagster-essentials/lesson-9/ui-sensor-details.png) {% rowspan=2 %}

{% /table %}

## Включение сенсора {% #8-enabling-the-sensor %}

Поскольку сенсоры по умолчанию выключены, для использования сенсора его необходимо включить. В этом разделе рассмотрим работу с сенсором в интерфейсе Dagster.

{% table %}

- Шаг 1

---

- {% width="60%" %}
  В каталоге `data/requests` находится файл `README` с инструкциями по запуску сенсора. Используй пример `.json` из README, чтобы создать новый файл `january-staten-island.json` с кодом справа.

- {% rowspan=2 %}
  ```json
  {
    "start_date": "2023-01-10",
    "end_date": "2023-01-25",
    "borough": "Staten Island"
  }
  ```

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Dagster позволяет проверять сенсоры непосредственно через интерфейс. Это удобно для моделирования ситуаций, когда сенсоры срабатывают слишком часто или недостаточно часто.

  1. Если ты ушёл со страницы **Sensor details** сенсора `adhoc_request_sensor`, вернись на неё.

  2. На этой странице нажми **Preview tick result** в правом верхнем углу. Это позволяет выполнить один тик без включения сенсора.

  3. Нажми **Continue**, затем **Apply requests & commit tick result**, чтобы начать проверку.

- ![Диалог проверки сенсора в интерфейсе Dagster](/images/dagster-essentials/lesson-9/ui-test-sensor-dialog.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  После завершения проверки отобразятся результаты. Нажми **Open in Launchpad**, чтобы перейти к заданию `adhoc_request_job`.

{% /table %}

{% table %}

- Шаг 4

---

- {% width="60%" %}
  Обрати внимание, что в Launchpad уже подставлена конфигурация из файла `january-staten-island.json`.

  Нажми **Launch Run** внизу страницы, чтобы отправить запрос на запуск.

- ![Launchpad задания adhoc_request_job с конфигурацией из файла january-staten-island.json](/images/dagster-essentials/lesson-9/ui-launchpad.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 5

---

- {% width="60%" %}
  После завершения запуска перейди в каталог `data/outputs` проекта, куда ассет сохранил выходной файл. Ты должен увидеть столбчатую диаграмму, подобную показанной справа.

- ![Столбчатая диаграмма количества поездок по часам суток на Статен-Айленде в январе 2023 года](/images/dagster-essentials/lesson-9/trips-graph.png) {% rowspan=2 %}

{% /table %}

---

[← Урок 8: Партиции и backfill](/dagster-essentials/lesson-8) · [К оглавлению курса](/dagster-essentials) · [Урок 10: Dagster Skills →](/dagster-essentials/lesson-10)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
