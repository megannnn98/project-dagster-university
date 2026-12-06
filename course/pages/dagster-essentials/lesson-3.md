---
title: 'Урок 3: Программно определяемые ассеты (SDA)'
module: 'dagster_essentials'
lesson: '3'
readingMode: true
---

# Урок 3: Программно определяемые ассеты (SDA)

[К оглавлению курса](/dagster-essentials)

## Содержание

- [Обзор](#0-overview)
- [Что такое ассет?](#1-whats-an-asset)
- [Определение первого ассета](#2-defining-your-first-asset)
- [Материализация ассета](#3-asset-materialization)
- [Просмотр сведений о запуске](#4-viewing-run-details)
- [Устранение ошибок запуска](#5-troubleshooting-failed-runs)
- [Практика: создание ассета taxi_zones_file](#6-coding-practice-taxi-zones-file-asset)
- [Итоги](#7-recap)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

В уроке 1 мы рассмотрели, чем подход к построению пайплайнов данных, ориентированный на ассеты, полезен тебе и твоей команде. Напомним, какие преимущества даёт внимание к ассетам:

- **Контекст и прозрачность.** Все сотрудники организации могут понять происхождение данных и взаимосвязи между ассетами данных.
- **Продуктивность.** Благодаря построению DAG, описывающего имеющиеся данные и их назначение в масштабе всей системы, можно повторно использовать ассеты без изменения существующей последовательности задач.
- **Наблюдаемость.** Легко определить, почему ассеты устарели: например, из-за задержки входных данных или ошибок в коде.
- **Устранение неполадок.** Каждый запуск и вычисление связаны с целью создания данных, поэтому средства отладки, например логи, привязаны к конкретным создаваемым ассетам.

Вспомни пример с печеньем, с которого начался курс. Когда пайплайн был **ориентирован на задачи**, то есть на шаги, а не на создаваемые ассеты, было трудно определить, как получен конкретный ассет. Когда же пайплайн был **ориентирован на ассеты**, понять, как они создаются, было легко: необходимые шаги **содержались в определении самого ассета**.

Основной строительный блок Dagster — **программно определяемый ассет (Software-defined Asset, SDA)**. Такие ассеты позволяют разрабатывать пайплайны данных, сосредоточившись на создаваемых ими результатах, что упрощает отладку и понимание пайплайнов. В контексте Dagster SDA также обычно называют просто **ассетами**.

{% /reading_section %}

{% reading_section mode="simple" %}

В прошлом уроке мы настроили среду. Теперь пора создать то, чем Dagster будет управлять: первый ассет. В обычном Python ты бы просто написал скрипт скачивания файла. Здесь мы дадим Dagster описание результата, чтобы он мог показать его в графе, запустить создание и сохранить историю.

Научимся определять ассет, материализовать его и искать ошибки в логах.

{% /reading_section %}

## Что такое ассет? {% #1-whats-an-asset %}

{% reading_section mode="original" %}

Ассет — объект в постоянном хранилище, отражающий определённое представление о реальном мире. Если у тебя уже есть пайплайн данных, вероятно, он уже создаёт ассеты. Например:

- **Таблица или представление базы данных**, например в хранилище Google BigQuery.
- **Файл**, например на локальном компьютере или в объектном хранилище Amazon S3.
- **Модель машинного обучения**, например TensorFlow или PyTorch.
- **Ассет из интеграции**, например модель dbt или коннектор Fivetran.

Ассеты не ограничиваются перечисленными объектами: это лишь несколько распространённых примеров.

---

### Устройство ассета

Чтобы создать ассет, нужно написать код, описывающий ассет, который должен существовать, другие ассеты, из которых он получается, и функцию, вычисляющую его содержимое.

В частности, ассет включает:

- **Декоратор `@dg.asset`.** Он сообщает Dagster, что функция создаёт ассет.
- **Ключ ассета**, однозначно идентифицирующий ассет в Dagster. По умолчанию это имя функции. Однако у ключей ассетов могут быть префиксы, подобно тому как файлы находятся в каталогах, а таблицы баз данных — в схемах.
- **Набор зависимостей от вышестоящих ассетов**, указанных с помощью их ключей. Подробнее об этом поговорим в следующем уроке, посвящённом зависимостям ассетов.
- **Функцию Python**, определяющую способ вычисления ассета.

**Рассмотрим пример с печеньем.** Следующий код создаёт ассет `cookie_dough`, который зависит от вышестоящих ассетов `dry_ingredients` и `wet_ingredients`:

```python
@dg.asset
def cookie_dough(dry_ingredients, wet_ingredients):
    return dry_ingredients + wet_ingredients
```

При выборе имён ассетов рекомендуется использовать **существительные**, описывающие **то, что создаётся**, а не шаги, необходимые для создания результата.

Например, этот ассет объединяет `dry_ingredients` и `wet_ingredients`, создавая тесто для печенья. Мы назвали его `cookie_dough`, поскольку именно это он производит, тогда как имя `combine_ingredients` описывает действие, а не конечный результат.

---

### Ассеты и компоненты Dagster

Появившиеся в Dagster 1.11 [Dagster Components](https://docs.dagster.io/guides/build/components/) предоставляют структурированный модульный подход, позволяющий:

* Эффективно организовывать проекты Dagster и генерировать их каркас.
* Упрощать настройку типовых рабочих процессов с помощью готовых или пользовательских шаблонов.
* Создавать повторно используемые абстракции, облегчающие управление и сопровождение сложной оркестрации.

Компоненты — мощная абстракция Dagster. Мы подробно рассмотрим, как использовать [CLI dg](https://docs.dagster.io/api/clis/dg-cli/dg-cli-reference) для создания каркаса проекта и навигации по нему. Однако мы не будем подробно изучать использование компонентов для интеграций и пользовательских рабочих процессов: это станет понятнее после знакомства с базовыми объектами проекта Dagster. В этом курсе мы сосредоточимся на этих основах.

Подробнее о практическом применении компонентов:

* [Учебный пайплайн ETL](https://docs.dagster.io/etl-pipeline-tutorial/)
* [Dagster & ETL](/dagster-etl)

{% /reading_section %}

{% reading_section mode="simple" %}

Представь файл с новостями, таблицу очищенных текстов или обученную модель. Всё это результаты работы программ, которые полезны сами по себе. В Dagster их называют ассетами. Не путай ассет с функцией: функция создаёт результат, а ассет обозначает этот результат.

Декоратор `@dg.asset` сообщает Dagster, что функция описывает ассет. Имя функции обычно становится ключом ассета, а её параметры могут обозначать зависимости от других ассетов. В примере с печеньем `cookie_dough` получается из сухих и жидких ингредиентов.

Название отвечает на вопрос «что получаем?», а не «что делаем?». Dagster Components помогают генерировать и переиспользовать типовые определения, но пока нам достаточно простых функций Python.

**Практические материалы**

```python
@dg.asset
def cookie_dough(dry_ingredients, wet_ingredients):
    return dry_ingredients + wet_ingredients
```

{% /reading_section %}

## Определение первого ассета {% #2-defining-your-first-asset %}

{% reading_section mode="original" %}

В этом курсе ты будешь использовать данные [NYC OpenData](https://opendata.cityofnewyork.us/) для анализа поездок на такси в Нью-Йорке. Первый ассет использует данные [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), содержащие записи о поездках нескольких типов транспортных средств. В этом ассете мы сосредоточимся на данных о поездках жёлтых такси.

Первый ассет, который ты назовёшь `taxi_trips_file`, получит данные о поездках жёлтых такси за март 2023 года и сохранит их на локальном компьютере.

### Структура проекта

Прежде чем писать первый ассет, поговорим о структуре проектов Dagster. В предыдущем уроке мы упомянули `dg` и его полезные возможности для быстрого начала работы. Например, команда `dg scaffold project` может подготовить виртуальное окружение `uv`, но мы уже настроили его при подготовке курса в уроке 2.

Теперь с помощью `dg` можно сгенерировать файл первого ассета. Выполни следующую команду:

**Примечание:** команды `dg` нужно запускать внутри проекта Dagster, относящегося к курсу (в данном случае `dagster_university/dagster_essentials`). При этом команда `dg` может выполняться из любого каталога внутри проекта.

```bash
dg scaffold defs dagster.asset assets/trips.py
```

В проекте Dagster появится файл `trips.py`.

```
.
└── src
    └── dagster_essentials
        └── defs
            └── assets
                ├── __init__.py
                ├── constants.py # already present
                └── trips.py
```

**Примечание:** если бы мы создавали проект Dagster с нуля, то использовали бы [`uvx create-dagster`](https://docs.dagster.io/getting-started/installation), который создаёт полноценный проект Dagster и виртуальное окружение. Но мы работаем в уже инициализированном репозитории, поэтому можем пропустить этот шаг.

Использование `dg` для генерации каркаса проекта гарантирует размещение файлов в правильных каталогах. С помощью `dg` также можно проверить корректность конфигурации.

```bash
> dg check defs
All component YAML validated successfully.
All definitions loaded successfully.
```

Это ожидаемый результат: хотя мы создали файл будущего ассета, код ассета в нём ещё отсутствует.

### Определение первого ассета

Теперь, когда файлы подготовлены, можно добавить первый ассет.

1. Открой созданный файл `src/dagster_essentials/defs/assets/trips.py` в проекте Dagster. Здесь ты будешь писать код ассета.

2. Удали из `trips.py` автоматически сгенерированный код и замени его следующими импортами:

   ```python
   import requests
   from dagster_essentials.defs.assets import constants
   ```

3. Ниже импортов определим функцию без входных параметров, которая ничего не возвращает (аннотация типа `None`). Добавь следующий код функции с именем `taxi_trips_file`:

   ```python
   # src/dagster_essentials/defs/assets/trips.py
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

4. Чтобы превратить функцию в ассет Dagster, нужно сделать две вещи:

   1. Импортировать библиотеку Dagster:

      ```python
      import dagster as dg
      ```

   2. Добавить декоратор `@dg.asset` перед функцией `taxi_trips_file`. Теперь код должен выглядеть следующим образом:

      ```python
      # src/dagster_essentials/defs/assets/trips.py
      import requests
      from dagster_essentials.defs.assets import constants
      import dagster as dg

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

Готово: ты создал первый ассет Dagster! С помощью декоратора `@dg.asset` можно превратить существующую функцию Python в ассет Dagster.

Снова воспользуемся `dg`, чтобы проверить ассет:

```bash
> dg check defs
All component YAML validated successfully.
All definitions loaded successfully.
```

**Возникли вопросы о записи `-> None`?** Это возможность Python, называемая **аннотацией типа**. В данном случае она указывает, что функция ничего не возвращает. Подробнее об аннотациях типов можно узнать в [документации Python](https://docs.python.org/3/library/typing.html). Мы настоятельно рекомендуем использовать аннотации типов, чтобы код было легче читать и понимать.

{% /reading_section %}

{% reading_section mode="simple" %}

Начнём с полезного результата: файла Parquet с поездками жёлтых такси за март 2023 года. В каталоге проекта создай каркас `defs/assets/trips.py` с помощью dg. Сначала импортируй requests и константы проекта. Напиши функцию `taxi_trips_file`: она скачивает содержимое файла, формирует путь из шаблона в constants и записывает байты на диск.

Затем импортируй Dagster как dg и поставь `@dg.asset` над функцией. Теперь Dagster сможет обнаружить её как определение ассета. Возвращать содержимое файла не нужно: функция сама сохраняет результат. Пока код только описывает способ получения файла, он ещё не скачан.

**Практические материалы**

```bash
dg scaffold defs dagster.asset assets/trips.py
```

```
.
└── src
    └── dagster_essentials
        └── defs
            └── assets
                ├── __init__.py
                ├── constants.py # already present
                └── trips.py
```

```bash
> dg check defs
All component YAML validated successfully.
All definitions loaded successfully.
```

```python
import requests
from dagster_essentials.defs.assets import constants
```

```python
# src/dagster_essentials/defs/assets/trips.py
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
import dagster as dg
```

```python
# src/dagster_essentials/defs/assets/trips.py
import requests
from dagster_essentials.defs.assets import constants
import dagster as dg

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

```bash
> dg check defs
All component YAML validated successfully.
All definitions loaded successfully.
```

{% /reading_section %}

## Материализация ассета {% #3-asset-materialization %}

{% reading_section mode="original" %}

Теперь, когда ассет определён в коде, следующий шаг — **материализовать** его. При материализации Dagster выполняет функцию ассета, создавая ассет и сохраняя результат в постоянном хранилище, например в хранилище данных. Начало материализации инициирует **запуск (run)**.

Чтобы лучше понять материализацию, ещё раз рассмотрим созданный ассет `taxi_trips_file` и работу его функции:

```python
# src/dagster_essentials/defs/assets/trips.py
@dg.asset
def taxi_trips_file() -> None:
    """The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal."""
    month_to_fetch = "2023-03"
    raw_trips = requests.get(
        f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
    )

    with open(
        constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb"
    ) as output_file:
        output_file.write(raw_trips.content)
```

1. Описание ассета задаётся строкой документации (docstring, `"""`), которая отображается в интерфейсе Dagster.

2. Далее определяется переменная `month_to_fetch` со значением `2023-03`, то есть март 2023 года.

3. Определяется вторая переменная `raw_trips`. Для получения файла Parquet с сайта NYC Open Data используется функция `get` библиотеки `requests` (`requests.get`).

   С учётом переменной `month_to_fetch` URL для получения файла принимает вид: `https://.../trip-data/yellow_tripdata_2023-03.parquet`

4. Далее формируется путь сохранения файла. Значение `TAXI_TRIPS_TEMPLATE_FILE_PATH` берётся из файла проекта `assets/constants.py`: `data/raw/taxi_trips_{}.parquet`

5. Файл Parquet создаётся и сохраняется по пути `data/raw/taxi_trips_2023-03.parquet`.

6. Функция ассета успешно завершает выполнение. Это сообщает Dagster, что ассет материализован, и интерфейс обновляется, отражая успешную материализацию.

Разобравшись с основами материализации, перейдём к материализации ассета `taxi_trips_file` на практике.

---

### Материализация ассетов через интерфейс Dagster

Если интерфейс Dagster больше не запущен после урока 2, выполни следующую команду в корне проекта Dagster (каталог курса `dagster_university/dagster_essentials`):

```bash
dg dev
```

Открой в браузере [`localhost:3000`](http://localhost:3000/). Страница должна выглядеть следующим образом. Если это не так, нажми **Overview** в верхней панели навигации:

![Страница Overview в интерфейсе Dagster](/images/dagster-essentials/lesson-3/overview-page.png)

Пока страница пуста, но скоро станет интереснее. Приступим к материализации ассета.

{% table %}

- Шаг 1

---

- {% width="60%" %}
  Нажми **Catalog** (или **Assets** в старых версиях) в левой боковой панели. Откроется страница, подобная показанной справа.

  **Примечание:** если страница пуста, нажми **Reload definitions**. Подробнее об этой функции поговорим в одном из следующих уроков.

  На этой странице перечислены ассеты проекта и основные сведения о них, включая:

  - Code location и Asset group (группа ассетов), к которым относится ассет. Мы рассмотрим их позже.
  - Статус ассета, который для `taxi_trips_file` равен **Never materialized** (никогда не материализован).

  Далее нажми ссылку **View lineage**. Откроется глобальный граф ассетов, где можно увидеть свой DAG.

- ![Обзор ассетов в интерфейсе Dagster](/images/dagster-essentials/lesson-3/assets-overview.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Пока граф почти пуст, поскольку есть только один ассет. Но по мере добавления ассетов и зависимостей он станет интереснее.

- ![Страница глобального графа ассетов в Dagster](/images/dagster-essentials/lesson-3/global-asset-view.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  Для материализации ассета нажми кнопку **Materialize**, выделенную на изображении справа. Будет выполнена функция, определяющая создание ассета.

- ![Кнопка Materialize на странице глобального графа ассетов](/images/dagster-essentials/lesson-3/materialize-button.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 4

---

- {% width="60%" %}
  После нажатия **Materialize** внизу страницы появится фиолетовый блок, как на изображении справа. Он сообщает, что запуск успешно начался.

  **Запуск (run)** — экземпляр выполнения, материализующий один или несколько ассетов.

- ![Материализованный ассет на странице глобального графа ассетов](/images/dagster-essentials/lesson-3/materialized-asset.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 5

---

- {% width="60%" %}
  Перейди в каталог `data/raw` проекта Dagster, чтобы увидеть файл, созданный при материализации ассета: `data/raw/taxi_trips_2023-03.parquet`.

  **Примечание:** загрузка может занять некоторое время, поэтому файл появится не сразу.

- ![Файл, созданный при материализации ассета](/images/dagster-essentials/lesson-3/data-raw-parquet.png) {% rowspan=2 %}

{% /table %}

Готово! Ты успешно материализовал первый ассет! 🎉

---

### Материализация ассетов с помощью `dg`

Ассеты также можно выполнять непосредственно из командной строки с помощью `dg`. Это удобно, когда нужно выполнить ассет без запуска веб-сервера Dagster. Например:

```
dg launch --assets taxi_trips_file
```

Эта команда выполнит ассет taxi_trips_file и выведет все события запуска в терминал:

```
2025-09-17 14:19:03 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - RUN_START - Started execution of run for "__ASSET_JOB".
2025-09-17 14:19:03 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - ENGINE_EVENT - Executing steps using multiprocess executor: parent process (pid: 83621)
2025-09-17 14:19:03 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - taxi_trips_file - STEP_WORKER_STARTING - Launching subprocess for "taxi_trips_file".
2025-09-17 14:19:04 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - STEP_WORKER_STARTED - Executing step "taxi_trips_file" in subprocess.
2025-09-17 14:19:05 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - RESOURCE_INIT_STARTED - Starting initialization of resources [io_manager].
2025-09-17 14:19:05 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - RESOURCE_INIT_SUCCESS - Finished initialization of resources [io_manager].
2025-09-17 14:19:05 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - LOGS_CAPTURED - Started capturing logs in process (pid: 83628).
2025-09-17 14:19:05 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - STEP_START - Started execution of step "taxi_trips_file".
2025-09-17 14:19:13 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - STEP_OUTPUT - Yielded output "result" of type "Any". (Type check passed).
2025-09-17 14:19:13 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - ASSET_MATERIALIZATION - Materialized value taxi_trips_file.
2025-09-17 14:19:13 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - STEP_SUCCESS - Finished execution of step "taxi_trips_file" in 8.9s.
2025-09-17 14:19:14 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - ENGINE_EVENT - Multiprocess executor: parent process exiting after 10.68s (pid: 83621)
2025-09-17 14:19:14 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - RUN_SUCCESS - Finished execution of run for "__ASSET_JOB".
```

### Когда использовать `dg dev`, а когда `dg launch`

Теперь ты знаешь два способа запуска ассета. Какой выбрать? Оба подходят. Для быстрой проверки может быть удобнее выполнить ассет через `dg launch`, а по мере усложнения проекта Dagster можно использовать `dg dev`.

В большей части курса мы будем пользоваться `dg dev`, чтобы продемонстрировать больше возможностей Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Наличие функции в проекте не означает, что файл уже создан. Материализация — выполнение кода, который создаёт или обновляет данные ассета. В нашем случае это скачивание файла и запись в `data/raw/taxi_trips_2023-03.parquet`. Запусти `dg dev`, открой Assets и граф ассетов, выбери taxi_trips_file и нажми Materialize.

Появится запуск (run), в котором Dagster выполнит функцию и запишет событие материализации при успехе. Проверь файл на диске: зелёный статус сам по себе не заменяет проверку результата. Можно обойтись и без UI: `dg launch --assets taxi_trips_file` запускает ассет из терминала.

В логах найди STEP_START, ASSET_MATERIALIZATION и RUN_SUCCESS. Первый означает начало шага, второй — материализацию, последний — успешное завершение запуска.

**Практические материалы**

```python
# src/dagster_essentials/defs/assets/trips.py
@dg.asset
def taxi_trips_file() -> None:
    """The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal."""
    month_to_fetch = "2023-03"
    raw_trips = requests.get(
        f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
    )

    with open(
        constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb"
    ) as output_file:
        output_file.write(raw_trips.content)
```

```bash
dg dev
```

![Страница Overview в интерфейсе Dagster](/images/dagster-essentials/lesson-3/overview-page.png)

{% table %}

- Шаг 1

---

- {% width="60%" %}
  Нажми **Catalog** (или **Assets** в старых версиях) в левой боковой панели. Откроется страница, подобная показанной справа.

  **Примечание:** если страница пуста, нажми **Reload definitions**. Подробнее об этой функции поговорим в одном из следующих уроков.

  На этой странице перечислены ассеты проекта и основные сведения о них, включая:

  - Code location и Asset group (группа ассетов), к которым относится ассет. Мы рассмотрим их позже.
  - Статус ассета, который для `taxi_trips_file` равен **Never materialized** (никогда не материализован).

  Далее нажми ссылку **View lineage**. Откроется глобальный граф ассетов, где можно увидеть свой DAG.

- ![Обзор ассетов в интерфейсе Dagster](/images/dagster-essentials/lesson-3/assets-overview.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  Пока граф почти пуст, поскольку есть только один ассет. Но по мере добавления ассетов и зависимостей он станет интереснее.

- ![Страница глобального графа ассетов в Dagster](/images/dagster-essentials/lesson-3/global-asset-view.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  Для материализации ассета нажми кнопку **Materialize**, выделенную на изображении справа. Будет выполнена функция, определяющая создание ассета.

- ![Кнопка Materialize на странице глобального графа ассетов](/images/dagster-essentials/lesson-3/materialize-button.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 4

---

- {% width="60%" %}
  После нажатия **Materialize** внизу страницы появится фиолетовый блок, как на изображении справа. Он сообщает, что запуск успешно начался.

  **Запуск (run)** — экземпляр выполнения, материализующий один или несколько ассетов.

- ![Материализованный ассет на странице глобального графа ассетов](/images/dagster-essentials/lesson-3/materialized-asset.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 5

---

- {% width="60%" %}
  Перейди в каталог `data/raw` проекта Dagster, чтобы увидеть файл, созданный при материализации ассета: `data/raw/taxi_trips_2023-03.parquet`.

  **Примечание:** загрузка может занять некоторое время, поэтому файл появится не сразу.

- ![Файл, созданный при материализации ассета](/images/dagster-essentials/lesson-3/data-raw-parquet.png) {% rowspan=2 %}

{% /table %}

```
dg launch --assets taxi_trips_file
```

```
2025-09-17 14:19:03 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - RUN_START - Started execution of run for "__ASSET_JOB".
2025-09-17 14:19:03 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - ENGINE_EVENT - Executing steps using multiprocess executor: parent process (pid: 83621)
2025-09-17 14:19:03 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - taxi_trips_file - STEP_WORKER_STARTING - Launching subprocess for "taxi_trips_file".
2025-09-17 14:19:04 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - STEP_WORKER_STARTED - Executing step "taxi_trips_file" in subprocess.
2025-09-17 14:19:05 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - RESOURCE_INIT_STARTED - Starting initialization of resources [io_manager].
2025-09-17 14:19:05 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - RESOURCE_INIT_SUCCESS - Finished initialization of resources [io_manager].
2025-09-17 14:19:05 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - LOGS_CAPTURED - Started capturing logs in process (pid: 83628).
2025-09-17 14:19:05 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - STEP_START - Started execution of step "taxi_trips_file".
2025-09-17 14:19:13 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - STEP_OUTPUT - Yielded output "result" of type "Any". (Type check passed).
2025-09-17 14:19:13 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - ASSET_MATERIALIZATION - Materialized value taxi_trips_file.
2025-09-17 14:19:13 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83628 - taxi_trips_file - STEP_SUCCESS - Finished execution of step "taxi_trips_file" in 8.9s.
2025-09-17 14:19:14 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - ENGINE_EVENT - Multiprocess executor: parent process exiting after 10.68s (pid: 83621)
2025-09-17 14:19:14 -0500 - dagster - DEBUG - __ASSET_JOB - 865a6f54-7acd-4bb4-8d97-2949e149a1d5 - 83621 - RUN_SUCCESS - Finished execution of run for "__ASSET_JOB".
```

{% /reading_section %}

## Просмотр сведений о запуске {% #4-viewing-run-details %}

{% reading_section mode="original" %}

В предыдущем разделе ты успешно материализовал ассет через интерфейс Dagster. Интерфейс сообщил об успешном запуске. Но что было бы, если бы запуск завершился ошибкой? Как это выглядело бы и как найти причину? В этом разделе мы покажем, где находятся сведения о запуске в интерфейсе Dagster и как использовать их для поиска проблем.

Прежде чем перейти к устранению ошибок, рассмотрим сведения об успешном запуске, который ты только что инициировал.

Чтобы просмотреть сведения, найди в графе надпись **Materialized - <DATE>** на ассете. Нажми на **дату**, выделенную на следующем изображении, чтобы открыть страницу **Run details**:

![Выделенная дата материализации ассета](/images/dagster-essentials/lesson-3/highlighted-materialization-date.png)

Страница **Run details** содержит три основных раздела:

- Общие сведения о задании: идентификатор, статус, дату и длительность.
- Временную шкалу, показывающую момент выполнения каждого шага и его длительность.
- Логи с подробной информацией о каждом шаге и его выполнении.

Рассмотрим каждый раздел:

![Разделы страницы Run details в интерфейсе Dagster](/images/dagster-essentials/lesson-3/run-details-diagram.png)

---

### Общие сведения о запуске

Начнём с верхней части страницы, содержащей общую информацию о запуске.

Здесь можно найти идентификатор запуска, его статус, имя затронутого ассета, дату выполнения и длительность. Здесь также находятся кнопки Launchpad, тегов и конфигурации, которые мы рассмотрим позже в курсе.

---

### Временная шкала запуска

Под общими сведениями располагается временная шкала Run timeline:

![Временная шкала запуска с успешно выполненным шагом taxi_trips_file](/images/dagster-essentials/lesson-3/run-timeline.png)

На временной шкале видно, сколько времени заняло выполнение каждого шага запуска и завершился ли он успешно или с ошибкой. В этом примере шаг `taxi_trips_file`, единственный шаг данного запуска, выделен зелёным, что указывает на успешное завершение.

С помощью переключателей слева и над графиком можно изменять отображение в соответствии со своими потребностями.

{% /reading_section %}

{% reading_section mode="simple" %}

После материализации открой дату последнего обновления ассета: она ведёт на сведения о run. Run — конкретная попытка выполнения, а не сам ассет. На странице есть общая информация (ID, статус, время), временная шкала и логи. Временная шкала помогает понять, какой шаг выполнялся и сколько времени занял.

Логи пригодятся, когда нужно увидеть события и сообщения программы. У одного ассета может быть много запусков; по истории можно расследовать, что именно происходило вчера.

**Практические материалы**

![Выделенная дата материализации ассета](/images/dagster-essentials/lesson-3/highlighted-materialization-date.png)

![Разделы страницы Run details в интерфейсе Dagster](/images/dagster-essentials/lesson-3/run-details-diagram.png)

![Временная шкала запуска с успешно выполненным шагом taxi_trips_file](/images/dagster-essentials/lesson-3/run-timeline.png)

{% /reading_section %}

## Устранение ошибок запуска {% #5-troubleshooting-failed-runs %}

{% reading_section mode="original" %}

Теперь, когда ты знаешь, как материализуются ассеты и где искать сведения об их выполнении, сосредоточимся на устранении неполадок. Для демонстрации намеренно вызовем ошибку в ассете `taxi_trips_file`.

В файле `assets/trips.py` закомментируй строку `from dagster_essentials.defs.assets import constants`, чтобы код выглядел следующим образом:

```python
# src/dagster_essentials/defs/assets/trips.py
import requests
# from dagster_essentials.defs.assets import constants # <---- Import commented out here
import dagster as dg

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

В интерфейсе Dagster перейди на страницу **Global asset lineage** и снова нажми Materialize, чтобы попытаться материализовать ассет `taxi_trips_file`. Как и ожидалось, запуск завершится ошибкой, а ассет в графе будет выглядеть так:

![Ассет taxi_trips_file с ошибкой](/images/dagster-essentials/lesson-3/failed-asset.png)

Нажми на **дату** в ассете, чтобы снова открыть страницу **Run details**. Как видишь, она заметно отличается от зелёного успешного запуска, который мы наблюдали раньше:

![Страница Run details с неудачным запуском](/images/dagster-essentials/lesson-3/failed-run-details-page.png)

Когда запуск завершается ошибкой, страница Run details указывает на проблему следующим образом:

- Отображает статус **Failure** в разделе **Run stats**.
- Выделяет проблемный шаг или шаги красным цветом на **Run timeline**.
- Перечисляет проблемные шаги в разделе **Errored** рядом с **Run timeline**.
- Показывает подробные сведения об ошибках проблемных шагов в **Run logs**.

Чтобы выяснить причину сбоя, подробнее рассмотрим логи. В этом примере воспользуемся **структурированным представлением** логов.

---

### Использование логов для устранения неполадок

{% table %}

- Шаг 1

---

- {% width="60%" %}
  Найди в логах неудавшийся шаг по событию STEP_FAILURE. Проблемный шаг выделен на изображении справа.

- ![Выделенное событие STEP_FAILURE в логах запуска](/images/dagster-essentials/lesson-3/run-failure-step.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  В столбце **INFO** неудавшегося шага нажми кнопку View full message, чтобы увидеть полную трассировку стека. Откроется всплывающее окно, подобное показанному справа.

  Теперь можно использовать трассировку стека для определения и устранения причины ошибки. В данном случае мы не импортировали `constants`, поэтому это имя не определено.

  Для исправления раскомментируй строку `from dagster_essentials.defs.assets import constants` в файле `trips.py` и сохрани файл.

  В интерфейсе Dagster нажми **Done**, чтобы закрыть всплывающее окно логов запуска.

- ![Полная трассировка стека ошибки после нажатия View full message](/images/dagster-essentials/lesson-3/stacktrace-error.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  После восстановления импорта и сохранения файла `trips.py` выполни запуск повторно.

  На странице Run details найди и нажми кнопку **Re-execute all (\*)** в правом верхнем углу. Это приведёт к повторному выполнению всех шагов запуска.

- ![Выделенная кнопка Re-execute all на странице Run details](/images/dagster-essentials/lesson-3/highlighted-re-execute.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 4

---

- {% width="60%" %}
  Теперь запуск должен успешно материализовать ассет!

  Страница Run details будет выглядеть примерно как на изображении справа: первоначальный запуск (root run) завершился ошибкой, но повторное выполнение было успешным.

- ![Страница Run details после успешного повторного выполнения](/images/dagster-essentials/lesson-3/re-execute-successful.png) {% rowspan=2 %}

{% /table %}

{% /reading_section %}

{% reading_section mode="simple" %}

Давай намеренно сломаем ассет: закомментируй импорт constants в trips.py и снова запусти материализацию. Код пытается обратиться к имени, которого больше нет, поэтому Python выдаст NameError. В интерфейсе увидишь Failure и красный шаг. Открой run, найди ошибку в Run logs, раскрой traceback и посмотри на последнюю строку исключения и место в своём файле.

Исправь импорт, перезагрузи Definitions при необходимости и повтори материализацию. Не надо наугад переписывать пайплайн: сначала выясни, какой шаг сломался и по какой причине. Проверь, что новый запуск успешен.

**Практические материалы**

```python
# src/dagster_essentials/defs/assets/trips.py
import requests
# from dagster_essentials.defs.assets import constants # <---- Import commented out here
import dagster as dg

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

![Ассет taxi_trips_file с ошибкой](/images/dagster-essentials/lesson-3/failed-asset.png)

![Страница Run details с неудачным запуском](/images/dagster-essentials/lesson-3/failed-run-details-page.png)

{% table %}

- Шаг 1

---

- {% width="60%" %}
  Найди в логах неудавшийся шаг по событию STEP_FAILURE. Проблемный шаг выделен на изображении справа.

- ![Выделенное событие STEP_FAILURE в логах запуска](/images/dagster-essentials/lesson-3/run-failure-step.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 2

---

- {% width="60%" %}
  В столбце **INFO** неудавшегося шага нажми кнопку View full message, чтобы увидеть полную трассировку стека. Откроется всплывающее окно, подобное показанному справа.

  Теперь можно использовать трассировку стека для определения и устранения причины ошибки. В данном случае мы не импортировали `constants`, поэтому это имя не определено.

  Для исправления раскомментируй строку `from dagster_essentials.defs.assets import constants` в файле `trips.py` и сохрани файл.

  В интерфейсе Dagster нажми **Done**, чтобы закрыть всплывающее окно логов запуска.

- ![Полная трассировка стека ошибки после нажатия View full message](/images/dagster-essentials/lesson-3/stacktrace-error.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 3

---

- {% width="60%" %}
  После восстановления импорта и сохранения файла `trips.py` выполни запуск повторно.

  На странице Run details найди и нажми кнопку **Re-execute all (\*)** в правом верхнем углу. Это приведёт к повторному выполнению всех шагов запуска.

- ![Выделенная кнопка Re-execute all на странице Run details](/images/dagster-essentials/lesson-3/highlighted-re-execute.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Шаг 4

---

- {% width="60%" %}
  Теперь запуск должен успешно материализовать ассет!

  Страница Run details будет выглядеть примерно как на изображении справа: первоначальный запуск (root run) завершился ошибкой, но повторное выполнение было успешным.

- ![Страница Run details после успешного повторного выполнения](/images/dagster-essentials/lesson-3/re-execute-successful.png) {% rowspan=2 %}

{% /table %}

{% /reading_section %}

## Практика: создание ассета taxi_zones_file {% #6-coding-practice-taxi-zones-file-asset %}

{% reading_section mode="original" %}

Чтобы закрепить изученное, создай в `trips.py` ассет, который:

- Называется `taxi_zones_file`. Этот ассет будет содержать уникальный идентификатор и название каждой части Нью-Йорка, выделенной в отдельную зону такси.
- Использует библиотеку `requests` для получения данных [NYC Taxi Zones](https://opendata.cityofnewyork.us/) по [этой ссылке](https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv): `https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv`
- Сохраняет данные в формате CSV в файл `data/raw/taxi_zones.csv`. Этот путь уже задан в `constants.TAXI_ZONES_FILE_PATH`.

---

### Проверь свою работу

Созданный ассет должен выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с ассетом ниже и внеси необходимые изменения: в следующих уроках этот ассет будет использоваться в таком виде.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
@dg.asset
def taxi_zones_file() -> None:
    """
      The raw CSV file for the taxi zones dataset. Sourced from the NYC Open Data portal.
    """
    raw_taxi_zones = requests.get(
        "https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv"
    )

    with open(constants.TAXI_ZONES_FILE_PATH, "wb") as output_file:
        output_file.write(raw_taxi_zones.content)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь повтори то же самое без подсказки: в trips.py создай ассет taxi_zones_file. Он должен скачать CSV со справочником зон такси через requests и записать байты по пути constants.TAXI_ZONES_FILE_PATH (data/raw/taxi_zones.csv). Адрес источника: https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv .

Сначала попробуй написать свой вариант, потом открой View answer, сравни код и материализуй ассет. Он понадобится в следующем уроке.

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
@dg.asset
def taxi_zones_file() -> None:
    """
      The raw CSV file for the taxi zones dataset. Sourced from the NYC Open Data portal.
    """
    raw_taxi_zones = requests.get(
        "https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv"
    )

    with open(constants.TAXI_ZONES_FILE_PATH, "wb") as output_file:
        output_file.write(raw_taxi_zones.content)
```

{% /reading_section %}

## Итоги {% #7-recap %}

{% reading_section mode="original" %}

В этом уроке ты узнал:

- Как использовать `dg` для разработки проекта Dagster.
- Что такое ассет.
- Из чего состоит ассет.
- Как определять и материализовать ассет.
- Как находить сведения о запусках и устранять неполадки.

Ты также написал свои первые ассеты — `taxi_trips_file` и `taxi_zones_file`. В следующем уроке ты будешь использовать их, чтобы создавать новые ассеты и задавать зависимости между ними.

> ‼️ Перед переходом к уроку 4 обязательно приведи свой код в соответствие с ответом!

---

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь у тебя два ассета с конкретными файлами на диске. Ты умеешь отличать определение ассета от материализации, запускать создание из интерфейса или терминала, открывать run и читать логи ошибок. Перед следующим уроком сверь имена, пути и код с ответами: на эти ассеты будут опираться новые зависимости.

{% /reading_section %}

[← Урок 2: Требования и установка](/dagster-essentials/lesson-2) · [К оглавлению курса](/dagster-essentials) · [Урок 4: Зависимости ассетов →](/dagster-essentials/lesson-4)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
