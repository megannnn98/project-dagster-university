---
title: 'Урок 6: Ресурсы'
module: 'dagster_essentials'
lesson: '6'
readingMode: true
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

{% reading mode="original" %}В предыдущих уроках ты познакомился с ассетами, научился связывать их для представления пайплайна данных и запускать их материализацию.{% /reading %}{% reading mode="simple" %}Ты уже умеешь создавать ассеты, связывать их в пайплайн и запускать материализацию. Теперь разберёмся, как дать этим ассетам доступ к внешним инструментам.{% /reading %}

{% reading mode="original" %}Dagster служит единым окном для наблюдения за всеми пайплайнами данных в организации. Для этого Dagster должен знать о сервисах и системах, используемых в твоих пайплайнах, например об облачном хранилище или хранилище данных. В этом уроке мы покажем, как этого добиться с помощью лучших практик разработки программного обеспечения.{% /reading %}{% reading mode="simple" %}В одном интерфейсе Dagster можно следить за всеми пайплайнами компании. Но для этого ему нужно знать, с чем работает каждый пайплайн: с какой базой данных, каким облачным хранилищем и другими сервисами. Сейчас научимся описывать такие подключения в одном месте.{% /reading %}

{% reading mode="original" %}В частности, мы сосредоточимся на принципе **Don't Repeat Yourself (DRY)** — «не повторяйся». Согласно этому принципу, разработчики должны определять каждую часть функциональности только один раз, сокращая дублирование и избыточность. Осознанное применение DRY помогает уменьшить количество ошибок, облегчить понимание кодовой базы проекта и сделать более прозрачным использование логики и функциональности.{% /reading %}{% reading mode="simple" %}Есть простой принцип **Don't Repeat Yourself (DRY)** — не повторяйся. Если пять функций используют одно подключение к базе, не надо писать код подключения пять раз. Вынеси общую логику в одно место. Тогда её проще менять, проверять и искать в ней ошибки.{% /reading %}

{% reading mode="original" %}Ещё одна практика разработки, которую поддерживает Dagster, — тестирование в процессе разработки. По мере усложнения пайплайнов создавать и изменять их становится труднее. Тестирование в ходе разработки и наличие отдельного окружения для проверки изменений критически важны для уверенности в коде перед его развёртыванием в рабочей среде. В инженерии данных это традиционно было сложной задачей из-за тесной связи кода и окружения.{% /reading %}{% reading mode="simple" %}Представь, что тебе нужно изменить большой пайплайн. Проверять новую версию сразу на рабочих данных рискованно. Лучше сначала запустить её в отдельном тестовом окружении. В проектах обработки данных это бывает трудно: код часто напрямую зависит от конкретных баз и сервисов.{% /reading %}

{% reading mode="original" %}В Dagster подключения к базам данных можно заменять подключениями к локальным базам, а внешние подключения настраивать по-разному для каждого окружения. Можно воспроизвести рабочее окружение в среде разработки, чтобы создавать и изменять пайплайны без необходимости полагаться на догадки.{% /reading %}{% reading mode="simple" %}С Dagster можно настроить один набор подключений для разработки, а другой — для production. Например, вместо рабочей базы подключить локальную копию. Так ты проверишь изменения в условиях, похожих на рабочие, не затрагивая саму рабочую базу.{% /reading %}

## Что такое ресурс? {% #1-whats-a-resource %}

{% reading mode="original" %}Ресурсы — это инструменты и сервисы, которые ты используешь для создания ассетов. Для наглядности вернёмся к примеру с печеньем.{% /reading %}{% reading mode="simple" %}Ресурс — это инструмент, которым ассет пользуется, чтобы выполнить свою работу. Вспомним нашу кухню с печеньем.{% /reading %}

{% reading mode="original" %}При выпечке используются различные кухонные принадлежности и приборы. Для приготовления печенья тебе понадобятся миска и ложка, чтобы смешивать ингредиенты, противень, чтобы разложить печенье, и духовка, чтобы его испечь. Всё это можно считать **ресурсами**.{% /reading %}{% reading mode="simple" %}Чтобы испечь печенье, нужны миска и ложка для смешивания ингредиентов, противень и духовка. Само печенье — результат работы, а миска, ложка, противень и духовка — **ресурсы**.{% /reading %}

{% reading mode="original" %}Если добавить эти ресурсы на нашу кухню, пайплайн приготовления печенья будет выглядеть так:{% /reading %}{% reading mode="simple" %}Посмотрим, как выглядит наш пайплайн, если добавить в него кухонные инструменты:{% /reading %}

![Новые ресурсы, выделенные тёмно-зелёным цветом, добавлены в пайплайн приготовления печенья](/images/dagster-essentials/lesson-6/resources-not-dry-ru.svg)

{% reading mode="original" %}В данном случае миска и ложка, противень и духовка многократно используются разными ассетами. Не только сложно определить, сколько раз понадобится противень или какие ассеты требуют духовку, но и возникает **дублирование**. Вместо нескольких экземпляров каждого ресурса можно иметь по одному и использовать их повторно.{% /reading %}{% reading mode="simple" %}На схеме одни и те же инструменты нарисованы несколько раз. В реальности покупать отдельную духовку или противень для каждого шага странно. Достаточно одного комплекта, которым можно пользоваться на разных этапах приготовления.{% /reading %}

{% reading mode="original" %}Если изменить подход в соответствии с принципом DRY, можно упростить пайплайн и централизовать конфигурацию. Для этого определим ресурсы в одном месте и добавим ссылки на них там, где они используются:{% /reading %}{% reading mode="simple" %}Применим DRY: опишем каждый инструмент один раз, а в нужных шагах укажем, какой ресурс им нужен. Вот что получится:{% /reading %}

![Пайплайн, построенный по принципу DRY, прост и эффективен](/images/dagster-essentials/lesson-6/cookie-resources-dry-ru.svg)

---

### Ресурсы в Dagster

{% reading mode="original" %}Как и выпечка, построение пайплайнов данных требует ресурсов. Например, простой ETL-пайплайн (Extract, Transform, Load — извлечение, преобразование и загрузка) получает данные из API, загружает их в базу данных и обновляет дашборд. Такой пайплайн может использовать следующие внешние инструменты и сервисы:{% /reading %}{% reading mode="simple" %}В пайплайнах данных всё устроено похоже. Допустим, ETL-пайплайн получает данные из API, преобразует их, загружает в базу и обновляет дашборд. Для этого могут понадобиться:{% /reading %}

- {% reading mode="original" %}API, из которого получаются данные.{% /reading %}{% reading mode="simple" %}API — источник данных.{% /reading %}
- {% reading mode="original" %}Бакет AWS S3, в котором сохраняется ответ API.{% /reading %}{% reading mode="simple" %}Бакет AWS S3 — место, куда сохраняем ответ API.{% /reading %}
- {% reading mode="original" %}Учётную запись Snowflake, Databricks или BigQuery, в которую загружаются данные.{% /reading %}{% reading mode="simple" %}Snowflake, Databricks или BigQuery — хранилище, куда загружаем обработанные данные.{% /reading %}
- {% reading mode="original" %}BI-инструмент, в котором создан дашборд.{% /reading %}{% reading mode="simple" %}BI-инструмент — сервис, в котором отображается дашборд.{% /reading %}

{% reading mode="original" %}Всё перечисленное — ресурсы. В инженерии данных ресурсами называют внешние сервисы, инструменты и хранилища, используемые для выполнения работы. Оркестратор данных должен знать, какие инструменты используются, где и каким образом.{% /reading %}{% reading mode="simple" %}Все эти внешние инструменты и сервисы — ресурсы. Оркестратору полезно знать, какие из них нужны каждому ассету и как к ним подключаться.{% /reading %}

{% reading mode="original" %}Поэтому ресурсы Dagster помогают стандартизировать подключения к этим инструментам и интеграции с ними. В интерфейсе Dagster также можно увидеть, где и как используются и настраиваются ресурсы.{% /reading %}{% reading mode="simple" %}В Dagster ресурс позволяет один раз настроить способ работы с сервисом и затем использовать его в разных ассетах. Кроме того, в интерфейсе можно посмотреть настройки ресурса и список ассетов, которые от него зависят.{% /reading %}

{% reading mode="original" %}В этом уроке ты немного отрефакторишь существующий проект, чтобы управлять подключениями к DuckDB с помощью ресурса.{% /reading %}{% reading mode="simple" %}Давай переделаем наш проект: вынесем подключение к DuckDB в отдельный ресурс.{% /reading %}

## Настройка ресурса базы данных {% #2-setting-up-a-database-resource %}

{% reading mode="original" %}На протяжении курса ты использовал DuckDB для хранения и преобразования данных. Каждый раз, когда DuckDB использовалась в ассете, требовалось установить подключение к ней. Например:{% /reading %}{% reading mode="simple" %}До сих пор каждый ассет, которому нужна DuckDB, сам открывал соединение с базой. Вспомни, как мы это делали:{% /reading %}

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

{% reading mode="original" %}Каждый ассет, выполняющий запросы к DuckDB, содержит строку `duckdb.connect`. Как уже отмечалось, с ростом проекта такой код становится хрупким и подверженным ошибкам: увеличивается число использующих его ассетов или сложность подключений, например к MotherDuck, определённому бакету S3, либо возникает необходимость загрузить расширение. В частности, проблема затрагивает следующие ассеты:{% /reading %}{% reading mode="simple" %}Представь, что путь к базе или способ подключения нужно поменять. Придётся искать все вызовы `duckdb.connect` и менять каждый. А если потребуется MotherDuck, доступ к S3 или расширение DuckDB, код ещё усложнится. Сейчас такой код есть в четырёх ассетах:{% /reading %}

- `taxi_zones`
- `taxi_trips`
- `manhattan_stats`
- `trips_by_week`

{% reading mode="original" %}Воспользуемся ресурсом Dagster для управления этим подключением и его совместного использования всеми соответствующими ассетами.{% /reading %}{% reading mode="simple" %}Вместо этого сделаем один ресурс, который будет открывать соединения для всех этих ассетов.{% /reading %}

---

### Определение ресурса

{% reading mode="original" %}С помощью `dg` можно создать каркас ресурса примерно так же, как мы создавали каркасы ассетов в уроке 3.{% /reading %}{% reading mode="simple" %}Создадим файл для ресурсов командой `dg`, как делали с ассетами в уроке 3.{% /reading %}

```bash
dg scaffold defs dagster.resources resources.py
```

{% reading mode="original" %}Эта команда добавляет файл `resources.py` внутри модуля `dagster_essentials`.{% /reading %}{% reading mode="simple" %}После выполнения команды в каталоге `defs` появится файл `resources.py`:{% /reading %}

```
.
└── src
    └── dagster_essentials
        └── defs
            └── resources.py
```

{% reading mode="original" %}В только что созданный файл добавь следующий код:{% /reading %}{% reading mode="simple" %}Открой новый файл и вставь этот код:{% /reading %}

```python
# src/dagster_essentials/defs/resources.py
from dagster_duckdb import DuckDBResource


database_resource = DuckDBResource(
    database="data/staging/data.duckdb"
)
```

{% reading mode="original" %}Этот фрагмент кода импортирует ресурс `DuckDBResource` из библиотеки интеграции Dagster `dagster_duckdb`. Затем создаётся экземпляр этого ресурса и сохраняется в переменной `database_resource`.{% /reading %}{% reading mode="simple" %}Из пакета `dagster_duckdb` берём готовый класс `DuckDBResource`. Создаём объект с путём к базе и сохраняем его в переменной `database_resource`. Теперь у нас есть ресурс, который умеет подключаться к DuckDB.{% /reading %}

---

### Использование переменных окружения

{% reading mode="original" %}При работе в разных окружениях или с конфиденциальными значениями, такими как пароли, переменные окружения представляют собой стандартный способ хранения конфигурации и учётных данных. Переменные окружения не являются особенностью Python: это значения, хранящиеся вне программного обеспечения и используемые внутри него. Для знакомства с переменными окружения в Python прочитай [эту статью в нашем блоге](https://dagster.io/blog/python-environment-variables).{% /reading %}{% reading mode="simple" %}Адреса сервисов, пути к файлам и пароли часто отличаются между разработкой и production. Удобно передавать их через переменные окружения: они находятся вне кода программы. Это обычный механизм ОС, не только Python. Подробнее — [в статье Dagster](https://dagster.io/blog/python-environment-variables).{% /reading %}

{% reading mode="original" %}При настройке ресурсов рекомендуется загружать конфигурацию и секреты в программы из переменных окружения. Ты уже следовал этому подходу, используя `os.getenv` для получения переменных окружения из файла `.env`, входящего в состав проекта. Файл `.env` — распространённый способ определения переменных окружения на уровне проекта. Его **не следует** добавлять в git, поскольку такие файлы часто содержат пароли и конфиденциальную информацию.{% /reading %}{% reading mode="simple" %}В нашем проекте мы уже использовали `os.getenv`, чтобы читать настройки из окружения. Значения заданы в файле `.env`. Не добавляй такой файл в git: в реальных проектах в нём могут быть пароли и другие секреты.{% /reading %}

{% reading mode="original" %}Однако в этом проекте файл `.env` содержит только одну переменную окружения: `DUCKDB_DATABASE`. В ней задан путь к файлу базы данных DuckDB — `data/staging/data.duckdb`. Упростим код с помощью вспомогательного класса Dagster `EnvVar`.{% /reading %}{% reading mode="simple" %}Пока в `.env` всего одна переменная — `DUCKDB_DATABASE`. В ней хранится путь `data/staging/data.duckdb`. Вместо того чтобы прописывать этот путь прямо в ресурсе, воспользуемся классом Dagster `EnvVar`.{% /reading %}

{% reading mode="original" %}В файле `resources.py` замени значение параметра `database` на `EnvVar`, как показано ниже:{% /reading %}{% reading mode="simple" %}В `resources.py` укажи имя переменной окружения через `EnvVar`:{% /reading %}

```python
# src/dagster_essentials/defs/resources.py
from dagster_duckdb import DuckDBResource
import dagster as dg

database_resource = DuckDBResource(
    database=dg.EnvVar("DUCKDB_DATABASE")      # replaced with environment variable
)
```

{% reading mode="original" %}`EnvVar` похож на метод `os.getenv`, который ты использовал ранее, но есть важное различие при конфигурировании ресурса:{% /reading %}{% reading mode="simple" %}В чём разница между `EnvVar` и знакомым `os.getenv`? Главное — момент, когда читается значение:{% /reading %}

- {% reading mode="original" %}`EnvVar` получает значение переменной окружения **при запуске выполнения**.{% /reading %}{% reading mode="simple" %}`EnvVar` подставляет значение **при запуске выполнения**.{% /reading %}
- {% reading mode="original" %}`os.getenv`, вызванный в определении ресурса, получает значение переменной окружения **при загрузке code location**.{% /reading %}{% reading mode="simple" %}`os.getenv` внутри определения ресурса читает значение раньше — **при загрузке code location**.{% /reading %}

{% reading mode="original" %}Используя `EnvVar` вместо `os.getenv`, можно динамически изменять конфигурацию ресурса. Например, изменить используемую базу DuckDB без перезапуска веб-сервера Dagster, если новое значение доступно окружению процесса выполнения.{% /reading %}{% reading mode="simple" %}С `EnvVar` путь к базе можно менять для новых запусков без перезапуска веб-сервера Dagster. Главное, чтобы процесс, который выполняет ассет, получил новое значение переменной.{% /reading %}

---

### Обновление объекта Definitions

{% reading mode="original" %}В предыдущем уроке ты узнал, что такое code locations, как они работают и как объединять ассеты и другие объекты Dagster с помощью объекта `Definitions`.{% /reading %}{% reading mode="simple" %}Помнишь `Definitions` из урока 5? В нём Dagster собирает объекты своего code location.{% /reading %}

{% reading mode="original" %}Ты видел, что при создании каркаса проекта с помощью `dg` объект `Definitions` автоматически загружает ассеты внутри модуля. То же самое справедливо для ресурсов, однако в файл `resources.py` необходимо внести ещё одно изменение.{% /reading %}{% reading mode="simple" %}Ассеты из каталога `defs` Dagster уже находит автоматически. Ресурс он тоже может загрузить автоматически, но сначала нужно сообщить, под каким именем ассеты будут к нему обращаться.{% /reading %}

1. {% reading mode="original" %}Добавь в файл `resources.py` следующий код:{% /reading %}{% reading mode="simple" %}В конец `resources.py` добавь:{% /reading %}

   ```python
   # src/dagster_essentials/defs/resources.py
   ...

   @dg.definitions
   def resources() -> dg.Definitions:
       return dg.Definitions(resources={"database": database_resource})
   ```

   {% reading mode="original" %}Это сообщает Dagster, как сопоставлять ресурсы с конкретными именами ключей. В данном случае только что определённый ресурс `database_resource` сопоставляется с ключом `database`.{% /reading %}{% reading mode="simple" %}Здесь мы регистрируем ресурс `database_resource` под именем `database`. По этому ключу Dagster сможет передать его в ассет.{% /reading %}

   {% reading mode="original" %}Теперь файл `resources.py` должен выглядеть так:{% /reading %}{% reading mode="simple" %}В итоге весь файл выглядит так:{% /reading %}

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

2. {% reading mode="original" %}В интерфейсе Dagster нажми **Deployment**.{% /reading %}{% reading mode="simple" %}Открой раздел **Deployment** в интерфейсе Dagster.{% /reading %}

3. {% reading mode="original" %}На вкладке **Code locations** нажми кнопку **Reload** рядом с code location `dagster_essentials`.{% /reading %}{% reading mode="simple" %}Найди `dagster_essentials` на вкладке **Code locations** и нажми **Reload**.{% /reading %}

4. {% reading mode="original" %}Нажми на code location, чтобы открыть его.{% /reading %}{% reading mode="simple" %}Открой этот code location.{% /reading %}

5. {% reading mode="original" %}На открывшейся странице code location перейди на вкладку **Definitions**.{% /reading %}{% reading mode="simple" %}Перейди на вкладку **Definitions**.{% /reading %}

6. {% reading mode="original" %}Нажми **Resources** на левой боковой панели и выбери ресурс с именем **database**.{% /reading %}{% reading mode="simple" %}В меню слева открой **Resources** и выбери **database**.{% /reading %}

   {% reading mode="original" %}Обрати внимание, что вкладка **Uses** вверху пока показывает **0**. Ресурс уже определён и загружен, но ни один из ассетов в code location пока его не использует.{% /reading %}{% reading mode="simple" %}Вверху увидишь **Uses: 0**. Это нормально: Dagster уже знает про ресурс, но мы ещё не подключили к нему ни один ассет.{% /reading %}

{% reading mode="original" %}Теперь, когда ресурс настроен, пора использовать его в проекте. В следующем разделе ты узнаешь, как отрефакторить ассеты для работы с ресурсами.{% /reading %}{% reading mode="simple" %}Ресурс готов. Теперь нужно научить ассеты пользоваться им вместо собственного кода подключения.{% /reading %}

## Использование ресурсов в ассетах {% #3-using-resources-in-assets %}

{% reading mode="original" %}Теперь, когда ресурс определён, отрефакторим ассет `taxi_trips`, чтобы использовать его.{% /reading %}{% reading mode="simple" %}Начнём с ассета `taxi_trips`: вместо прямого подключения к базе он будет получать готовый ресурс.{% /reading %}

{% reading mode="original" %}Для начала сравним код до и после изменения.{% /reading %}{% reading mode="simple" %}Сравним старый и новый варианты.{% /reading %}

---

### До добавления ресурса

{% reading mode="original" %}Следующий код показывает, как сейчас выглядит ассет `taxi_trips` без использования ресурса:{% /reading %}{% reading mode="simple" %}Вот как `taxi_trips` подключается к базе сейчас:{% /reading %}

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

{% reading mode="original" %}После добавления ресурса ассет `taxi_trips` выглядит следующим образом.{% /reading %}{% reading mode="simple" %}А вот тот же ассет после перехода на ресурс:{% /reading %}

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

{% reading mode="original" %}Чтобы отрефакторить `taxi_trips` для использования ресурса `database`, необходимо было:{% /reading %}{% reading mode="simple" %}SQL-запрос не изменился. Мы поменяли только способ подключения к базе. Вот три изменения:{% /reading %}

1. {% reading mode="original" %}Заменить импорт `duckdb` на `from dagster_duckdb import DuckDBResource`, чтобы добавить аннотации типов в проект Dagster.{% /reading %}{% reading mode="simple" %}Вместо импорта `duckdb` импортировали тип ресурса: `from dagster_duckdb import DuckDBResource`.{% /reading %}
2. {% reading mode="original" %}Обновить определение функции ассета `taxi_trips`, добавив параметр `database: DuckDBResource`. Эта аннотация типа нужна, чтобы Dagster понимал, что зависимость является ресурсом, а не ассетом.{% /reading %}{% reading mode="simple" %}Добавили параметр `database: DuckDBResource` в функцию `taxi_trips`. По аннотации типа Dagster понимает, что нужно передать сюда ресурс, а не результат другого ассета.{% /reading %}
3. {% reading mode="original" %}Заменить строки, устанавливающие подключение к DuckDB и выполняющие запрос:{% /reading %}{% reading mode="simple" %}Убрали ручное открытие соединения и выполнение запроса:{% /reading %}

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

   {% reading mode="original" %}На следующие строки, использующие ресурс `database`:{% /reading %}{% reading mode="simple" %}Вместо этого берём соединение у ресурса `database`:{% /reading %}

   ```python
   with database.get_connection() as conn:
       conn.execute(query)
   ```

   {% reading mode="original" %}Обрати внимание, что больше не нужно использовать функцию `backoff`. Ресурс Dagster `DuckDBResource` берёт эту функциональность на себя.{% /reading %}{% reading mode="simple" %}Функция `backoff` больше не нужна: повторными попытками подключения занимается сам `DuckDBResource`. Блок `with` управляет временем жизни соединения.{% /reading %}

---

### Перед продолжением

{% reading mode="original" %}Прежде чем двигаться дальше, убедись, что ты:{% /reading %}{% reading mode="simple" %}Проверь, что перед следующим заданием ты сделал три вещи:{% /reading %}

1. {% reading mode="original" %}Обновил файл `defs/assets/trips.py`, добавив отрефакторенный код ассета `taxi_trips`.{% /reading %}{% reading mode="simple" %}Заменил код `taxi_trips` в файле `defs/assets/trips.py` на новый вариант.{% /reading %}
2. {% reading mode="original" %}Перезагрузил Definitions в интерфейсе Dagster.{% /reading %}{% reading mode="simple" %}Нажал **Reload Definitions** в интерфейсе Dagster.{% /reading %}
3. {% reading mode="original" %}Повторно материализовал ассет `taxi_trips`.{% /reading %}{% reading mode="simple" %}Ещё раз материализовал `taxi_trips`.{% /reading %}

## Практика: рефакторинг ассетов для использования ресурсов {% #4-coding-practice-refactoring-assets %}

{% reading mode="original" %}Следующие ассеты используют базу данных DuckDB:{% /reading %}{% reading mode="simple" %}Осталось три ассета, которые сами подключаются к DuckDB:{% /reading %}

- `taxi_zones`
- `manhattan_stats`
- `trips_by_week`

{% reading mode="original" %}Обнови эти ассеты, чтобы они использовали `DuckDBResource`.{% /reading %}{% reading mode="simple" %}Переделай их по тому же принципу: пусть получают `DuckDBResource` и берут соединение у него.{% /reading %}

---

### Проверь свою работу

{% reading mode="original" %}Обновлённые ассеты должны выглядеть примерно как в следующих фрагментах кода. Нажми **View answer**, чтобы посмотреть ответы.{% /reading %}{% reading mode="simple" %}Когда закончишь, сравни свой код с примерами ниже. Чтобы раскрыть решение, нажми **View answer**.{% /reading %}

{% reading mode="original" %}В оставшейся части курса мы будем предполагать, что твой код выглядит как приведённый ниже. Если твой вариант отличается от предоставленных решений, приведи код в соответствие с ответами и повторно материализуй эти ассеты, чтобы подготовиться к следующей части урока.{% /reading %}{% reading mode="simple" %}Дальше мы будем опираться на эти решения. Если в твоём коде есть отличия, приведи его к показанному варианту, а затем снова материализуй ассеты.{% /reading %}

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

{% reading mode="original" %}Обнови импорты в файле `defs/assets/metrics.py` следующим образом:{% /reading %}{% reading mode="simple" %}Начни с импортов в `defs/assets/metrics.py`:{% /reading %}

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

{% reading mode="original" %}Обнови ассет `manhattan_stats`:{% /reading %}{% reading mode="simple" %}Теперь переделай `manhattan_stats`:{% /reading %}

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

{% reading mode="original" %}Обнови ассет `trips_by_week`:{% /reading %}{% reading mode="simple" %}И последний ассет — `trips_by_week`:{% /reading %}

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

{% reading mode="original" %}Ранее мы кратко упоминали вкладку **Resources** на странице **Overview**. Мы уделили ей немного времени, поскольку до этого она не приносила пользы. Теперь, когда ассеты используют ресурс базы данных, с её помощью можно подробнее изучить свои ресурсы.{% /reading %}{% reading mode="simple" %}Раньше во вкладке **Resources** нам почти нечего было смотреть. Теперь четыре ассета используют общий ресурс базы данных. Заглянем туда и посмотрим, что об этом знает Dagster.{% /reading %}

{% table %}

- {% reading mode="original" %}Открытие вкладки Resources{% /reading %}{% reading mode="simple" %}Как открыть Resources{% /reading %}

---

- {% width="60%" %}

  1. {% reading mode="original" %}В интерфейсе Dagster нажми **Deployment**, затем выбери code location `dagster_essentials`.{% /reading %}{% reading mode="simple" %}Открой **Deployment** и выбери code location `dagster_essentials`.{% /reading %}
  2. {% reading mode="original" %}Далее перейди на вкладку **Definitions**, затем выбери **Resources** на боковой панели навигации.{% /reading %}{% reading mode="simple" %}Перейди в **Definitions**, а в меню слева выбери **Resources**.{% /reading %}
  3. {% reading mode="original" %}В столбце **Name** нажми на `database`. Теперь, когда ассеты обновлены для использования ресурса `database`, столбец **Uses** показывает **4**.{% /reading %}{% reading mode="simple" %}Нажми на `database` в столбце **Name**. В столбце **Uses** теперь должно быть **4** — столько ассетов используют ресурс.{% /reading %}

- ![Вкладка Resources для code location dagster_university](/images/dagster-essentials/lesson-6/resources-tab-2.png) {% rowspan=2 %}

{% /table %}

{% table %}

- {% reading mode="original" %}Просмотр сведений о ресурсе{% /reading %}{% reading mode="simple" %}Настройки ресурса{% /reading %}

---

- {% width="60%" %}
  {% reading mode="original" %}Эта страница содержит подробные сведения о ресурсе, например его тип и конфигурацию.{% /reading %}{% reading mode="simple" %}Здесь видно, какой тип у ресурса и с какими параметрами он настроен.{% /reading %}

- ![Вкладка Configuration страницы сведений о ресурсе](/images/dagster-essentials/lesson-6/resource-details.png) {% rowspan=2 %}

{% /table %}

{% table %}

- {% reading mode="original" %}Просмотр использования ресурса{% /reading %}{% reading mode="simple" %}Кто использует ресурс{% /reading %}

---

- {% width="60%" %}
  {% reading mode="original" %}Нажми вкладку **Uses**, чтобы просмотреть информацию об ассетах, использующих этот ресурс.{% /reading %}{% reading mode="simple" %}Открой **Uses** — здесь перечислены ассеты, которые используют ресурс.{% /reading %}

  {% reading mode="original" %}Эта страница важна для понимания того, какие ресурсы доступны и как они используются. Типичные сценарии применения этой информации:{% /reading %}{% reading mode="simple" %}Зачем нужен этот список? Он помогает понять, какие части пайплайна зависят от конкретного сервиса. Например:{% /reading %}

  - {% reading mode="original" %}Определение возможных последствий миграции базы данных.{% /reading %}{% reading mode="simple" %}Перед переносом базы данных можно проверить, какие ассеты затронет изменение.{% /reading %}
  - {% reading mode="original" %}Исследование роста стоимости сервисов и поиск причины увеличения расходов.{% /reading %}{% reading mode="simple" %}Если расходы на сервис выросли, можно посмотреть, какие ассеты его используют, и искать причину.{% /reading %}

- ![Вкладка Uses страницы сведений о ресурсе](/images/dagster-essentials/lesson-6/resource-uses-tab.png) {% rowspan=2 %}

{% /table %}

## Итоги урока {% #6-recap %}

{% reading mode="original" %}Dagster предоставляет множество готовых ресурсов и интеграций. Однако для использования своих инструментов в Dagster библиотека интеграции не обязательна.{% /reading %}{% reading mode="simple" %}У Dagster много готовых ресурсов для популярных сервисов. Но если нужной интеграции нет, это не проблема: можно создать свой ресурс.{% /reading %}

{% reading mode="original" %}Можно передать произвольный объект или подключение в объект `Definitions` своего code location и добавить его как ресурс. Для обычного объекта потребуется указать `ResourceParam[<ClassName>]` в аннотации типа аргумента функции ассета, чтобы Dagster понимал, что имеется в виду ресурс.{% /reading %}{% reading mode="simple" %}В `Definitions` можно зарегистрировать свой объект или подключение. Если это обычный Python-объект, а не специальный класс ресурса Dagster, укажи в параметре ассета тип `ResourceParam[<ClassName>]`. Так Dagster поймёт, что этот параметр — ресурс.{% /reading %}

{% reading mode="original" %}Подробнее обо всех интеграциях Dagster можно узнать в [документации Dagster](https://docs.dagster.io/integrations).{% /reading %}{% reading mode="simple" %}Список готовых интеграций есть в [документации Dagster](https://docs.dagster.io/integrations).{% /reading %}

{% callout %}

> {% reading mode="original" %}‼️ Прежде чем продолжать, обязательно приведи свой код в соответствие с ответом на практическое задание!{% /reading %}{% reading mode="simple" %}‼️ Перед следующим уроком проверь, что твой код совпадает с решением практического задания!{% /reading %}

{% /callout %}

---

[← Урок 5: Definitions и code locations](/dagster-essentials/lesson-5) · [К оглавлению курса](/dagster-essentials) · [Урок 7: Расписания →](/dagster-essentials/lesson-7)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
