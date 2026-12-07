---
title: "Урок 5: ETL с dlt"
module: dagster_etl
lesson: "5"
readingMode: true
---

# Урок 5: ETL с dlt

[К оглавлению курса](/dagster-etl)

## Содержание

- [Обзор](#0-overview)
- [dlt](#1-dlt)
- [Основы dlt](#2-basic-dlt)
- [Dagster и dlt](#3-Dagster-and-dlt)
- [Рефакторинг загрузки статических данных с dlt](#4-refactoring-static-data-with-dlt)
- [Рефакторинг API с dlt](#5-refactoring-apis-with-dlt)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

Пайплайны, построенные до сих пор, отлично подходят для изучения основ построения ETL и возможностей Dagster. Однако такие пайплайны не обязательно стоит сразу развёртывать в рабочем окружении. Основная проблема заключается в том, что мы заново изобретаем слишком много частей ETL-процесса, самостоятельно реализуя логику и обрабатывая граничные случаи, с которыми эффективнее справляются существующие инструменты.

Хорошая новость в том, что ETL — универсальная задача, с которой сталкивается практически каждая организация, работающая с данными. Поэтому появилось множество инструментов и фреймворков, упрощающих и стандартизирующих ETL-процессы — от извлечения и преобразования данных до оркестрации и мониторинга. Использование этих инструментов не только сокращает количество шаблонного кода и ошибок, но и позволяет сосредоточиться на частях пайплайна, специфичных для твоей бизнес-логики.

{% /reading_section %}

{% reading_section mode="simple" %}

До сих пор мы писали загрузку сами. Теперь заменим повторяющуюся инфраструктуру библиотекой dlt, оставив управление запуском Dagster.

{% /reading_section %}

## dlt {% #1-dlt %}

{% reading_section mode="original" %}

Один из особенно интересных ETL-фреймворков — [data load tool (dlt)](https://dlthub.com/docs/intro). dlt — легковесная библиотека Python с открытым исходным кодом, предназначенная для упрощения загрузки данных. Она берёт на себя многие трудоёмкие аспекты ETL, включая управление схемами, обработку типов данных и нормализацию, чтобы ты мог сосредоточиться на наиболее важных задачах.

dlt поддерживает широкий набор популярных источников и целевых систем, поэтому можно перемещать данные между системами без самостоятельного создания и сопровождения всей вспомогательной инфраструктуры. Библиотека сохраняет гибкость при реализации сложных или нестандартных рабочих процессов, устраняя большую часть шаблонного кода. В результате пайплайны становятся проще, удобнее в сопровождении и быстрее в разработке.

![dlt](/images/dagster-etl/lesson-5/dlt.png)

Рассмотрим простой пример dlt.

{% /reading_section %}

{% reading_section mode="simple" %}

dlt умеет получать данные из источника, нормализовать структуру и загружать её в назначение. Это библиотека загрузки, а не замена оркестратору.

**Примеры и практические шаги**

Один из особенно интересных ETL-фреймворков — [data load tool (dlt)](https://dlthub.com/docs/intro). dlt — легковесная библиотека Python с открытым исходным кодом, предназначенная для упрощения загрузки данных. Она берёт на себя многие трудоёмкие аспекты ETL, включая управление схемами, обработку типов данных и нормализацию, чтобы ты мог сосредоточиться на наиболее важных задачах.

dlt поддерживает широкий набор популярных источников и целевых систем, поэтому можно перемещать данные между системами без самостоятельного создания и сопровождения всей вспомогательной инфраструктуры. Библиотека сохраняет гибкость при реализации сложных или нестандартных рабочих процессов, устраняя большую часть шаблонного кода. В результате пайплайны становятся проще, удобнее в сопровождении и быстрее в разработке.

![dlt](/images/dagster-etl/lesson-5/dlt.png)

{% /reading_section %}

## Основы dlt {% #2-basic-dlt %}

{% reading_section mode="original" %}

При работе с dlt следует мыслить двумя основными компонентами: источником и местом назначения. В нашем случае источником будет простой список словарей, определённый в коде, а назначением — та же база DuckDB, которую мы использовали на протяжении курса.

Такая настройка позволяет изучить основы работы пайплайна dlt без дополнительной сложности. Освоив механизм, можно легко перейти к динамическим источникам, например API или облачному хранилищу.

```python
import os

import dlt

data = [
    {"id": 1, "name": "Alice"},
    {"id": 2, "name": "Bob"},
]


@dlt.source
def simple_source():
    @dlt.resource
    def load_dict():
        yield data

    return load_dict


pipeline = dlt.pipeline(
    pipeline_name="simple_pipeline",
    destination=dlt.destinations.duckdb(os.getenv("DUCKDB_DATABASE")),
    dataset_name="mydata",
)

load_info = pipeline.run(simple_source())
```

Приведённый код:

1. Создаёт список из двух словарей с именем `data`.
2. Использует декоратор `dlt.source` для определения функции источника. Внутри неё находится функция с декоратором `dlt.resource`, которая выдаёт ранее определённый список.
3. Создаёт пайплайн с помощью `dlt.pipeline()`, задавая его имя, место назначения (DuckDB) и имя набора данных в DuckDB.
4. Выполняет пайплайн с помощью `pipeline.run`.

Этот код можно выполнить, запустив файл:

```bash
python dlt_quick_start.py
```

Поскольку dlt — фреймворк на Python, он работает непосредственно в твоём окружении Python, не требуя дополнительных сервисов или тяжёлых зависимостей.

### Преимущества dlt

Главное преимущество подхода dlt — удобство и простота по сравнению с кодом, который мы ранее писали вручную. Напомним, что при непосредственной работе с DuckDB приходилось самостоятельно выполнять несколько трудоёмких шагов:

* Подготавливать данные, записывая их в CSV.
* Заранее определять целевую таблицу и схему в DuckDB.
* Загружать данные оператором COPY.

dlt абстрагирует все эти обязанности. После определения места назначения dlt берёт остальное на себя. Подход к REST API на основе конфигурации минимизирует объём необходимого кода, сводя его к объекту конфигурации.

Помимо упрощения настройки, dlt предоставляет готовую поддержку ряда сложных сценариев работы с API:

* Пагинация.
* Цепочки и многоэтапные запросы API.
* Другие распространённые проблемы надёжности API.

dlt также отвечает за:

* Создание схем и таблиц.
* Автоматическое определение типов данных.
* Загрузку данных в целевую систему.

Это значительно сокращает количество шаблонного кода и делает ETL-пайплайны удобнее в сопровождении, надёжнее и гибче.

Наконец, хотя здесь мы создаём собственную интеграцию API, dlt также предоставляет готовую поддержку [многих распространённых проверенных источников](https://dlthub.com/docs/dlt-ecosystem/verified-sources/).

{% /reading_section %}

{% reading_section mode="simple" %}

В dlt описываем источник, назначение и pipeline. Запуск pipeline переносит записи и следит за схемой; нам остаётся описать, откуда брать данные.

**Примеры и практические шаги**

Такая настройка позволяет изучить основы работы пайплайна dlt без дополнительной сложности. Освоив механизм, можно легко перейти к динамическим источникам, например API или облачному хранилищу.

```python
import os

import dlt

data = [
    {"id": 1, "name": "Alice"},
    {"id": 2, "name": "Bob"},
]


@dlt.source
def simple_source():
    @dlt.resource
    def load_dict():
        yield data

    return load_dict


pipeline = dlt.pipeline(
    pipeline_name="simple_pipeline",
    destination=dlt.destinations.duckdb(os.getenv("DUCKDB_DATABASE")),
    dataset_name="mydata",
)

load_info = pipeline.run(simple_source())
```

Приведённый код:

1. Создаёт список из двух словарей с именем `data`.
2. Использует декоратор `dlt.source` для определения функции источника. Внутри неё находится функция с декоратором `dlt.resource`, которая выдаёт ранее определённый список.
3. Создаёт пайплайн с помощью `dlt.pipeline()`, задавая его имя, место назначения (DuckDB) и имя набора данных в DuckDB.
4. Выполняет пайплайн с помощью `pipeline.run`.

Этот код можно выполнить, запустив файл:

```bash
python dlt_quick_start.py
```

### Преимущества dlt

Главное преимущество подхода dlt — удобство и простота по сравнению с кодом, который мы ранее писали вручную. Напомним, что при непосредственной работе с DuckDB приходилось самостоятельно выполнять несколько трудоёмких шагов:

* Подготавливать данные, записывая их в CSV.
* Заранее определять целевую таблицу и схему в DuckDB.
* Загружать данные оператором COPY.

Помимо упрощения настройки, dlt предоставляет готовую поддержку ряда сложных сценариев работы с API:

* Пагинация.
* Цепочки и многоэтапные запросы API.
* Другие распространённые проблемы надёжности API.

dlt также отвечает за:

* Создание схем и таблиц.
* Автоматическое определение типов данных.
* Загрузку данных в целевую систему.

Это значительно сокращает количество шаблонного кода и делает ETL-пайплайны удобнее в сопровождении, надёжнее и гибче.

Наконец, хотя здесь мы создаём собственную интеграцию API, dlt также предоставляет готовую поддержку [многих распространённых проверенных источников](https://dlthub.com/docs/dlt-ecosystem/verified-sources/).

{% /reading_section %}

## Dagster и dlt {% #3-Dagster-and-dlt %}

{% reading_section mode="original" %}

Dagster создан для интеграции с лучшими инструментами современной экосистемы данных, чтобы каждый инструмент использовался там, где он наиболее уместен. Поэтому Dagster предоставляет встроенную интеграцию с dlt, объединяющую простоту и гибкость легковесных ETL-фреймворков с надёжностью и возможностями оркестрации Dagster.

Такие легковесные инструменты хорошо сочетаются с Dagster, поскольку могут использовать его существующую архитектуру. Многие самостоятельные ETL-инструменты требуют отдельной инфраструктуры — например, баз данных и очередей задач — для отслеживания состояния и оркестрации. В Dagster эти возможности уже встроены. Вместо дублирования архитектуры инструменты вроде dlt могут интегрироваться напрямую, позволяя Dagster управлять расписаниями и выполнять свои основные функции оркестрации и наблюдаемости.

![Dagster и dlt](/images/dagster-etl/lesson-5/dlt-etl.png)

### Ассеты dlt

Чтобы увидеть это на практике, возьмём только что созданный простой пайплайн dlt и преобразуем его в набор ассетов Dagster.

Мы продолжим использовать функцию `simple_source` с декоратором `@dlt.source`. Единственное изменение — теперь список `data` будет определён непосредственно внутри функции, чтобы она работала как самостоятельный источник данных внутри пайплайна:

```python
@dlt.source
def simple_source():
    @dlt.resource
    def load_dict():
        data = [
            {"id": 1, "name": "Alice"},
            {"id": 2, "name": "Bob"},
        ]

        yield data

    return load_dict
```

Далее обновим файл `resources.py`, добавив `DagsterDltResource`. Этот ресурс позволяет Dagster напрямую выполнять пайплайны dlt, связывая слой оркестрации Dagster с возможностями загрузки данных dlt. При такой интеграции нам больше не нужно определять отдельный ресурс `DuckDBResource` в Dagster: теперь dlt полностью отвечает за загрузку данных в базу:

```python
# src/dagster_and_etl/definitions.py
import dagster as dg
from dagster_dlt import DagsterDltResource


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "dlt": DagsterDltResource(),
        },
    )
```

Вернёмся к файлу `assets.py`, где определим ассеты dlt. Код будет похож на использованный ранее dlt.pipeline, но большая часть логики теперь находится в декораторе `@dlt_assets`. Сама функция просто выдаёт результат выполнения пайплайна dlt:

```python
# src/dagster_and_etl/defs/assets.py
@dlt_assets(
    dlt_source=simple_source(),
    dlt_pipeline=dlt.pipeline(
        pipeline_name="simple_pipeline",
        dataset_name="simple",
        destination="duckdb",
        progress="log",
    ),
)
def dlt_assets(context: dg.AssetExecutionContext, dlt: DagsterDltResource):
    yield from dlt.run(context=context)
```

Теперь тот же пайплайн dlt, который мы построили ранее, можно выполнять и отслеживать средствами Dagster! Интеграция не только улучшает сопровождаемость, но и упрощает код, сокращая количество шаблонных конструкций и делая ETL-пайплайны более модульными и пригодными для рабочего окружения.

В простом примере это работает хорошо, но дальше возможности станут заметнее: мы отрефакторим ранее созданные пайплайны CSV и API, используя dlt для извлечения и загрузки данных, а Dagster — для оркестрации и мониторинга, представляя каждый ресурс dlt как ассет.

{% /reading_section %}

{% reading_section mode="simple" %}

Свяжем dlt pipeline с ассетами Dagster. dlt выполняет перенос, а Dagster показывает зависимости, материализации и результаты запуска.

**Примеры и практические шаги**

Такие легковесные инструменты хорошо сочетаются с Dagster, поскольку могут использовать его существующую архитектуру. Многие самостоятельные ETL-инструменты требуют отдельной инфраструктуры — например, баз данных и очередей задач — для отслеживания состояния и оркестрации. В Dagster эти возможности уже встроены. Вместо дублирования архитектуры инструменты вроде dlt могут интегрироваться напрямую, позволяя Dagster управлять расписаниями и выполнять свои основные функции оркестрации и наблюдаемости.

![Dagster и dlt](/images/dagster-etl/lesson-5/dlt-etl.png)

### Ассеты dlt

Мы продолжим использовать функцию `simple_source` с декоратором `@dlt.source`. Единственное изменение — теперь список `data` будет определён непосредственно внутри функции, чтобы она работала как самостоятельный источник данных внутри пайплайна:

```python
@dlt.source
def simple_source():
    @dlt.resource
    def load_dict():
        data = [
            {"id": 1, "name": "Alice"},
            {"id": 2, "name": "Bob"},
        ]

        yield data

    return load_dict
```

Далее обновим файл `resources.py`, добавив `DagsterDltResource`. Этот ресурс позволяет Dagster напрямую выполнять пайплайны dlt, связывая слой оркестрации Dagster с возможностями загрузки данных dlt. При такой интеграции нам больше не нужно определять отдельный ресурс `DuckDBResource` в Dagster: теперь dlt полностью отвечает за загрузку данных в базу:

```python
# src/dagster_and_etl/definitions.py
import dagster as dg
from dagster_dlt import DagsterDltResource


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "dlt": DagsterDltResource(),
        },
    )
```

Вернёмся к файлу `assets.py`, где определим ассеты dlt. Код будет похож на использованный ранее dlt.pipeline, но большая часть логики теперь находится в декораторе `@dlt_assets`. Сама функция просто выдаёт результат выполнения пайплайна dlt:

```python
# src/dagster_and_etl/defs/assets.py
@dlt_assets(
    dlt_source=simple_source(),
    dlt_pipeline=dlt.pipeline(
        pipeline_name="simple_pipeline",
        dataset_name="simple",
        destination="duckdb",
        progress="log",
    ),
)
def dlt_assets(context: dg.AssetExecutionContext, dlt: DagsterDltResource):
    yield from dlt.run(context=context)
```

Теперь тот же пайплайн dlt, который мы построили ранее, можно выполнять и отслеживать средствами Dagster! Интеграция не только улучшает сопровождаемость, но и упрощает код, сокращая количество шаблонных конструкций и делая ETL-пайплайны более модульными и пригодными для рабочего окружения.

{% /reading_section %}

## Рефакторинг загрузки статических данных с dlt {% #4-refactoring-static-data-with-dlt %}

{% reading_section mode="original" %}

Между исходным CSV-пайплайном и простым примером dlt, который мы только что преобразовали в ассеты Dagster, есть два ключевых отличия. Во-первых, CSV-пайплайн использует конфигурацию запуска для передачи конкретного имени файла во время выполнения. Во-вторых, ассет dlt в данном случае зависит от вышестоящего ассета, подготавливающего файл.

Начнём с повторного использования существующей конфигурации запуска и вышестоящего ассета. Оба можно оставить без изменений. Это позволит сохранить гибкий файловый интерфейс, заменив механизм загрузки данных на dlt:

```python
# src/dagster_and_etl/defs/assets.py
class FilePath(dg.Config):
    path: str


@dg.asset
def import_file(context: dg.AssetExecutionContext, config: FilePath) -> str:
    file_path = (
        Path(__file__).absolute().parent / f"../../../data/source/{config.path}"
    )
    return str(file_path.resolve())
```

Далее необходимо определить функцию `dlt.source` для CSV-пайплайна. Она будет очень похожа на ранее использованную функцию `simple_source`, но с несколькими изменениями: она читает CSV-файл и принимает путь к файлу как входной параметр. Это позволяет динамически передавать обрабатываемый файл, поручая dlt определение схемы:

```python {% obfuscated="true" %}
@dlt.source
def csv_source(file_path: str = None):
    def load_csv():
        import pandas as pd
        df = pd.read_csv(file_path)
        yield df.to_dict(orient="records")

    return load_csv
```

Здесь важно использовать `pandas.read_csv()`: в отличие от встроенного `csv.DictReader` Python, pandas определяет типы столбцов на основе данных, предоставляя dlt типизированные значения для записи корректной схемы в DuckDB.

Это очень полезно. Ранее приходилось жёстко задавать схему целевой таблицы в пайплайнах. Передача управления схемой фреймворку может существенно уменьшить количество ошибок. Однако всё равно следует понимать, какие типы данных он выбрал. Например, почтовый индекс может выглядеть как целое число, но это не означает, что его следует хранить как число.

Пока всё выглядит очень похоже на предыдущую настройку. Мы снова используем декоратор `@dlt_assets` для создания ассетов на основе dlt. Главное отличие — функция `csv_source` принимает входной параметр с путём к файлу.

Как и в предыдущем пайплайне Dagster, этот параметр будет предоставлен вышестоящим ассетом `import_file`. Это позволяет ассету dlt динамически получать путь к файлу и выполнять ETL для конкретного файла, возвращённого `import_file`:

```python {% obfuscated="true" %}
@dlt_assets(
    dlt_source=csv_source(),
    dlt_pipeline=dlt.pipeline(
        pipeline_name="csv_pipeline",
        dataset_name="csv_data",
        destination="duckdb",
        progress="log",
    ),
)
def dlt_csv_assets(
    context: dg.AssetExecutionContext, dlt: DagsterDltResource, import_file
):
    yield from dlt.run(context=context, dlt_source=csv_source(import_file))
```

### Транслятор dlt

Настройка выглядит завершённой, но остаётся ещё один шаг. Поскольку ассеты dlt создаются иначе, они также по-особому обрабатывают зависимости.

Если ты проходил [курс Dagster & dbt](/dagster-dbt), возможно, помнишь необходимость использовать транслятор для сопоставления ассетов dbt с другими ассетами проекта Dagster. Для dlt мы аналогично используем специализированный транслятор (`DagsterDltTranslator`).

В данном случае нужно сопоставить ассет dlt с зависимостью от ассета import_file, чтобы путь к файлу, возвращаемый import_file, передавался функции источника dlt. Это довольно просто реализовать. Наш транслятор будет выглядеть так:

```python
class CustomDagsterDltTranslator(DagsterDltTranslator):
    def get_asset_spec(self, data: DltResourceTranslatorData) -> dg.AssetSpec:
        default_spec = super().get_asset_spec(data)
        return default_spec.replace_attributes(
            deps=[dg.AssetKey("import_file")],
        )
```

После определения транслятора можно передать его в декоратор `dlt_assets` через параметр `dagster_dlt_translator`:

```python
@dlt_assets(
    ...
    dagster_dlt_translator=CustomDagsterDltTranslator(),
)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Перепишем ручное чтение файлов на dlt. Проверим, что загружаются те же данные: рефакторинг должен менять механизм, а не результат.

**Примеры и практические шаги**

Начнём с повторного использования существующей конфигурации запуска и вышестоящего ассета. Оба можно оставить без изменений. Это позволит сохранить гибкий файловый интерфейс, заменив механизм загрузки данных на dlt:

```python
# src/dagster_and_etl/defs/assets.py
class FilePath(dg.Config):
    path: str


@dg.asset
def import_file(context: dg.AssetExecutionContext, config: FilePath) -> str:
    file_path = (
        Path(__file__).absolute().parent / f"../../../data/source/{config.path}"
    )
    return str(file_path.resolve())
```

Далее необходимо определить функцию `dlt.source` для CSV-пайплайна. Она будет очень похожа на ранее использованную функцию `simple_source`, но с несколькими изменениями: она читает CSV-файл и принимает путь к файлу как входной параметр. Это позволяет динамически передавать обрабатываемый файл, поручая dlt определение схемы:

```python {% obfuscated="true" %}
@dlt.source
def csv_source(file_path: str = None):
    def load_csv():
        import pandas as pd
        df = pd.read_csv(file_path)
        yield df.to_dict(orient="records")

    return load_csv
```

Здесь важно использовать `pandas.read_csv()`: в отличие от встроенного `csv.DictReader` Python, pandas определяет типы столбцов на основе данных, предоставляя dlt типизированные значения для записи корректной схемы в DuckDB.

Как и в предыдущем пайплайне Dagster, этот параметр будет предоставлен вышестоящим ассетом `import_file`. Это позволяет ассету dlt динамически получать путь к файлу и выполнять ETL для конкретного файла, возвращённого `import_file`:

```python {% obfuscated="true" %}
@dlt_assets(
    dlt_source=csv_source(),
    dlt_pipeline=dlt.pipeline(
        pipeline_name="csv_pipeline",
        dataset_name="csv_data",
        destination="duckdb",
        progress="log",
    ),
)
def dlt_csv_assets(
    context: dg.AssetExecutionContext, dlt: DagsterDltResource, import_file
):
    yield from dlt.run(context=context, dlt_source=csv_source(import_file))
```

### Транслятор dlt

Настройка выглядит завершённой, но остаётся ещё один шаг. Поскольку ассеты dlt создаются иначе, они также по-особому обрабатывают зависимости.

Если ты проходил [курс Dagster & dbt](/dagster-dbt), возможно, помнишь необходимость использовать транслятор для сопоставления ассетов dbt с другими ассетами проекта Dagster. Для dlt мы аналогично используем специализированный транслятор (`DagsterDltTranslator`).

В данном случае нужно сопоставить ассет dlt с зависимостью от ассета import_file, чтобы путь к файлу, возвращаемый import_file, передавался функции источника dlt. Это довольно просто реализовать. Наш транслятор будет выглядеть так:

```python
class CustomDagsterDltTranslator(DagsterDltTranslator):
    def get_asset_spec(self, data: DltResourceTranslatorData) -> dg.AssetSpec:
        default_spec = super().get_asset_spec(data)
        return default_spec.replace_attributes(
            deps=[dg.AssetKey("import_file")],
        )
```

После определения транслятора можно передать его в декоратор `dlt_assets` через параметр `dagster_dlt_translator`:

```python
@dlt_assets(
    ...
    dagster_dlt_translator=CustomDagsterDltTranslator(),
)
```

{% /reading_section %}

## Рефакторинг API с dlt {% #5-refactoring-apis-with-dlt %}

{% reading_section mode="original" %}

Далее можно перенастроить API-пайплайн с помощью dlt. Это более специализированная реализация, чем загрузка данных из CSV, поэтому функция `@dlt.source` будет содержать больше кода. Однако большую часть логики можно повторно использовать из предыдущего урока.

```python
# src/dagster_and_etl/defs/assets.py
@dlt.source
def nasa_neo_source(start_date: str, end_date: str, api_key: str):
    @dlt.resource
    def fetch_neo_data():
        url = "https://api.nasa.gov/neo/rest/v1/feed"
        params = {
            "start_date": start_date,
            "end_date": end_date,
            "api_key": api_key,
        }

        response = requests.get(url, params=params)
        response.raise_for_status()

        data = response.json()

        for neo in data["near_earth_objects"][start_date]:
            neo_data = {
                "id": neo["id"],
                "name": neo["name"],
                "absolute_magnitude_h": neo["absolute_magnitude_h"],
                "is_potentially_hazardous": neo["is_potentially_hazardous_asteroid"],
            }

            yield neo_data

    return fetch_neo_data
```

Теперь с помощью dlt можно получать данные из API NASA за любой диапазон дат. Вместо декоратора `dlt_assets` можно также поместить этот код непосредственно в ассет dg. Затем обновим функцию `nasa_neo_source`, чтобы она использовала значения конфигурации запуска.

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset
def dlt_nasa(context: dg.AssetExecutionContext, config: NasaDate):
    anchor_date = datetime.datetime.strptime(config.date, "%Y-%m-%d")
    start_date = (anchor_date - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    @dlt.source
    def nasa_neo_source():
        @dlt.resource
        def load_neo_data():
            url = "https://api.nasa.gov/neo/rest/v1/feed"
            params = {
                "start_date": start_date,
                "end_date": config.date,
                "api_key": os.getenv("NASA_API_KEY"),
            }

            response = requests.get(url, params=params)
            response.raise_for_status()

            data = response.json()

            for neo in data["near_earth_objects"][config.date]:
                neo_data = {
                    "id": neo["id"],
                    "name": neo["name"],
                    "absolute_magnitude_h": neo["absolute_magnitude_h"],
                    "is_potentially_hazardous": neo[
                        "is_potentially_hazardous_asteroid"
                    ],
                }

                yield neo_data

        return load_neo_data

    pipeline = dlt.pipeline(
        pipeline_name="nasa_neo_pipeline",
        destination=dlt.destinations.duckdb(os.getenv("DUCKDB_DATABASE")),
        dataset_name="nasa_neo",
    )

    load_info = pipeline.run(nasa_neo_source())

    return load_info
```

Такая реализация функции также позволяет легко добавить партиции, как и для любого другого ассета.

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    partitions_def=nasa_partitions_def,
    automation_condition=dg.AutomationCondition.on_cron("@daily"),
)
def dlt_nasa_partition(context: dg.AssetExecutionContext):
    anchor_date = datetime.datetime.strptime(context.partition_key, "%Y-%m-%d")
    start_date = (anchor_date - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    @dlt.source
    def nasa_neo_source():
        @dlt.resource
        def load_neo_data():
            url = "https://api.nasa.gov/neo/rest/v1/feed"
            params = {
                "start_date": start_date,
                "end_date": context.partition_key,
                "api_key": os.getenv("NASA_API_KEY"),
            }

            response = requests.get(url, params=params)
            response.raise_for_status()

            data = response.json()

            for neo in data["near_earth_objects"][context.partition_key]:
                neo_data = {
                    "id": neo["id"],
                    "name": neo["name"],
                    "absolute_magnitude_h": neo["absolute_magnitude_h"],
                    "is_potentially_hazardous": neo[
                        "is_potentially_hazardous_asteroid"
                    ],
                }

                yield neo_data

        return load_neo_data

    pipeline = dlt.pipeline(
        pipeline_name="nasa_neo_pipeline",
        destination=dlt.destinations.duckdb(os.getenv("DUCKDB_DATABASE")),
        dataset_name="nasa_neo",
    )

    load_info = pipeline.run(nasa_neo_source())

    return load_info
```

{% /reading_section %}

{% reading_section mode="simple" %}

Перенесём HTTP-загрузку на dlt. Вместо самостоятельной обработки каждой стадии опишем источник и параметры; поведение при повторном запуске всё равно нужно проверить.

**Примеры и практические шаги**

Далее можно перенастроить API-пайплайн с помощью dlt. Это более специализированная реализация, чем загрузка данных из CSV, поэтому функция `@dlt.source` будет содержать больше кода. Однако большую часть логики можно повторно использовать из предыдущего урока.

```python
# src/dagster_and_etl/defs/assets.py
@dlt.source
def nasa_neo_source(start_date: str, end_date: str, api_key: str):
    @dlt.resource
    def fetch_neo_data():
        url = "https://api.nasa.gov/neo/rest/v1/feed"
        params = {
            "start_date": start_date,
            "end_date": end_date,
            "api_key": api_key,
        }

        response = requests.get(url, params=params)
        response.raise_for_status()

        data = response.json()

        for neo in data["near_earth_objects"][start_date]:
            neo_data = {
                "id": neo["id"],
                "name": neo["name"],
                "absolute_magnitude_h": neo["absolute_magnitude_h"],
                "is_potentially_hazardous": neo["is_potentially_hazardous_asteroid"],
            }

            yield neo_data

    return fetch_neo_data
```

Теперь с помощью dlt можно получать данные из API NASA за любой диапазон дат. Вместо декоратора `dlt_assets` можно также поместить этот код непосредственно в ассет dg. Затем обновим функцию `nasa_neo_source`, чтобы она использовала значения конфигурации запуска.

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset
def dlt_nasa(context: dg.AssetExecutionContext, config: NasaDate):
    anchor_date = datetime.datetime.strptime(config.date, "%Y-%m-%d")
    start_date = (anchor_date - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    @dlt.source
    def nasa_neo_source():
        @dlt.resource
        def load_neo_data():
            url = "https://api.nasa.gov/neo/rest/v1/feed"
            params = {
                "start_date": start_date,
                "end_date": config.date,
                "api_key": os.getenv("NASA_API_KEY"),
            }

            response = requests.get(url, params=params)
            response.raise_for_status()

            data = response.json()

            for neo in data["near_earth_objects"][config.date]:
                neo_data = {
                    "id": neo["id"],
                    "name": neo["name"],
                    "absolute_magnitude_h": neo["absolute_magnitude_h"],
                    "is_potentially_hazardous": neo[
                        "is_potentially_hazardous_asteroid"
                    ],
                }

                yield neo_data

        return load_neo_data

    pipeline = dlt.pipeline(
        pipeline_name="nasa_neo_pipeline",
        destination=dlt.destinations.duckdb(os.getenv("DUCKDB_DATABASE")),
        dataset_name="nasa_neo",
    )

    load_info = pipeline.run(nasa_neo_source())

    return load_info
```

Такая реализация функции также позволяет легко добавить партиции, как и для любого другого ассета.

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    partitions_def=nasa_partitions_def,
    automation_condition=dg.AutomationCondition.on_cron("@daily"),
)
def dlt_nasa_partition(context: dg.AssetExecutionContext):
    anchor_date = datetime.datetime.strptime(context.partition_key, "%Y-%m-%d")
    start_date = (anchor_date - datetime.timedelta(days=1)).strftime("%Y-%m-%d")

    @dlt.source
    def nasa_neo_source():
        @dlt.resource
        def load_neo_data():
            url = "https://api.nasa.gov/neo/rest/v1/feed"
            params = {
                "start_date": start_date,
                "end_date": context.partition_key,
                "api_key": os.getenv("NASA_API_KEY"),
            }

            response = requests.get(url, params=params)
            response.raise_for_status()

            data = response.json()

            for neo in data["near_earth_objects"][context.partition_key]:
                neo_data = {
                    "id": neo["id"],
                    "name": neo["name"],
                    "absolute_magnitude_h": neo["absolute_magnitude_h"],
                    "is_potentially_hazardous": neo[
                        "is_potentially_hazardous_asteroid"
                    ],
                }

                yield neo_data

        return load_neo_data

    pipeline = dlt.pipeline(
        pipeline_name="nasa_neo_pipeline",
        destination=dlt.destinations.duckdb(os.getenv("DUCKDB_DATABASE")),
        dataset_name="nasa_neo",
    )

    load_info = pipeline.run(nasa_neo_source())

    return load_info
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
