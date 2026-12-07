---
title: 'Урок 5: Dagster и dlt'
module: 'dagster_etl'
lesson: '5'
readingMode: true
---

# Dagster и dlt

{% reading_section mode="original" %}

Dagster создан для интеграции с лучшими инструментами современной экосистемы данных, чтобы каждый инструмент использовался там, где он наиболее уместен. Поэтому Dagster предоставляет встроенную интеграцию с dlt, объединяющую простоту и гибкость легковесных ETL-фреймворков с надёжностью и возможностями оркестрации Dagster.

Такие легковесные инструменты хорошо сочетаются с Dagster, поскольку могут использовать его существующую архитектуру. Многие самостоятельные ETL-инструменты требуют отдельной инфраструктуры — например, баз данных и очередей задач — для отслеживания состояния и оркестрации. В Dagster эти возможности уже встроены. Вместо дублирования архитектуры инструменты вроде dlt могут интегрироваться напрямую, позволяя Dagster управлять расписаниями и выполнять свои основные функции оркестрации и наблюдаемости.

![Dagster и dlt](/images/dagster-etl/lesson-5/dlt-etl.png)

## Ассеты dlt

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

## Ассеты dlt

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

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
