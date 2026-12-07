---
title: 'Урок 4: Отладка'
module: 'ai_driven_data_engineering'
lesson: '4'
readingMode: true
---

# Отладка

{% reading_section mode="original" %}

Скиллы полезны не только при разработке с нуля. Они также являются первой линией защиты, когда что-то ломается. А в процессе разработки ошибки неизбежны.

В таких ситуациях знание абстракций Dagster, предоставляемое скиллом, позволяет агенту искать причину в правильном месте вместо случайных исправлений, способных породить дополнительные ошибки.

## Ошибка во время выполнения

Допустим, ты запускаешь три исходных ассета и видишь:

```bash
_duckdb.IOException: IO Error: Cannot open file "/data/jaffle_shop.duckdb": No such file or directory
```

Код предполагает путь к базе DuckDB, которого нет на твоём компьютере. Агент мог записать абсолютный путь, работавший в его контексте, но не в твоём (типичная ошибка обработки путей в сгенерированном ИИ коде). Нужно исправить путь и обеспечить создание родительского каталога.

## Отладка со скиллом

Попроси агента выполнить отладку с активным скиллом:

```text {% obfuscated="true" %}
/dagster-expert The raw assets are failing with this error:
_duckdb.IOException: IO Error: Cannot open file "/data/jaffle_shop.duckdb": No such file or directory
Debug and fix the issue.
```

Скилл даёт агенту лучшее представление об абстракциях Dagster. В частности, агент знает, что конфигурация подключения находится в ресурсах, а не непосредственно в функциях ассетов. Вместо поиска строки пути во всех файлах агент сразу обращается к ресурсу DuckDB, определяет неправильно настроенный путь к базе и исправляет его в нужном месте.

Он также может запустить ассеты и просмотреть последние записи журналов, чтобы подтвердить ошибку перед исправлением и опираться на факты, а не догадки.

## Пример исправления

Агент обновляет определение ресурса, используя путь относительно проекта, и обеспечивает существование родительского каталога при запуске:

```python
from pathlib import Path

import dagster as dg
from dagster_duckdb import DuckDBResource

_DB_PATH = Path(__file__).parents[4] / "data" / "jaffle_shop.duckdb"  # Project-root-relative path so it works from any cwd
_DB_PATH.parent.mkdir(parents=True, exist_ok=True)


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "duckdb": DuckDBResource(database=str(_DB_PATH)),
        }
    )
```

Ранее ресурс мог использовать `database="data/jaffle_shop.duckdb"` (путь относительно рабочего каталога процесса) или абсолютный путь вроде `/data/jaffle_shop.duckdb`. Исправление использует `Path(__file__).parents[4]`, чтобы привязать путь к каталогу проекта независимо от места запуска процесса. Число уровней родителей должно соответствовать фактической структуре проекта. Со скиллом агент с большей вероятностью исправит нужное место (ресурс) и воспользуется надёжным шаблоном работы с путями вместо изменения непосредственно функции ассета.

**Развёртывания веток (Branch Deployments):** при работе в команде или с CI часто требуется испытать изменения в изолированном окружении перед слиянием. Dagster+ поддерживает [развёртывания веток](https://docs.dagster.io/deployment/dagster-plus/deploying-code/branch-deployments), при которых каждая ветка получает собственное развёртывание. Это позволяет запускать и отлаживать пайплайны после изменений агента, не затрагивая production. Такой рабочий процесс (разработка со скиллом и `dg`, проверка через `dg check defs`, запуск и отладка в развёртывании ветки) естественно вписывается в итеративную разработку с ИИ, когда изменения небольшие и частые.

{% /reading_section %}

{% reading_section mode="simple" %}

Ошибка выполнения — нормальная часть разработки. Передай агенту полный traceback и контекст запуска, попроси найти причину, исправить её и повторить проверку.

**Примеры и практические шаги**

## Ошибка во время выполнения

Допустим, ты запускаешь три исходных ассета и видишь:

```bash
_duckdb.IOException: IO Error: Cannot open file "/data/jaffle_shop.duckdb": No such file or directory
```

## Отладка со скиллом

Попроси агента выполнить отладку с активным скиллом:

```text {% obfuscated="true" %}
/dagster-expert The raw assets are failing with this error:
_duckdb.IOException: IO Error: Cannot open file "/data/jaffle_shop.duckdb": No such file or directory
Debug and fix the issue.
```

## Пример исправления

Агент обновляет определение ресурса, используя путь относительно проекта, и обеспечивает существование родительского каталога при запуске:

```python
from pathlib import Path

import dagster as dg
from dagster_duckdb import DuckDBResource

_DB_PATH = Path(__file__).parents[4] / "data" / "jaffle_shop.duckdb"  # Project-root-relative path so it works from any cwd
_DB_PATH.parent.mkdir(parents=True, exist_ok=True)


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "duckdb": DuckDBResource(database=str(_DB_PATH)),
        }
    )
```

Ранее ресурс мог использовать `database="data/jaffle_shop.duckdb"` (путь относительно рабочего каталога процесса) или абсолютный путь вроде `/data/jaffle_shop.duckdb`. Исправление использует `Path(__file__).parents[4]`, чтобы привязать путь к каталогу проекта независимо от места запуска процесса. Число уровней родителей должно соответствовать фактической структуре проекта. Со скиллом агент с большей вероятностью исправит нужное место (ресурс) и воспользуется надёжным шаблоном работы с путями вместо изменения непосредственно функции ассета.

**Развёртывания веток (Branch Deployments):** при работе в команде или с CI часто требуется испытать изменения в изолированном окружении перед слиянием. Dagster+ поддерживает [развёртывания веток](https://docs.dagster.io/deployment/dagster-plus/deploying-code/branch-deployments), при которых каждая ветка получает собственное развёртывание. Это позволяет запускать и отлаживать пайплайны после изменений агента, не затрагивая production. Такой рабочий процесс (разработка со скиллом и `dg`, проверка через `dg check defs`, запуск и отладка в развёртывании ветки) естественно вписывается в итеративную разработку с ИИ, когда изменения небольшие и частые.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
