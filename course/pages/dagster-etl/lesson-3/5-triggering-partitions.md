---
title: 'Урок 3: Запуск партиций'
module: 'dagster_etl'
lesson: '3'
readingMode: true
---

# Запуск партиций

{% reading_section mode="original" %}

Выбор способа автоматизации пайплайнов во многом зависит от того, как поступают данные. На высоком уровне существуют две основные стратегии: выполнение по расписанию и выполнение по событиям.

## ETL по расписанию

ETL-пайплайны по расписанию выполняются через фиксированные интервалы. Это хорошо подходит для данных, поступающих регулярно. Например, если файл загружается каждое утро в 5:00, можно запланировать ETL-процесс на 5:15, оставив небольшой запас времени.

Выполнение по расписанию — простой и распространённый подход к ETL. Он легко настраивается, надёжен и хорошо интегрируется с большинством оркестраторов. Однако ему не хватает гибкости. Что произойдёт, если файл поступит с опозданием, например в 5:45? Без надлежащих уведомлений сбой пайплайна может остаться незамеченным. Даже при наличии уведомлений придётся вручную проверить поступление файла и инициировать разовый запуск для его обработки.

## Событийный ETL

Событийные пайплайны запускаются при изменении состояния, например при появлении нового файла. В этой модели неважно, когда поступил файл (в 5:00, 5:45 или 8:00). Именно обнаружение нового файла запускает пайплайн.

Этот подход гибче и быстрее реагирует на изменения, но требует дополнительной сложности. Нужен способ отслеживания состояния, чтобы система знала, какие файлы уже обработаны, а какие являются новыми. Иначе возможны повторная обработка или пропуск данных.

## Автоматизация в Dagster

Наши два партиционированных пайплайна демонстрируют различия между стратегиями. Ассеты с партициями по времени подходят для расписания, а ассеты с динамическими партициями будут использовать сенсор — механизм Dagster для событийных архитектур.

## Реализация расписаний

Для пайплайна по расписанию используем ассеты, связанные с определением партиций `DailyPartitionsDefinition`. Напомним: для выполнения ассета такое определение требует конкретной даты (например, "2018-01-22").

Поскольку встроенный класс Dagster `DailyPartitionsDefinition` генерирует регулярный набор дневных партиций, Dagster может автоматически создать соответствующее расписание. Достаточно передать задание, которое нужно выполнять, и определить периодичность. Dagster сам сформирует подходящий ключ партиции для каждого запуска:

```python
import dagster as dg

import dagster_and_etl.defs.jobs as jobs

asset_partitioned_schedule = dg.build_schedule_from_partitioned_job(
    jobs.import_partition_job,
)
```

Это упрощает настройку надёжного автоматического ETL для любых сценариев регулярного поступления данных.

## Реализация событийного выполнения

Как уже упоминалось, событийные пайплайны немного сложнее, поскольку требуют хранения состояния: необходимо знать, какие данные уже обработаны, а какие являются новыми. Хорошая новость в том, что Dagster берёт на себя большую часть сложностей управления состоянием благодаря абстракции сенсоров.

Сенсоры Dagster позволяют отслеживать внешние системы, например облачное хранилище, и инициировать запуски пайплайна при обнаружении новых данных. Они особенно полезны при работе с динамическими партициями, для которых набор допустимых ключей не всегда известен заранее.

Вот пример сенсора для ассета с динамическими партициями. Сначала определим задание:

```python
# src/dagster_and_etl/defs/jobs.py
import dagster as dg

import dagster_and_etl.defs.assets as assets

import_dynamic_partition_job = dg.define_asset_job(
    name="import_dynamic_partition_job",
    selection=[
        assets.import_dynamic_partition_file,
        assets.duckdb_dynamic_partition_table,
    ],
)
```

Затем определим сенсор:

```python
# src/dagster_and_etl/defs/sensors.py
import json
import os
from pathlib import Path

import dagster as dg

import dagster_and_etl.defs.jobs as jobs
from dagster_and_etl.defs.assets import dynamic_partitions_def

@dg.sensor(target=jobs.import_dynamic_partition_job)
def dynamic_sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    file_path = Path(__file__).absolute().parent / "../../../data/source/"

    previous_state = json.loads(context.cursor) if context.cursor else {}
    current_state = {}
    runs_to_request = []
    dynamic_partitions_requests = []

    for filename in os.listdir(file_path):
        if filename not in previous_state:
            partition_key = filename.split(".")[0]
            last_modified = os.path.getmtime(file_path)
            current_state[filename] = last_modified

            dynamic_partitions_requests.append(partition_key)
            runs_to_request.append(
                dg.RunRequest(
                    run_key=filename,
                    partition_key=partition_key,
                )
            )

    return dg.SensorResult(
        run_requests=runs_to_request,
        cursor=json.dumps(current_state),
        dynamic_partitions_requests=[
            dynamic_partitions_def.build_add_request(dynamic_partitions_requests)
        ],
    )
```

Приведённый код:

1. Определяет сенсор с помощью декоратора `dg.sensor` для задания `import_dynamic_partition_job`.
2. Получает текущее состояние из `context` сенсора. Оно отражает историю уже обработанных сенсором данных.
3. Перебирает файлы в каталоге `data/sources` и определяет, появились ли новые файлы с момента последнего выполнения сенсора.
4. Инициирует выполнение `import_dynamic_partition_job` для всех добавленных файлов.

Если теперь включить сенсор, он инициирует выполнение для всех трёх файлов каталога `data/sources`.

Такие событийные пайплайны могут быть устойчивее и быстрее реагировать на изменения, но важно учитывать несколько обстоятельств.

Во-первых, нужен доступ к системе, состояние которой проверяется. В нашем примере проблем нет, поскольку наблюдение ведётся за локальной файловой системой. Но если файлы находятся в удалённой системе, к которой нет полного доступа на чтение, возможности надёжного обнаружения изменений могут быть ограничены.

Также необходимо обеспечить эффективность логики сенсора. Например, при чтении бакета S3 с тысячами файлов сенсору пришлось бы опрашивать весь бакет при каждом выполнении. Чтобы избежать этого, часто лучше фильтровать файлы по конкретному префиксу или пути каталога, уменьшая область каждого сканирования.

Наконец, подумай о том, что произойдёт при первом включении сенсора. Поскольку сенсоры обычно обнаруживают всё, что ещё не обработано, первое выполнение может инициировать множество событий, пытаясь обработать всё сразу.

{% /reading_section %}

{% reading_section mode="simple" %}

После объявления партиций надо решить, кто их запускает. Можно выбрать ключ вручную или автоматизировать запуск нужной части, не пересчитывая остальные.

**Примеры и практические шаги**

## Реализация расписаний

Поскольку встроенный класс Dagster `DailyPartitionsDefinition` генерирует регулярный набор дневных партиций, Dagster может автоматически создать соответствующее расписание. Достаточно передать задание, которое нужно выполнять, и определить периодичность. Dagster сам сформирует подходящий ключ партиции для каждого запуска:

```python
import dagster as dg

import dagster_and_etl.defs.jobs as jobs

asset_partitioned_schedule = dg.build_schedule_from_partitioned_job(
    jobs.import_partition_job,
)
```

Это упрощает настройку надёжного автоматического ETL для любых сценариев регулярного поступления данных.

## Реализация событийного выполнения

Вот пример сенсора для ассета с динамическими партициями. Сначала определим задание:

```python
# src/dagster_and_etl/defs/jobs.py
import dagster as dg

import dagster_and_etl.defs.assets as assets

import_dynamic_partition_job = dg.define_asset_job(
    name="import_dynamic_partition_job",
    selection=[
        assets.import_dynamic_partition_file,
        assets.duckdb_dynamic_partition_table,
    ],
)
```

Затем определим сенсор:

```python
# src/dagster_and_etl/defs/sensors.py
import json
import os
from pathlib import Path

import dagster as dg

import dagster_and_etl.defs.jobs as jobs
from dagster_and_etl.defs.assets import dynamic_partitions_def

@dg.sensor(target=jobs.import_dynamic_partition_job)
def dynamic_sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    file_path = Path(__file__).absolute().parent / "../../../data/source/"

    previous_state = json.loads(context.cursor) if context.cursor else {}
    current_state = {}
    runs_to_request = []
    dynamic_partitions_requests = []

    for filename in os.listdir(file_path):
        if filename not in previous_state:
            partition_key = filename.split(".")[0]
            last_modified = os.path.getmtime(file_path)
            current_state[filename] = last_modified

            dynamic_partitions_requests.append(partition_key)
            runs_to_request.append(
                dg.RunRequest(
                    run_key=filename,
                    partition_key=partition_key,
                )
            )

    return dg.SensorResult(
        run_requests=runs_to_request,
        cursor=json.dumps(current_state),
        dynamic_partitions_requests=[
            dynamic_partitions_def.build_add_request(dynamic_partitions_requests)
        ],
    )
```

Приведённый код:

1. Определяет сенсор с помощью декоратора `dg.sensor` для задания `import_dynamic_partition_job`.
2. Получает текущее состояние из `context` сенсора. Оно отражает историю уже обработанных сенсором данных.
3. Перебирает файлы в каталоге `data/sources` и определяет, появились ли новые файлы с момента последнего выполнения сенсора.
4. Инициирует выполнение `import_dynamic_partition_job` для всех добавленных файлов.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
