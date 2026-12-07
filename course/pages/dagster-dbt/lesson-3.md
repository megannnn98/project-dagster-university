---
title: "Урок 3: Подключение dbt к Dagster"
module: dbt_dagster
lesson: "3"
readingMode: true
---

# Урок 3: Подключение dbt к Dagster

[К оглавлению курса](/dagster-dbt)

## Содержание

- [Обзор](#1-overview)
- [Подготовка проекта dbt](#2-constructing-the-dbt-project)
- [Представление проекта dbt в Dagster](#3-representing-the-dbt-project-in-dagster)
- [Создание ресурса Dagster для запуска dbt](#4-creating-a-dbt-resource-in-dagster)
- [Загрузка моделей dbt в Dagster как ассетов](#5-loading-dbt-models-into-dagster-as-assets)
- [Обновление объекта Definitions](#6-updating-the-definitions-object)
- [Просмотр моделей dbt в интерфейсе Dagster](#7-viewing-dbt-models-in-the-dagster-ui)
- [Проверка знаний](#knowledge-check)

## Обзор {% #1-overview %}

{% reading_section mode="original" %}

В первом уроке вы узнали, что Dagster и dbt используют близкие концепции: оба инструмента позволяют строить модели данных, определять связи между ними и материализовывать их. Модели dbt концептуально являются ассетами данных, которые можно представить в Dagster.

В этом уроке вы примените эти знания: подключите проект dbt к Dagster, вручную запустите модели dbt и разберётесь, что происходит при выполнении dbt через Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Сейчас dbt и Dagster существуют отдельно. Свяжем их так, чтобы модели появились в графе как обычные ассеты.

{% /reading_section %}

## Подготовка проекта dbt {% #2-constructing-the-dbt-project %}

{% reading_section mode="original" %}

Вне зависимости от Dagster большинство команд dbt создаёт набор файлов в новом каталоге `target`. Самый важный из них — `manifest.json`, обычно называемый файлом манифеста. [Этот файл](https://docs.getdbt.com/reference/artifacts/manifest-json) содержит полное описание проекта dbt в предсказуемом формате.

При загрузке code location Dagster читает манифест, обнаруживает модели dbt и превращает их в ассеты Dagster. Создать `manifest.json` можно разными способами; мы рекомендуем команду `dbt parse`.

Перейдите в каталог `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics` и выполните:

```bash
cd dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics # if you haven't set the directory yet
dbt parse
```

Убедитесь, что появились:

1. Каталог `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics/target`.
2. Файл `manifest.json` внутри `target`.

{% callout %}
> 💡 Мы рекомендуем `dbt parse`, потому что, в отличие от таких команд, как `dbt compile`, для создания манифеста ей не требуется подключение к хранилищу данных. Это обеспечивает быструю и предсказуемую работу как локально, так и при развёртывании.
>
> Если модели dbt используют [запросы для анализа структуры данных](https://docs.getdbt.com/reference/commands/compile#interactive-compile), может потребоваться `dbt compile`.
{% /callout %}

В четвёртом уроке рассмотрим автоматическую подготовку манифеста при разработке; в седьмом — его создание при развёртывании.

{% /reading_section %}

{% reading_section mode="simple" %}

dbt строит граф из SQL-моделей и ссылок ref и source. Подготовим проект и получим его машиночитаемое описание.

**Примеры и практические шаги**

Вне зависимости от Dagster большинство команд dbt создаёт набор файлов в новом каталоге `target`. Самый важный из них — `manifest.json`, обычно называемый файлом манифеста. [Этот файл](https://docs.getdbt.com/reference/artifacts/manifest-json) содержит полное описание проекта dbt в предсказуемом формате.

Перейдите в каталог `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics` и выполните:

```bash
cd dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics # if you haven't set the directory yet
dbt parse
```

Убедитесь, что появились:

1. Каталог `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics/target`.
2. Файл `manifest.json` внутри `target`.

{% callout %}
> 💡 Мы рекомендуем `dbt parse`, потому что, в отличие от таких команд, как `dbt compile`, для создания манифеста ей не требуется подключение к хранилищу данных. Это обеспечивает быструю и предсказуемую работу как локально, так и при развёртывании.
>
> Если модели dbt используют [запросы для анализа структуры данных](https://docs.getdbt.com/reference/commands/compile#interactive-compile), может потребоваться `dbt compile`.
{% /callout %}

{% /reading_section %}

## Представление проекта dbt в Dagster {% #3-representing-the-dbt-project-in-dagster %}

{% reading_section mode="original" %}

В этом курсе код Dagster будет часто обращаться к проекту dbt и файлу `target/manifest.json`. Удобно создать переиспользуемое представление проекта с помощью класса `DbtProject`.

> 📝 **Примечание:** файл `defs/project.py` уже есть в начальном проекте, но пока пуст. Весь приведённый ниже код нужно добавить в него.

Добавьте импорты в `defs/project.py`:

```python
# src/dagster_and_dbt/defs/project.py
from pathlib import Path

from dagster_dbt import DbtProject
```

Класс `Path` из стандартного модуля `pathlib` поможет задать точный путь к проекту dbt. Класс `DbtProject` импортируется из установленного ранее пакета `dagster_dbt`.

После импортов добавьте:

```python
dbt_project = DbtProject(
  project_dir=Path(__file__).joinpath("../..", "analytics").resolve(),
)
```

Этот код создаёт представление проекта под именем `dbt_project`. Разберём выражение, задающее каталог:

- Путь к файлу `project.py`, доступный через `__file__`, служит отправной точкой.
- Аргументы `joinpath` добавляют к этому пути:
   - Переход на два уровня вверх (`"../.."`). Поскольку исходный путь включает имя файла, это приводит к каталогу `src/dagster_and_dbt`.
   - Имя каталога `analytics`, содержащего проект dbt.
- Метод `resolve` преобразует результат в абсолютный путь, не зависящий от текущего рабочего каталога.

Полный файл `defs/project.py` должен выглядеть так:

```python
# src/dagster_and_dbt/defs/project.py
from pathlib import Path

from dagster_dbt import DbtProject

dbt_project = DbtProject(
    project_dir=Path(__file__).joinpath("../..", "analytics").resolve(),
)
```

> 💡 **Застряли?** Сравните свой код с готовым примером в `src/dagster_and_dbt/completed/lesson_3/defs/project.py`.

Теперь представление `dbt_project` можно использовать из других файлов. Начнём с создания ресурса Dagster, который будет запускать dbt.

{% /reading_section %}

{% reading_section mode="simple" %}

DbtProject сообщает Dagster, где лежит проект и его манифест. Манифест содержит модели и зависимости; Dagster использует его при загрузке Definitions.

**Примеры и практические шаги**

Добавьте импорты в `defs/project.py`:

```python
# src/dagster_and_dbt/defs/project.py
from pathlib import Path

from dagster_dbt import DbtProject
```

После импортов добавьте:

```python
dbt_project = DbtProject(
  project_dir=Path(__file__).joinpath("../..", "analytics").resolve(),
)
```

Этот код создаёт представление проекта под именем `dbt_project`. Разберём выражение, задающее каталог:

- Путь к файлу `project.py`, доступный через `__file__`, служит отправной точкой.
- Аргументы `joinpath` добавляют к этому пути:
   - Переход на два уровня вверх (`"../.."`). Поскольку исходный путь включает имя файла, это приводит к каталогу `src/dagster_and_dbt`.
   - Имя каталога `analytics`, содержащего проект dbt.
- Метод `resolve` преобразует результат в абсолютный путь, не зависящий от текущего рабочего каталога.

Полный файл `defs/project.py` должен выглядеть так:

```python
# src/dagster_and_dbt/defs/project.py
from pathlib import Path

from dagster_dbt import DbtProject

dbt_project = DbtProject(
    project_dir=Path(__file__).joinpath("../..", "analytics").resolve(),
)
```

{% /reading_section %}

## Создание ресурса Dagster для запуска dbt {% #4-creating-a-dbt-resource-in-dagster %}

{% reading_section mode="original" %}

Следующий шаг — определить ресурс Dagster, через который будут запускаться и настраиваться команды dbt.

Основной ресурс, с которым вы будете работать, — `DbtCliResource`. В следующих разделах рассмотрим его методы и настройку действий Dagster при выполнении dbt.

> 💡 **Напоминание о ресурсах:** ресурсы — рекомендуемый в Dagster способ подключения к другим сервисам и инструментам: dbt, хранилищу данных или BI-инструменту.

Откройте `defs/resources.py`, где уже определены другие ресурсы. Мы будем дополнять этот файл.

> ⚠️ **Важно:** в `resources.py` уже есть `database_resource`, `smart_open_config` и другие импорты. Сохраните этот код и добавьте к нему импорты и определение ресурса dbt.

1. В начало файла, рядом с существующими импортами, добавьте:

   ```python
   from dagster_dbt import DbtCliResource

   from dagster_and_dbt.defs.project import dbt_project
   ```

2. После кода `smart_open_config` добавьте определение `dbt_resource`:

   ```python
   dbt_resource = DbtCliResource(
       project_dir=dbt_project,
   )
   ```

3. Обновите функцию с декоратором `@dg.definitions`, включив новый ресурс `dbt`:

   ```python
   @dg.definitions
   def resources():
       return dg.Definitions(
           resources={
               "database": database_resource,
               "dbt": dbt_resource,
           },
       )
   ```

После изменений полный файл `resources.py` должен выглядеть так:

```python
# src/dagster_and_dbt/defs/resources.py
import os

import boto3
import dagster as dg
from dagster_dbt import DbtCliResource
from dagster_duckdb import DuckDBResource

from dagster_and_dbt.defs.project import dbt_project

database_resource = DuckDBResource(
    database=dg.EnvVar("DUCKDB_DATABASE"),
)

if os.getenv("DAGSTER_ENVIRONMENT") == "prod":
    session = boto3.Session(
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_REGION"),
    )
    smart_open_config = {"client": session.client("s3")}
else:
    smart_open_config = {}


dbt_resource = DbtCliResource(
    project_dir=dbt_project,
)


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "database": database_resource,
            "dbt": dbt_resource,
        },
    )
```

Добавленный код:

1. Импортирует `DbtCliResource` из установленного ранее пакета `dagster_dbt`.
2. Импортирует созданное представление `dbt_project`.
3. Создаёт экземпляр `DbtCliResource` под именем `dbt_resource`.
4. Указывает ресурсу, что запускать нужно проект `dbt_project`.
5. Добавляет ресурс в Definitions для автоматической загрузки.

{% /reading_section %}

{% reading_section mode="simple" %}

DbtCliResource — обёртка над запуском dbt из Python. Создаём ресурс один раз и передаём его функциям ассетов.

**Примеры и практические шаги**

Откройте `defs/resources.py`, где уже определены другие ресурсы. Мы будем дополнять этот файл.

> ⚠️ **Важно:** в `resources.py` уже есть `database_resource`, `smart_open_config` и другие импорты. Сохраните этот код и добавьте к нему импорты и определение ресурса dbt.

1. В начало файла, рядом с существующими импортами, добавьте:

   ```python
   from dagster_dbt import DbtCliResource

   from dagster_and_dbt.defs.project import dbt_project
   ```

2. После кода `smart_open_config` добавьте определение `dbt_resource`:

   ```python
   dbt_resource = DbtCliResource(
       project_dir=dbt_project,
   )
   ```

3. Обновите функцию с декоратором `@dg.definitions`, включив новый ресурс `dbt`:

   ```python
   @dg.definitions
   def resources():
       return dg.Definitions(
           resources={
               "database": database_resource,
               "dbt": dbt_resource,
           },
       )
   ```

После изменений полный файл `resources.py` должен выглядеть так:

```python
# src/dagster_and_dbt/defs/resources.py
import os

import boto3
import dagster as dg
from dagster_dbt import DbtCliResource
from dagster_duckdb import DuckDBResource

from dagster_and_dbt.defs.project import dbt_project

database_resource = DuckDBResource(
    database=dg.EnvVar("DUCKDB_DATABASE"),
)

if os.getenv("DAGSTER_ENVIRONMENT") == "prod":
    session = boto3.Session(
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_REGION"),
    )
    smart_open_config = {"client": session.client("s3")}
else:
    smart_open_config = {}


dbt_resource = DbtCliResource(
    project_dir=dbt_project,
)


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "database": database_resource,
            "dbt": dbt_resource,
        },
    )
```

Добавленный код:

1. Импортирует `DbtCliResource` из установленного ранее пакета `dagster_dbt`.
2. Импортирует созданное представление `dbt_project`.
3. Создаёт экземпляр `DbtCliResource` под именем `dbt_resource`.
4. Указывает ресурсу, что запускать нужно проект `dbt_project`.
5. Добавляет ресурс в Definitions для автоматической загрузки.

{% /reading_section %}

## Загрузка моделей dbt в Dagster как ассетов {% #5-loading-dbt-models-into-dagster-as-assets %}

{% reading_section mode="original" %}

Теперь посмотрим на модели dbt в графе ассетов Dagster.

---

### Превращение моделей dbt в ассеты с помощью @dbt_assets

Главную роль играет декоратор `@dbt_assets`. Он описывает проект dbt для Dagster, сообщая, какие модели существуют. В теле декорированной функции вы задаёте, как Dagster должен запускать эти модели.

Для многих проектов достаточно одной функции с `@dbt_assets`, управляющей всем проектом dbt. Несколько определений могут понадобиться, если:

- У вас несколько проектов dbt.
- Нужно исключить определённые модели dbt.
- Для разных групп моделей нужны разные команды, например `dbt build` для большинства и `dbt run --no-version-check` для остальных.
- После выполнения некоторых моделей нужно выполнить дополнительные действия, например отправить уведомление.
- Разным группам моделей нужны разные настройки, например партиционирование только для части моделей.

Пока создадим одно определение с `@dbt_assets`. В одном из следующих уроков нам понадобится второе.

---

### Аргументы декоратора и параметры функции

Настройки определения `@dbt_assets` задаются в двух местах.

**Аргументы декоратора** (`manifest`, `select`, `exclude`, `partitions_def`, `dagster_dbt_translator`) — статические настройки. Dagster читает их при загрузке, до начала запуска, и строит граф ассетов. Они определяют, _какие ассеты существуют_ и _как они связаны_.

**Параметры функции** (`context: dg.AssetExecutionContext`, `dbt: DbtCliResource`) передаются при выполнении. `context` содержит данные конкретного запуска: ключ активной партиции, идентификатор запуска и логгер. Ресурс `dbt` непосредственно вызывает команды dbt.

Если настройка нужна Dagster до начала запуска, ей место в аргументах декоратора. Если она имеет смысл только во время выполнения — в параметрах функции.

Сама команда (`dbt run`, `dbt build` и другие) задаётся в теле функции. Одна функция с `@dbt_assets` выполняет общую команду для своей группы моделей. Чтобы запускать разные команды для разных групп, создайте несколько определений с `@dbt_assets`, разделив модели через `select` и `exclude`. Этот подход показан в шестом уроке.

---

### Загрузка моделей как ассетов

1. Создайте файл `dbt.py` в каталоге `defs/assets/` вручную или командой `dg`:

   ```bash
   dg scaffold defs dagster.asset assets/dbt.py
   ```

   > ⚠️ **Примечание:** команда создаёт шаблон с `@dg.asset`. Ниже мы полностью заменим его содержимое, поскольку для моделей dbt нужен специальный декоратор `@dbt_assets`.

2. Замените содержимое `dbt.py` следующими импортами:

   ```python
   # src/dagster_and_dbt/defs/assets/dbt.py
   import dagster as dg
   from dagster_dbt import dbt_assets, DbtCliResource
   
   from dagster_and_dbt.defs.project import dbt_project
   ```

3. С помощью `@dbt_assets` определите новую функцию ассетов и передайте ссылку на манифест проекта:

   ```python
   @dbt_assets(
       manifest=dbt_project.manifest_path,
   )
   def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
   ```

   Путь к манифесту доступен через атрибут `manifest_path` созданного ранее представления `dbt_project`.

   Функция принимает два параметра: `context` сообщает, какие модели dbt запускать и с какими настройками; `dbt` — ресурс для выполнения команд dbt.

4. Добавьте в тело `dbt_analytics`:

   ```python
   yield from dbt.cli(["run"], context=context).stream()
   ```

   Разберём эту строку:

   - Метод `.cli` ресурса `dbt` типа `DbtCliResource` выполняет команду dbt.
   - Метод `.stream()` получает события и результаты выполнения.
     - Это один из способов получить события Dagster, например сведения о материализации моделей и результатах тестов. Начните с него, а затем по необходимости изучите другие методы, в том числе получение артефактов завершённого запуска. Здесь выполняется команда `dbt run`.
   - `stream` возвращает генератор событий Dagster. Конструкция `yield from` передаёт эти события Dagster, позволяя отслеживать материализации ассетов.

Теперь `defs/assets/dbt.py` должен выглядеть так:

```python
# src/dagster_and_dbt/defs/assets/dbt.py
import dagster as dg
from dagster_dbt import DbtCliResource, dbt_assets

from dagster_and_dbt.defs.project import dbt_project


@dbt_assets(
    manifest=dbt_project.manifest_path,
)
def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["run"], context=context).stream()
```

{% /reading_section %}

{% reading_section mode="simple" %}

Декоратор @dbt_assets читает манифест и создаёт определения ассетов. Тело функции вызывает dbt CLI и передаёт события выполнения в Dagster.

**Примеры и практические шаги**

### Превращение моделей dbt в ассеты с помощью @dbt_assets

Для многих проектов достаточно одной функции с `@dbt_assets`, управляющей всем проектом dbt. Несколько определений могут понадобиться, если:

- У вас несколько проектов dbt.
- Нужно исключить определённые модели dbt.
- Для разных групп моделей нужны разные команды, например `dbt build` для большинства и `dbt run --no-version-check` для остальных.
- После выполнения некоторых моделей нужно выполнить дополнительные действия, например отправить уведомление.
- Разным группам моделей нужны разные настройки, например партиционирование только для части моделей.

### Загрузка моделей как ассетов

1. Создайте файл `dbt.py` в каталоге `defs/assets/` вручную или командой `dg`:

   ```bash
   dg scaffold defs dagster.asset assets/dbt.py
   ```

   > ⚠️ **Примечание:** команда создаёт шаблон с `@dg.asset`. Ниже мы полностью заменим его содержимое, поскольку для моделей dbt нужен специальный декоратор `@dbt_assets`.

2. Замените содержимое `dbt.py` следующими импортами:

   ```python
   # src/dagster_and_dbt/defs/assets/dbt.py
   import dagster as dg
   from dagster_dbt import dbt_assets, DbtCliResource
   
   from dagster_and_dbt.defs.project import dbt_project
   ```

3. С помощью `@dbt_assets` определите новую функцию ассетов и передайте ссылку на манифест проекта:

   ```python
   @dbt_assets(
       manifest=dbt_project.manifest_path,
   )
   def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
   ```

   Функция принимает два параметра: `context` сообщает, какие модели dbt запускать и с какими настройками; `dbt` — ресурс для выполнения команд dbt.

4. Добавьте в тело `dbt_analytics`:

   ```python
   yield from dbt.cli(["run"], context=context).stream()
   ```

   Разберём эту строку:

   - Метод `.cli` ресурса `dbt` типа `DbtCliResource` выполняет команду dbt.
   - Метод `.stream()` получает события и результаты выполнения.
     - Это один из способов получить события Dagster, например сведения о материализации моделей и результатах тестов. Начните с него, а затем по необходимости изучите другие методы, в том числе получение артефактов завершённого запуска. Здесь выполняется команда `dbt run`.
   - `stream` возвращает генератор событий Dagster. Конструкция `yield from` передаёт эти события Dagster, позволяя отслеживать материализации ассетов.

Теперь `defs/assets/dbt.py` должен выглядеть так:

```python
# src/dagster_and_dbt/defs/assets/dbt.py
import dagster as dg
from dagster_dbt import DbtCliResource, dbt_assets

from dagster_and_dbt.defs.project import dbt_project


@dbt_assets(
    manifest=dbt_project.manifest_path,
)
def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["run"], context=context).stream()
```

{% /reading_section %}

## Обновление объекта Definitions {% #6-updating-the-definitions-object %}

{% reading_section mode="original" %}

Мы уже зарегистрировали ресурсы в `defs/resources.py`, поэтому обновлять `definitions.py` не нужно: он автоматически загрузит все объекты Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Недостаточно написать функции: их нужно зарегистрировать вместе с ресурсом dbt. Definitions соединяет все эти части в загружаемый проект.

{% /reading_section %}

## Просмотр моделей dbt в интерфейсе Dagster {% #7-viewing-dbt-models-in-the-dagster-ui %}

{% reading_section mode="original" %}

После выполнения предыдущих шагов модели dbt готовы к просмотру как ассеты:

1. Если ещё не сделали этого, выполните `dg dev` и откройте [http://localhost:3000](http://localhost:3000).
2. На левой боковой панели нажмите **Catalog** (в некоторых версиях — **Assets**), затем **View global asset lineage**.
3. Разверните группу `default` в графе ассетов.
4. В проекте Dagster должны появиться два ассета моделей dbt: `stg_trips` и `stg_zones`.

   Если их нет, нажмите **Reload definitions**, чтобы перезагрузить code location.

   ![Ассеты dbt с метаданными описания в интерфейсе Dagster](/images/dagster-dbt/lesson-3/asset-description-metadata.png)

Описания моделей из `staging.yml` переносятся в метаданные Dagster. Например, описание `stg_zones` будет содержать _“The taxi zones, with enriched records and additional flags”_ — «Зоны такси с обогащёнными записями и дополнительными флагами».

Оранжевый логотип dbt у ассетов указывает, что это модели dbt.

Нажмите узел `stg_trips` и посмотрите на правую боковую панель. Там уже есть метаданные: код модели dbt, история длительности материализаций и схема модели.

{% table %}

- Код модели dbt
- Схема модели

---

- ![Код модели dbt в метаданных ассета Dagster](/images/dagster-dbt/lesson-3/dbt-asset-code.png)
- ![Схема модели в метаданных ассета Dagster](/images/dagster-dbt/lesson-3/dbt-asset-table-schema.png)

{% /table %}

---

### Запуск моделей dbt через Dagster

После знакомства с представлением моделей dbt в Dagster материализуем их:

1. Выберите ассет `stg_zones`.
2. Удерживая **Command** (или **Control** в Windows/Linux), нажмите ассет `stg_trips`.
3. Нажмите **Materialize selected** в правой верхней части графа.
4. Перейдите к запуску через уведомление сверху страницы или хеш в правом нижнем углу узла ассета dbt.
5. Под идентификатором запуска (в примере `35b467ce`) переключите представление с **временной шкалы (секундомер)** на **плоское представление (блоки)**.

Страница запуска должна выглядеть примерно так:

![Страница сведений о запуске в Dagster](/images/dagster-dbt/lesson-3/dbt-run-details-page.png)

На диаграмме всего один блок — один шаг. Dagster выполняет dbt одним вызовом команды CLI. Шаг получает имя функции с `@dbt_assets`: в нашем файле `assets/dbt.py` это `dbt_analytics`.

В журнале видны команды dbt, которые выполняет Dagster, и материализации отдельных моделей. Рассмотрим два вида записей.

#### Команды dbt

![Команда dbt, выделенная в журнале запуска Dagster](/images/dagster-dbt/lesson-3/dbt-logs-dbt-command.png)

Запись показывает исполняемую команду. В данном случае это `dbt run`, заданная в ассете `dbt_analytics`.

{% callout %}

> 💡 **Что означает `--select fqn:*`?** Dagster стремится выполнить dbt за минимальное число вызовов. `fqn` — [метод выбора узлов dbt](https://docs.getdbt.com/reference/node-selection/methods#the-fqn-method), использующий полные имена узлов из `manifest.json`. Символ `*` означает выбор всех моделей dbt.
> {% /callout %}

#### События материализации

![События материализации ассетов dbt в журнале Dagster](/images/dagster-dbt/lesson-3/dbt-logs-materialization-events.png)

Эти события показывают, что `stg_zones` и `stg_trips` успешно материализованы при выполнении dbt.

Попробуйте запустить только одну модель. Dagster динамически сформирует аргумент `--select` в соответствии с выбранными ассетами.

{% /reading_section %}

{% reading_section mode="simple" %}

Открой граф: модели dbt должны отображаться отдельными ассетами. При материализации Dagster запускает dbt и показывает события и логи по моделям.

**Примеры и практические шаги**

После выполнения предыдущих шагов модели dbt готовы к просмотру как ассеты:

1. Если ещё не сделали этого, выполните `dg dev` и откройте [http://localhost:3000](http://localhost:3000).
2. На левой боковой панели нажмите **Catalog** (в некоторых версиях — **Assets**), затем **View global asset lineage**.
3. Разверните группу `default` в графе ассетов.
4. В проекте Dagster должны появиться два ассета моделей dbt: `stg_trips` и `stg_zones`.

   Если их нет, нажмите **Reload definitions**, чтобы перезагрузить code location.

   ![Ассеты dbt с метаданными описания в интерфейсе Dagster](/images/dagster-dbt/lesson-3/asset-description-metadata.png)

Нажмите узел `stg_trips` и посмотрите на правую боковую панель. Там уже есть метаданные: код модели dbt, история длительности материализаций и схема модели.

{% table %}

- Код модели dbt
- Схема модели

---

- ![Код модели dbt в метаданных ассета Dagster](/images/dagster-dbt/lesson-3/dbt-asset-code.png)
- ![Схема модели в метаданных ассета Dagster](/images/dagster-dbt/lesson-3/dbt-asset-table-schema.png)

{% /table %}

### Запуск моделей dbt через Dagster

После знакомства с представлением моделей dbt в Dagster материализуем их:

1. Выберите ассет `stg_zones`.
2. Удерживая **Command** (или **Control** в Windows/Linux), нажмите ассет `stg_trips`.
3. Нажмите **Materialize selected** в правой верхней части графа.
4. Перейдите к запуску через уведомление сверху страницы или хеш в правом нижнем углу узла ассета dbt.
5. Под идентификатором запуска (в примере `35b467ce`) переключите представление с **временной шкалы (секундомер)** на **плоское представление (блоки)**.

Страница запуска должна выглядеть примерно так:

![Страница сведений о запуске в Dagster](/images/dagster-dbt/lesson-3/dbt-run-details-page.png)

#### Команды dbt

![Команда dbt, выделенная в журнале запуска Dagster](/images/dagster-dbt/lesson-3/dbt-logs-dbt-command.png)

Запись показывает исполняемую команду. В данном случае это `dbt run`, заданная в ассете `dbt_analytics`.

{% callout %}

> 💡 **Что означает `--select fqn:*`?** Dagster стремится выполнить dbt за минимальное число вызовов. `fqn` — [метод выбора узлов dbt](https://docs.getdbt.com/reference/node-selection/methods#the-fqn-method), использующий полные имена узлов из `manifest.json`. Символ `*` означает выбор всех моделей dbt.
> {% /callout %}

#### События материализации

![События материализации ассетов dbt в журнале Dagster](/images/dagster-dbt/lesson-3/dbt-logs-materialization-events.png)

Эти события показывают, что `stg_zones` и `stg_trips` успешно материализованы при выполнении dbt.

Попробуйте запустить только одну модель. Dagster динамически сформирует аргумент `--select` в соответствии с выбранными ассетами.

{% /reading_section %}

## Проверка знаний {% #knowledge-check %}

{% reading_section mode="original" %}

Команда `dbt run` выполняет модели. Команда `dbt build` дополнительно выполняет тесты dbt в нужном порядке и останавливает зависимые действия при неуспешной проверке. Обычно стоит начинать с `dbt build`, чтобы вместе с выполнением моделей получать проверки качества данных.

1. Откройте `defs/assets/dbt.py`.
2. Измените `dbt_analytics`, чтобы функция выполняла `dbt build` вместо `dbt run`:

   ```python
   # src/dagster_and_dbt/defs/assets/dbt.py
   @dbt_assets(
       manifest=dbt_project.manifest_path
   )
   def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
       yield from dbt.cli(["build"], context=context).stream()
   ```

3. В интерфейсе Dagster повторно материализуйте обе модели dbt.
4. Откройте страницу сведений о начавшемся запуске и изучите журнал.

Закончив, переходите к следующей странице.

{% /reading_section %}

{% reading_section mode="simple" %}

Проверь, можешь ли объяснить разницу между DbtProject, манифестом, ресурсом и декоратором. Затем реши вопросы ниже.

**Примеры и практические шаги**

Команда `dbt run` выполняет модели. Команда `dbt build` дополнительно выполняет тесты dbt в нужном порядке и останавливает зависимые действия при неуспешной проверке. Обычно стоит начинать с `dbt build`, чтобы вместе с выполнением моделей получать проверки качества данных.

1. Откройте `defs/assets/dbt.py`.
2. Измените `dbt_analytics`, чтобы функция выполняла `dbt build` вместо `dbt run`:

   ```python
   # src/dagster_and_dbt/defs/assets/dbt.py
   @dbt_assets(
       manifest=dbt_project.manifest_path
   )
   def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource):
       yield from dbt.cli(["build"], context=context).stream()
   ```

3. В интерфейсе Dagster повторно материализуйте обе модели dbt.
4. Откройте страницу сведений о начавшемся запуске и изучите журнал.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
