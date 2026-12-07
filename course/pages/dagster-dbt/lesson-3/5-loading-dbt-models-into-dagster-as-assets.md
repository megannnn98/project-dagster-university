---
title: "Урок 3: Загрузка моделей dbt в Dagster как ассетов"
module: 'dagster_dbt'
lesson: '3'
readingMode: true
---

# Загрузка моделей dbt в Dagster как ассетов

{% reading_section mode="original" %}

Теперь посмотрим на модели dbt в графе ассетов Dagster.

---

## Превращение моделей dbt в ассеты с помощью @dbt_assets

Главную роль играет декоратор `@dbt_assets`. Он описывает проект dbt для Dagster, сообщая, какие модели существуют. В теле декорированной функции вы задаёте, как Dagster должен запускать эти модели.

Для многих проектов достаточно одной функции с `@dbt_assets`, управляющей всем проектом dbt. Несколько определений могут понадобиться, если:

- У вас несколько проектов dbt.
- Нужно исключить определённые модели dbt.
- Для разных групп моделей нужны разные команды, например `dbt build` для большинства и `dbt run --no-version-check` для остальных.
- После выполнения некоторых моделей нужно выполнить дополнительные действия, например отправить уведомление.
- Разным группам моделей нужны разные настройки, например партиционирование только для части моделей.

Пока создадим одно определение с `@dbt_assets`. В одном из следующих уроков нам понадобится второе.

---

## Аргументы декоратора и параметры функции

Настройки определения `@dbt_assets` задаются в двух местах.

**Аргументы декоратора** (`manifest`, `select`, `exclude`, `partitions_def`, `dagster_dbt_translator`) — статические настройки. Dagster читает их при загрузке, до начала запуска, и строит граф ассетов. Они определяют, _какие ассеты существуют_ и _как они связаны_.

**Параметры функции** (`context: dg.AssetExecutionContext`, `dbt: DbtCliResource`) передаются при выполнении. `context` содержит данные конкретного запуска: ключ активной партиции, идентификатор запуска и логгер. Ресурс `dbt` непосредственно вызывает команды dbt.

Если настройка нужна Dagster до начала запуска, ей место в аргументах декоратора. Если она имеет смысл только во время выполнения — в параметрах функции.

Сама команда (`dbt run`, `dbt build` и другие) задаётся в теле функции. Одна функция с `@dbt_assets` выполняет общую команду для своей группы моделей. Чтобы запускать разные команды для разных групп, создайте несколько определений с `@dbt_assets`, разделив модели через `select` и `exclude`. Этот подход показан в шестом уроке.

---

## Загрузка моделей как ассетов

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

## Превращение моделей dbt в ассеты с помощью @dbt_assets

Для многих проектов достаточно одной функции с `@dbt_assets`, управляющей всем проектом dbt. Несколько определений могут понадобиться, если:

- У вас несколько проектов dbt.
- Нужно исключить определённые модели dbt.
- Для разных групп моделей нужны разные команды, например `dbt build` для большинства и `dbt run --no-version-check` для остальных.
- После выполнения некоторых моделей нужно выполнить дополнительные действия, например отправить уведомление.
- Разным группам моделей нужны разные настройки, например партиционирование только для части моделей.

## Загрузка моделей как ассетов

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

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
