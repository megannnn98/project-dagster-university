---
title: "Урок 4: Улучшение процесса разработки"
module: dbt_dagster
lesson: "4"
readingMode: true
---

# Урок 4: Улучшение процесса разработки

[К оглавлению курса](/dagster-dbt)

## Содержание

- [Обзор](#1-overview)
- [Ускорение цикла разработки](#2-speeding-up-the-development-cycle)
- [Отладка неудачных запусков](#3-debugging-failed-runs)
- [Настройка выполнения](#4-customizing-your-execution)

## Обзор {% #1-overview %}

{% reading_section mode="original" %}

В прошлом уроке вы подключили проект dbt к Dagster, загрузили модели как ассеты и материализовали их через интерфейс Dagster. Надеемся, настройка прошла без затруднений.

Теперь улучшим процесс разработки: автоматизируем выполнение `dbt parse` и научимся отлаживать неудачные запуски в Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Интеграция работает, но при разработке важно быстро проверять изменения, находить ошибки и управлять командами dbt.

{% /reading_section %}

## Ускорение цикла разработки {% #2-speeding-up-the-development-cycle %}

{% reading_section mode="original" %}

До сих пор приходилось часто вручную выполнять `dbt parse`, чтобы создать манифест, и перезагружать code location. Сократим число действий с помощью представления `dbt_project`, созданного ранее.

---

### Автоматическое создание манифеста при разработке

Для вызова методов `dbt_project` не нужно помещать его в ассет. После создания объекта его можно использовать при загрузке code location. Вместо ручного запуска `dbt parse` поручим подготовку манифеста объекту `dbt_project`.

В `project.py`, после инициализации `dbt_project`, добавьте:

```python
dbt_project.prepare_if_dev()
```

В каталоге `target` проекта dbt хранятся артефакты. При локальной разработке через `dagster dev` перезагрузка кода теперь будет создавать новый манифест.

Метод `prepare_if_dev()` подготавливает проект dbt при загрузке кода в режиме разработки: устанавливает зависимости и обновляет манифест, чтобы учесть изменения. Вручную выполнять `dbt parse` больше не нужно.

Перезагрузите code location через интерфейс Dagster. Модели dbt должны по-прежнему отображаться как ассеты и быть доступны для ручной материализации.

---

### Создание манифеста для production

Этот подход подготавливает манифест при локальной разработке. В production, где проект dbt стабилен, удобно создавать манифест один раз при сборке в процессе развёртывания. Для этого в пакете `dagster_dbt` есть интерфейс командной строки (CLI).

В седьмом уроке подробно рассмотрим автоматическое создание манифеста при развёртывании с помощью CLI `dagster_dbt`.

{% /reading_section %}

{% reading_section mode="simple" %}

Манифест должен соответствовать текущему SQL-коду. В development его удобно обновлять автоматически; в production лучше подготовить его во время сборки.

**Примеры и практические шаги**

### Автоматическое создание манифеста при разработке

В `project.py`, после инициализации `dbt_project`, добавьте:

```python
dbt_project.prepare_if_dev()
```

{% /reading_section %}

## Отладка неудачных запусков {% #3-debugging-failed-runs %}

{% reading_section mode="original" %}

Инженерам данных часто приходится разбирать сбои, поэтому важно уметь отлаживать шаг выполнения dbt.

Намеренно внесём ошибку в модель dbt, увидим сбой в Dagster, найдём его причину и повторно запустим пайплайн. Отладка ассетов dbt во многом похожа на отладку dbt при самостоятельном использовании.

1. Откройте `stg_zones.sql` и добавьте столбец `zone_population` в выражение `select`:

   ```sql
   with raw_zones as (
       select *
       from {{ source('raw_taxis', 'zones') }}
   )
   select
       zone_id,
       zone as zone_name,
       borough,
       zone_name like '%Airport' as is_airport,
       zone_population -- new column
   from raw_zones
   ```

2. В интерфейсе Dagster перезагрузите code location кнопкой **Reload Definitions** или сочетанием **Option+Shift+R**.
3. Найдите в графе ассет `stg_zones`. Жёлтая метка **Code version** показывает, что Dagster обнаружил изменение SQL:

   ![Ассет stg_zones с меткой версии кода в Dagster](/images/dagster-dbt/lesson-4/stg-zones-code-version.png)

4. Выберите `stg_zones` и нажмите **Materialize**.
5. Перейдите к странице сведений о запуске.
6. Нажмите шаг `dbt_analytics`:

   ![Журнал stdout с ошибкой материализации stg_zones](/images/dagster-dbt/lesson-4/stg-zones-stdout-failure.png)

Из журнала видно, что DuckDB не может найти столбец `zone_population`: такого столбца нет в исходных данных.

Исправим ошибку:

1. Удалите `zone_population` из модели `stg_zones`.
2. Перезагрузите code location в Dagster, чтобы применить изменения.

Повторная материализация `stg_zones` теперь должна завершиться успешно.

{% /reading_section %}

{% reading_section mode="simple" %}

Если run упал, сначала найди ошибку dbt в логах. Проверь конкретную модель и SQL, затем повтори выполнение нужных ассетов, а не всего проекта.

**Примеры и практические шаги**

Намеренно внесём ошибку в модель dbt, увидим сбой в Dagster, найдём его причину и повторно запустим пайплайн. Отладка ассетов dbt во многом похожа на отладку dbt при самостоятельном использовании.

1. Откройте `stg_zones.sql` и добавьте столбец `zone_population` в выражение `select`:

   ```sql
   with raw_zones as (
       select *
       from {{ source('raw_taxis', 'zones') }}
   )
   select
       zone_id,
       zone as zone_name,
       borough,
       zone_name like '%Airport' as is_airport,
       zone_population -- new column
   from raw_zones
   ```

2. В интерфейсе Dagster перезагрузите code location кнопкой **Reload Definitions** или сочетанием **Option+Shift+R**.
3. Найдите в графе ассет `stg_zones`. Жёлтая метка **Code version** показывает, что Dagster обнаружил изменение SQL:

   ![Ассет stg_zones с меткой версии кода в Dagster](/images/dagster-dbt/lesson-4/stg-zones-code-version.png)

4. Выберите `stg_zones` и нажмите **Materialize**.
5. Перейдите к странице сведений о запуске.
6. Нажмите шаг `dbt_analytics`:

   ![Журнал stdout с ошибкой материализации stg_zones](/images/dagster-dbt/lesson-4/stg-zones-stdout-failure.png)

Исправим ошибку:

1. Удалите `zone_population` из модели `stg_zones`.
2. Перезагрузите code location в Dagster, чтобы применить изменения.

{% /reading_section %}

## Настройка выполнения {% #4-customizing-your-execution %}

{% reading_section mode="original" %}

На странице модели dbt в каталоге ассетов можно увидеть исходный код dbt. Он помогает понять запрос, но не показывает окончательный SQL после обработки шаблонов Jinja. Описание ассета формируется при _загрузке_ code location, а модель компилируется и выполняется позже, _во время запуска_.

Изменим тело определения `@dbt_assets`, чтобы получать артефакт `run_results.json` завершённого запуска и выводить скомпилированный SQL каждой модели. Это также покажет, как добавлять собственную логику выполнения.

В `defs/assets/dbt.py`:

1. Сейчас `yield from` сразу передаёт события из генератора `.stream()`. После потребления генератор исчерпан. Чтобы затем обращаться к артефактам через `.get_artifact()`, сохраним сам объект вызова `dbt.cli()` в переменной `dbt_build_invocation`:

   ```python
    dbt_build_invocation = dbt.cli(["build"], context=context)
   ```

2. Передадим события из `dbt_build_invocation.stream()` с помощью `yield from`, сохранив прежнюю передачу событий команды dbt:

   ```python
   dbt_build_invocation = dbt.cli(["build"], context=context)

   yield from dbt_build_invocation.stream()
   ```

3. Через сохранённый объект вызова получим `run_results.json` методом `get_artifact`. Этот артефакт содержит результаты отдельных узлов, сведения о времени выполнения и, для соответствующих результатов, скомпилированный SQL:

   ```python
   dbt_build_invocation = dbt.cli(["build"], context=context)

   yield from dbt_build_invocation.stream()

   run_results_json = dbt_build_invocation.get_artifact("run_results.json")
   ```

4. Переберём результаты и запишем SQL в журнал с уровнем `DEBUG`, используя логгер из `context`:

   ```python
   dbt_build_invocation = dbt.cli(["build"], context=context)

   yield from dbt_build_invocation.stream()

   run_results_json = dbt_build_invocation.get_artifact("run_results.json")
   for result in run_results_json["results"]:
       context.log.debug(result["compiled_code"])
   ```

Перезагрузите code location и запустите модели dbt. В журнале должен появиться их скомпилированный SQL. Пример предполагает наличие `compiled_code` в каждой обрабатываемой записи; если среди результатов есть другие типы узлов без этого поля, добавьте проверку перед обращением к нему.

В определении `@dbt_assets` можно выполнять и другую логику, например отправлять метаданные запусков dbt во внешние сервисы.

{% /reading_section %}

{% reading_section mode="simple" %}

Вызов dbt из функции ассета можно настраивать: команды, аргументы и параметры зависят от задачи. Не меняй выбранные модели без учёта того, что Dagster ожидает материализовать.

**Примеры и практические шаги**

В `defs/assets/dbt.py`:

1. Сейчас `yield from` сразу передаёт события из генератора `.stream()`. После потребления генератор исчерпан. Чтобы затем обращаться к артефактам через `.get_artifact()`, сохраним сам объект вызова `dbt.cli()` в переменной `dbt_build_invocation`:

   ```python
    dbt_build_invocation = dbt.cli(["build"], context=context)
   ```

2. Передадим события из `dbt_build_invocation.stream()` с помощью `yield from`, сохранив прежнюю передачу событий команды dbt:

   ```python
   dbt_build_invocation = dbt.cli(["build"], context=context)

   yield from dbt_build_invocation.stream()
   ```

3. Через сохранённый объект вызова получим `run_results.json` методом `get_artifact`. Этот артефакт содержит результаты отдельных узлов, сведения о времени выполнения и, для соответствующих результатов, скомпилированный SQL:

   ```python
   dbt_build_invocation = dbt.cli(["build"], context=context)

   yield from dbt_build_invocation.stream()

   run_results_json = dbt_build_invocation.get_artifact("run_results.json")
   ```

4. Переберём результаты и запишем SQL в журнал с уровнем `DEBUG`, используя логгер из `context`:

   ```python
   dbt_build_invocation = dbt.cli(["build"], context=context)

   yield from dbt_build_invocation.stream()

   run_results_json = dbt_build_invocation.get_artifact("run_results.json")
   for result in run_results_json["results"]:
       context.log.debug(result["compiled_code"])
   ```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
