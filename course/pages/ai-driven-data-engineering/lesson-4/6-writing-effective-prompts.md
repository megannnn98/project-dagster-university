---
title: 'Урок 4: Написание эффективных промптов'
module: 'ai_driven_data_engineering'
lesson: '4'
readingMode: true
---

# Написание эффективных промптов

{% reading_section mode="original" %}

Рабочий процесс этого урока (создание ассетов, отладка ошибок, добавление автоматизации) зависит от того, насколько хорошо ты направляешь агента. Механика промптинга проста, а дисциплина сложнее.

Эти принципы применимы к разным инструментам, но примеры здесь основаны на создаваемом проекте Dagster.

## Описывай продукт данных, а не код

Сообщай агенту, что должен создавать пайплайн, а не экземпляр какого класса нужно создавать. Агент знает механику, ты задаёшь цель.

Вместо:

```text
Write a DbtProjectComponent that points at a dbt project.
```

Попробуй:

```text
Add a dbt project that models the data from the three raw assets.
Each raw table maps to a stg_ staging model.
```

Первый вариант делегирует агенту слишком много решений и рискует вернуть шаблонный код, не подходящий проекту. Второй задаёт чёткий результат, к которому следует стремиться.

## Используй правильный префикс скилла

Префикс скилла определяет, из какого контекста агент черпает информацию при генерации кода.

- `/dagster-expert` — основные понятия Dagster: ассеты, задания, расписания, ресурсы, отладка.

Использование неподходящего скилла само по себе не ломает проект, но агент работает с менее подходящим контекстом. Если отлаживаешь партиционированный ассет, используй `/dagster-expert`.

## Ограничивай задачу одним изменением за раз

Объединение нескольких изменений в одном промпте приводит к большому результату, который трудно отлаживать.

Вместо:

```text
Add a dbt project, connect it to the raw assets, and write tests for the staging models.
```

Разбей задачу на шаги:

```text
Step 1: Add a dbt project with staging models for the three raw assets.
Step 2: (after validating) Connect the dbt assets to the raw assets as upstream dependencies.
Step 3: (after validating) Add schema tests to the staging models.
```

Каждый шаг завершается выполнением `dg check defs` перед переходом к следующему. Это ограничивает масштаб возможных ошибок и упрощает их локализацию. Если после шага 2 что-то ломается, понятно, где искать причину.

## Начинай с контекста, которого нет у агента

Агент знает шаблоны Dagster. Но он не знает особенностей твоего проекта. Указывай ограничения заранее, а не исправляй результат постфактум.

```text
The raw CSV is at https://example.com/data/orders.csv.
The target table is raw_orders in DuckDB at data/staging/data.duckdb.
Use the _make_raw_asset() factory like the other raw assets in the project.
Add an asset that ingests this file.
```

Сравни это с промптом, в котором не указано соглашение о фабриках и требуется дополнительное исправление. Контекст в начале промпта надёжнее, чем корректировка в конце, особенно когда сессия растёт и более ранний контекст теряется.

## Проси план перед сложными изменениями

Для задач, затрагивающих больше двух-трёх файлов, начинай с этапа планирования до написания кода:

```text
Before implementing, draft a plan for adding Sling ingestion for the orders table.
List each file that will be created or modified.
```

Изучи план, задай вопросы, возрази, если что-то кажется неправильным. Только затем давай разрешение на реализацию. Это создаёт контрольную точку до внесения изменений и помогает обнаруживать недопонимание заранее. Подробнее о планировании поговорим в уроке 8.

{% /reading_section %}

{% reading_section mode="simple" %}

Опиши требуемый результат, ограничения и способ проверки, а не каждую строку кода. Разбивай работу на отдельные изменения и проси план для сложных задач.

**Примеры и практические шаги**

## Описывай продукт данных, а не код

Вместо:

```text
Write a DbtProjectComponent that points at a dbt project.
```

Попробуй:

```text
Add a dbt project that models the data from the three raw assets.
Each raw table maps to a stg_ staging model.
```

## Используй правильный префикс скилла

Префикс скилла определяет, из какого контекста агент черпает информацию при генерации кода.

- `/dagster-expert` — основные понятия Dagster: ассеты, задания, расписания, ресурсы, отладка.

## Ограничивай задачу одним изменением за раз

Вместо:

```text
Add a dbt project, connect it to the raw assets, and write tests for the staging models.
```

Разбей задачу на шаги:

```text
Step 1: Add a dbt project with staging models for the three raw assets.
Step 2: (after validating) Connect the dbt assets to the raw assets as upstream dependencies.
Step 3: (after validating) Add schema tests to the staging models.
```

## Начинай с контекста, которого нет у агента

Агент знает шаблоны Dagster. Но он не знает особенностей твоего проекта. Указывай ограничения заранее, а не исправляй результат постфактум.

```text
The raw CSV is at https://example.com/data/orders.csv.
The target table is raw_orders in DuckDB at data/staging/data.duckdb.
Use the _make_raw_asset() factory like the other raw assets in the project.
Add an asset that ingests this file.
```

## Проси план перед сложными изменениями

Для задач, затрагивающих больше двух-трёх файлов, начинай с этапа планирования до написания кода:

```text
Before implementing, draft a plan for adding Sling ingestion for the orders table.
List each file that will be created or modified.
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
