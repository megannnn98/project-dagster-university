---
title: 'Итоговый проект'
module: 'ai_driven_data_engineering'
lesson: 'capstone'
readingMode: true
---

# Итоговый проект

{% reading_section mode="original" %}

Ты построил полноценный ELT-пайплайн с нуля: загрузку исходных данных в DuckDB, модели dbt, преобразующие их в полезные данные, экспорт результатов в S3 через Sling, проверки качества данных, ежедневное расписание и аккуратный код Python. Всё это — с помощью промптов.

Этот итоговый проект не вводит новых понятий. Это открытое приглашение продолжить работу.

Лучший способ закрепить рабочий процесс с ИИ — применить его к чему-то действительно интересному или хотя бы заставляющему задуматься. Ниже приведены идеи расширения проекта и, что важнее, способ подходить к ним, когда не знаешь, что именно попросить.

## Рабочий процесс остаётся прежним

Что бы ты ни решил создавать дальше, подход не меняется.

Опиши желаемый продукт данных или поведение. Подумай, относится ли задача к самому Dagster (используй `/dagster-expert`) или к внешнему инструменту вроде dbt (используй скилл dbt). Позволь агенту разобраться с механикой. Проверь результат в каталоге ассетов.

Единственная новая сложность — некоторые возможности, которые тебе нужны, могут иметь пока неизвестные тебе названия в Dagster. Это нормально.

## Не нужно знать название абстракции, чтобы попросить о ней

Одна из самых полезных возможностей агента со скиллами — описать желаемое обычным языком, не зная правильного термина Dagster. Скилл поможет подобрать нужную абстракцию.

Например, ты хочешь, чтобы исходные ассеты обрабатывали данные по одному месяцу, чтобы выполнить backfill за год без единого огромного задания. Возможно, ты не знаешь, что Dagster называет это **партициями**. Это не проблема. Просто опиши задачу:

```text
/dagster-expert I want each of my raw assets to process data for a specific month, so I can backfill the last 12 months one month at a time. How do I set this up?
```

Агент объяснит, что такое партиции, покажет их применение к проекту и создаст заготовки изменений. К концу разговора ты поймёшь абстракцию, изучив её в контексте собственного пайплайна, а не в отрыве от практики.

## Идеи расширения

Вот несколько направлений развития проекта. Для каждого предлагаются скилл и начальный промпт, включая примеры описания намерения без знания термина Dagster. Это отправные точки, а не обязательные предписания. Развивай разговор в подходящем направлении.

### Добавление партиций к исходным ассетам

Сейчас исходные ассеты скачивают весь набор данных при каждом запуске. Для небольших CSV это нормально, но такой подход плохо масштабируется и не позволяет выполнять backfill отдельных временных диапазонов без повторного запуска всего процесса.

Партиции позволяют независимо выполнять ассет для конкретного среза данных (день, месяц, квартал). Затем можно выполнить backfill за последний год по месяцам или запустить только партицию с новыми данными.

**Если не знаешь термина:**
```text
/dagster-expert I want my raw assets to process data for one month at a time so I can
backfill the last 12 months without running everything in one big job. How do I do this?
```

После добавления партиций открой каталог ассетов и посмотри, как представление срезов меняет отображение ассетов. Dagster учитывает партиции вышестоящих ассетов при сопоставлении зависимостей; нижестоящие ассеты при необходимости тоже нужно настроить для работы с партициями. Модели dbt и экспорт Sling также можно адаптировать к партиционированию.

### Добавление сенсора для запуска при поступлении данных

Сейчас пайплайн работает по фиксированному расписанию. Но что, если нужно автоматически запускать его при появлении нового файла в S3 или новой строки во внешней базе данных?

**Сенсоры** Dagster периодически проверяют внешнее условие и создают запросы на запуск при изменениях. Для постановки задачи не обязательно знать этот термин.

**Если не знаешь термина:**
```text
/dagster-expert Instead of running on a schedule, I want the pipeline to start automatically
whenever a new CSV file appears in an S3 bucket. What's the Dagster way to do this?
```

**Если знаешь термин:**
```text
/dagster-expert Replace the daily schedule with a sensor that watches an S3 prefix and
triggers a run when a new file appears.
```

### Подключение нового источника данных

Сейчас пайплайн получает данные по трём статическим URL CSV. Естественное расширение — добавить реальную интеграцию (базу данных, API или SaaS-инструмент) в качестве источника.

Здесь удобно использовать `/dagster-expert`, чтобы выяснить доступные варианты до принятия решения. Начни с вопроса о вариантах для своего источника:

```text
/dagster-expert I want to pull data from Postgres into DuckDB as an additional
raw asset. What's the best way to set this up with Dagster?
```

Или, если не уверен, какие инструменты подходят:

```text
/dagster-expert I want to add another data source to the pipeline. What are good
open-source options for pulling data from REST APIs with Dagster?
```

Скилл предложит варианты с сопоставлением и поможет создать заготовку подходящего компонента после выбора.

### Добавление нового назначения

Вместо S3 (или дополнительно к нему) экспортируй модель `fct_orders` в другое место: хранилище данных вроде BigQuery или Snowflake, встроенную базу BI-инструмента либо в другой файловый формат.

```text
/dagster-expert I want to export fct_orders to BigQuery instead of (or in addition to) S3.
What's the recommended way to do this with Dagster?
```

Если не уверен, какое назначение подходит твоему сценарию, опиши ограничение:

```text
/dagster-expert I need to get fct_orders into something a BI tool can query directly.
What are my options with open-source Dagster integrations?
```

### Обогащение каталога ассетов метаданными

Пайплайн работает, но каталог ассетов мог бы содержать более полную информацию. Описания, владельцы, теги и метаданные материализации делают каталог полезным для людей, не участвовавших в создании пайплайна.

```text
/dagster-expert Add descriptions and owner tags to all three raw assets and the dbt
staging models so the asset catalog is self-documenting.
```

Можно также добавить **метаданные материализации** (количество строк, размер файлов, временные метки), чтобы каждый запуск ассета записывал информацию о своём результате:

```text
/dagster-expert Update the raw assets to emit row counts as materialization metadata
after each run.
```

### Расширение проекта dbt

В текущем проекте dbt есть staging-модели и одна таблица фактов. Естественный следующий шаг — добавление аналитических моделей (агрегаций, медленно изменяющихся измерений или таблиц витрин данных для конкретных сценариев).

```text
/dagster-expert Add a dbt model called monthly_revenue that aggregates fct_orders
by month and customer, and expose it as a Dagster asset dependent on fct_orders.
```

Это также хорошая возможность добавить дополнительные тесты dbt: не только `not_null`, но и проверки ссылочной целостности, допустимых значений или пользовательские тесты бизнес-правил.

### Попробуй разработку через тестирование с агентом

Приведённые выше идеи начинаются с функциональности: сначала определяется желаемый результат, затем он реализуется. Разработка через тестирование (TDD) меняет порядок: сначала пишется падающий тест, затем агент получает задачу сделать его проходящим. Тест одновременно является спецификацией и условием завершения.

В Dagster это естественно сочетается с тестами ассетов на pytest и проверками ассетов:

**Шаг 1: напиши тест:**
```python
# tests/test_raw_assets.py
def test_raw_payments_has_rows(duckdb_resource):
    """raw_payments asset should load at least one row from the source CSV."""
    conn = duckdb_resource.get_connection()
    result = conn.execute("SELECT COUNT(*) FROM raw_payments").fetchone()
    assert result[0] > 0
```

**Шаг 2: попроси агента реализовать код, пока тест не пройдёт:**
```text
/dagster-expert Implement the raw_payments asset so this test passes:

[paste test]

The CSV is at [URL]. Use the _make_raw_asset() factory like the other raw assets.
Verify by running: uv run pytest tests/test_raw_assets.py::test_raw_payments_has_rows -x
```

Тест служит спецификацией и средством проверки. У агента есть конкретная цель: не «выглядит ли это разумно?», а «проходит ли это конкретное утверждение?». Это также сочетается с шаблоном автор/ревьюер из урока 8: напиши тест в сессии A, реализуй код в сессии B.

## Получение помощи

Если возникнут трудности или вопросы, можно:

- Присоединиться к сообществу [Dagster Slack](https://dagster.io/community) и задать вопрос в канале `#ask-community`.
- Найти решения и шаблоны в [обсуждениях GitHub](https://github.com/dagster-io/dagster/discussions).
- Обратиться к [документации Dagster](https://docs.dagster.io/).

---

## Поделись своей работой!

Нам интересно увидеть, что ты создашь! Когда закончишь, можешь:

- Добавить проект в публичный репозиторий GitHub.
- Отметить нас в соцсетях, например Twitter/X или LinkedIn! На обеих платформах мы — `@dagster`.
- Присоединиться к сообществу Dagster Slack и поделиться работой в канале `#community-showcase`.

{% /reading_section %}

{% reading_section mode="simple" %}

Построй завершённый пайплайн с помощью агента. Проверь реальное выполнение, качество данных, зависимости и возможность повторного запуска.

**Примеры и практические шаги**

## Не нужно знать название абстракции, чтобы попросить о ней

Например, ты хочешь, чтобы исходные ассеты обрабатывали данные по одному месяцу, чтобы выполнить backfill за год без единого огромного задания. Возможно, ты не знаешь, что Dagster называет это **партициями**. Это не проблема. Просто опиши задачу:

```text
/dagster-expert I want each of my raw assets to process data for a specific month, so I can backfill the last 12 months one month at a time. How do I set this up?
```

### Добавление партиций к исходным ассетам

Партиции позволяют независимо выполнять ассет для конкретного среза данных (день, месяц, квартал). Затем можно выполнить backfill за последний год по месяцам или запустить только партицию с новыми данными.

**Если не знаешь термина:**
```text
/dagster-expert I want my raw assets to process data for one month at a time so I can
backfill the last 12 months without running everything in one big job. How do I do this?
```

После добавления партиций открой каталог ассетов и посмотри, как представление срезов меняет отображение ассетов. Dagster учитывает партиции вышестоящих ассетов при сопоставлении зависимостей; нижестоящие ассеты при необходимости тоже нужно настроить для работы с партициями. Модели dbt и экспорт Sling также можно адаптировать к партиционированию.

### Добавление сенсора для запуска при поступлении данных

**Сенсоры** Dagster периодически проверяют внешнее условие и создают запросы на запуск при изменениях. Для постановки задачи не обязательно знать этот термин.

**Если не знаешь термина:**
```text
/dagster-expert Instead of running on a schedule, I want the pipeline to start automatically
whenever a new CSV file appears in an S3 bucket. What's the Dagster way to do this?
```

**Если знаешь термин:**
```text
/dagster-expert Replace the daily schedule with a sensor that watches an S3 prefix and
triggers a run when a new file appears.
```

### Подключение нового источника данных

Здесь удобно использовать `/dagster-expert`, чтобы выяснить доступные варианты до принятия решения. Начни с вопроса о вариантах для своего источника:

```text
/dagster-expert I want to pull data from Postgres into DuckDB as an additional
raw asset. What's the best way to set this up with Dagster?
```

Или, если не уверен, какие инструменты подходят:

```text
/dagster-expert I want to add another data source to the pipeline. What are good
open-source options for pulling data from REST APIs with Dagster?
```

### Добавление нового назначения

Вместо S3 (или дополнительно к нему) экспортируй модель `fct_orders` в другое место: хранилище данных вроде BigQuery или Snowflake, встроенную базу BI-инструмента либо в другой файловый формат.

```text
/dagster-expert I want to export fct_orders to BigQuery instead of (or in addition to) S3.
What's the recommended way to do this with Dagster?
```

Если не уверен, какое назначение подходит твоему сценарию, опиши ограничение:

```text
/dagster-expert I need to get fct_orders into something a BI tool can query directly.
What are my options with open-source Dagster integrations?
```

### Обогащение каталога ассетов метаданными

Пайплайн работает, но каталог ассетов мог бы содержать более полную информацию. Описания, владельцы, теги и метаданные материализации делают каталог полезным для людей, не участвовавших в создании пайплайна.

```text
/dagster-expert Add descriptions and owner tags to all three raw assets and the dbt
staging models so the asset catalog is self-documenting.
```

Можно также добавить **метаданные материализации** (количество строк, размер файлов, временные метки), чтобы каждый запуск ассета записывал информацию о своём результате:

```text
/dagster-expert Update the raw assets to emit row counts as materialization metadata
after each run.
```

### Расширение проекта dbt

В текущем проекте dbt есть staging-модели и одна таблица фактов. Естественный следующий шаг — добавление аналитических моделей (агрегаций, медленно изменяющихся измерений или таблиц витрин данных для конкретных сценариев).

```text
/dagster-expert Add a dbt model called monthly_revenue that aggregates fct_orders
by month and customer, and expose it as a Dagster asset dependent on fct_orders.
```

Это также хорошая возможность добавить дополнительные тесты dbt: не только `not_null`, но и проверки ссылочной целостности, допустимых значений или пользовательские тесты бизнес-правил.

### Попробуй разработку через тестирование с агентом

В Dagster это естественно сочетается с тестами ассетов на pytest и проверками ассетов:

**Шаг 1: напиши тест:**
```python
# tests/test_raw_assets.py
def test_raw_payments_has_rows(duckdb_resource):
    """raw_payments asset should load at least one row from the source CSV."""
    conn = duckdb_resource.get_connection()
    result = conn.execute("SELECT COUNT(*) FROM raw_payments").fetchone()
    assert result[0] > 0
```

**Шаг 2: попроси агента реализовать код, пока тест не пройдёт:**
```text
/dagster-expert Implement the raw_payments asset so this test passes:

[paste test]

The CSV is at [URL]. Use the _make_raw_asset() factory like the other raw assets.
Verify by running: uv run pytest tests/test_raw_assets.py::test_raw_payments_has_rows -x
```

## Получение помощи

Если возникнут трудности или вопросы, можно:

- Присоединиться к сообществу [Dagster Slack](https://dagster.io/community) и задать вопрос в канале `#ask-community`.
- Найти решения и шаблоны в [обсуждениях GitHub](https://github.com/dagster-io/dagster/discussions).
- Обратиться к [документации Dagster](https://docs.dagster.io/).

## Поделись своей работой!

Нам интересно увидеть, что ты создашь! Когда закончишь, можешь:

- Добавить проект в публичный репозиторий GitHub.
- Отметить нас в соцсетях, например Twitter/X или LinkedIn! На обеих платформах мы — `@dagster`.
- Присоединиться к сообществу Dagster Slack и поделиться работой в канале `#community-showcase`.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
