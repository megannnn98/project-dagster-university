---
title: "Урок 3: Просмотр моделей dbt в интерфейсе Dagster"
module: 'dagster_dbt'
lesson: '3'
readingMode: true
---

# Просмотр моделей dbt в интерфейсе Dagster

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

## Запуск моделей dbt через Dagster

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

### Команды dbt

![Команда dbt, выделенная в журнале запуска Dagster](/images/dagster-dbt/lesson-3/dbt-logs-dbt-command.png)

Запись показывает исполняемую команду. В данном случае это `dbt run`, заданная в ассете `dbt_analytics`.

{% callout %}

> 💡 **Что означает `--select fqn:*`?** Dagster стремится выполнить dbt за минимальное число вызовов. `fqn` — [метод выбора узлов dbt](https://docs.getdbt.com/reference/node-selection/methods#the-fqn-method), использующий полные имена узлов из `manifest.json`. Символ `*` означает выбор всех моделей dbt.
> {% /callout %}

### События материализации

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

## Запуск моделей dbt через Dagster

После знакомства с представлением моделей dbt в Dagster материализуем их:

1. Выберите ассет `stg_zones`.
2. Удерживая **Command** (или **Control** в Windows/Linux), нажмите ассет `stg_trips`.
3. Нажмите **Materialize selected** в правой верхней части графа.
4. Перейдите к запуску через уведомление сверху страницы или хеш в правом нижнем углу узла ассета dbt.
5. Под идентификатором запуска (в примере `35b467ce`) переключите представление с **временной шкалы (секундомер)** на **плоское представление (блоки)**.

Страница запуска должна выглядеть примерно так:

![Страница сведений о запуске в Dagster](/images/dagster-dbt/lesson-3/dbt-run-details-page.png)

### Команды dbt

![Команда dbt, выделенная в журнале запуска Dagster](/images/dagster-dbt/lesson-3/dbt-logs-dbt-command.png)

Запись показывает исполняемую команду. В данном случае это `dbt run`, заданная в ассете `dbt_analytics`.

{% callout %}

> 💡 **Что означает `--select fqn:*`?** Dagster стремится выполнить dbt за минимальное число вызовов. `fqn` — [метод выбора узлов dbt](https://docs.getdbt.com/reference/node-selection/methods#the-fqn-method), использующий полные имена узлов из `manifest.json`. Символ `*` означает выбор всех моделей dbt.
> {% /callout %}

### События материализации

![События материализации ассетов dbt в журнале Dagster](/images/dagster-dbt/lesson-3/dbt-logs-materialization-events.png)

Эти события показывают, что `stg_zones` и `stg_trips` успешно материализованы при выполнении dbt.

Попробуйте запустить только одну модель. Dagster динамически сформирует аргумент `--select` в соответствии с выбранными ассетами.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
