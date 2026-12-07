---
title: 'Урок 5: Установка скилла dbt'
module: 'ai_driven_data_engineering'
lesson: '5'
readingMode: true
---

# Установка скилла dbt

{% reading_section mode="original" %}

Всё это можно выполнить только со скиллом `dagster-expert`: он много знает о dbt, в частности о связи dbt с Dagster. Однако скилл dbt даёт агенту более глубокий контекст о шаблонах моделей, YAML-схемах, использовании `ref()` и `source()`, командах dbt.

С обоими скиллами агент может учитывать `DbtProjectComponent` со стороны Dagster и особенности dbt, когда это необходимо. Это станет понятнее при обсуждении цепочек скиллов.

Установка аналогична для разных агентов программирования и должна быть знакома по разделу [установки скилла Dagster](/ai-driven-data-engineering/lesson-3/0-overview).

---

## Claude Code

В Claude Code добавь скиллы dbt из каталога плагинов, затем установи плагин:

```text
/plugin marketplace add dbt-labs/dbt-agent-skills
```

```text
/plugin install dbt@dbt-agent-marketplace
```

Затем перезагрузи реестр плагинов:

```text
/reload-plugins
```

После установки убедись, что плагин включён:

```text
/plugin
```

Перейди на вкладку **Installed** и проверь, что скиллы dbt включены. Должны быть видны записи вроде:

- **dbt:using-dbt-for-analytics-engineering**: включён.
- **dbt:running-dbt-commands**: включён.

---

## Codex, Cursor, Copilot

Установи с помощью команды `npx skills`:

```bash
npx skills add dbt-labs/dbt-agent-skills
```

Убедись, что скиллы dbt присутствуют в списке скиллов и включены. Как минимум должен быть доступен `dbt:using-dbt-for-analytics-engineering`.

---

## Всё готово

После установки скилл dbt автоматически активируется, когда промпт касается работы с dbt: написания моделей, обновления `schema.yml`, выполнения команд dbt. В рабочем процессе курса он загружается на основе содержания запроса, а не через slash-команду. В следующем разделе ты увидишь его активацию при создании структуры проекта dbt вместе с интеграцией Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Установим отдельный скилл dbt. Он нужен для SQL-моделей и правил dbt, тогда как Dagster Skills помогают организовать их выполнение.

**Примеры и практические шаги**

С обоими скиллами агент может учитывать `DbtProjectComponent` со стороны Dagster и особенности dbt, когда это необходимо. Это станет понятнее при обсуждении цепочек скиллов.

Установка аналогична для разных агентов программирования и должна быть знакома по разделу [установки скилла Dagster](/ai-driven-data-engineering/lesson-3/0-overview).

## Claude Code

В Claude Code добавь скиллы dbt из каталога плагинов, затем установи плагин:

```text
/plugin marketplace add dbt-labs/dbt-agent-skills
```

```text
/plugin install dbt@dbt-agent-marketplace
```

Затем перезагрузи реестр плагинов:

```text
/reload-plugins
```

После установки убедись, что плагин включён:

```text
/plugin
```

Перейди на вкладку **Installed** и проверь, что скиллы dbt включены. Должны быть видны записи вроде:

- **dbt:using-dbt-for-analytics-engineering**: включён.
- **dbt:running-dbt-commands**: включён.

## Codex, Cursor, Copilot

Установи с помощью команды `npx skills`:

```bash
npx skills add dbt-labs/dbt-agent-skills
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
