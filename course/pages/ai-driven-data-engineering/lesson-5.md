---
title: "Урок 5: Интеграции, компоненты и ИИ"
module: ai_driven_data_engineering
lesson: "5"
readingMode: true
---

# Урок 5: Интеграции, компоненты и ИИ

[К оглавлению курса](/ai-driven-data-engineering)

## Содержание

- [Обзор](#0-overview)
- [Агенты и компоненты](#1-agents-and-components)
- [Установка скилла dbt](#2-install-dbt-skill)
- [Добавление dbt](#3-adding-dbt)
- [Изменение проекта](#4-modifying-our-project)
- [Дополнительные компоненты](#5-additional-components)
- [Цепочки скиллов](#6-when-to-use-each-skill)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

В предыдущем уроке ты создал основу: три исходных ассета, загружающих данные в DuckDB, и аккуратную структуру проекта, проверенную через `dg`. Теперь будем развивать эту основу. В этом уроке добавим слои преобразования и экспорта (модели dbt, преобразующие исходные данные, и компонент Sling, отправляющий результаты в S3), завершив сквозной ELT-пайплайн из обзора проекта.

Попутно ты увидишь сочетание двух важных шаблонов. Первый — как компоненты Dagster упрощают интеграции для агентов: вместо самостоятельного выяснения, как подключить dbt или Sling к проекту, агент создаёт заготовку компонента с предопределённой структурой и заполняет конкретные параметры. Результат — меньше неоднозначности и неожиданностей. Второй — цепочки скиллов (skill chaining): переключение между `dagster-expert` и скиллом dbt по мере изменения характера задачи. Понимание того, какой скилл выбрать и когда переключаться, — одна из самых полезных привычек при разработке Dagster с ИИ.

{% /reading_section %}

{% reading_section mode="simple" %}

Подключим dbt и Sling к существующему проекту. Для типовых интеграций будем использовать готовые компоненты вместо самописного кода.

{% /reading_section %}

## Агенты и компоненты {% #1-agents-and-components %}

{% reading_section mode="original" %}

Dagster — оркестратор, рассчитанный на взаимодействие со множеством сервисов и инструментов. Интеграции — важнейшая часть этой работы. При этом чем больше свободы предоставляется агенту, тем выше вероятность непоследовательной структуры и одноразового кода. Компоненты позволяют сохранять интеграции предсказуемыми и удобными для агентов.

### Интеграции как основная часть Dagster

Dagster не заменяет твои инструменты обработки данных, а оркестрирует их. Обычно подключаются:

- **Преобразования:** например, dbt, Pandas, SQL.
- **Хранение и перенос:** например, S3, DuckDB, озёра данных, инструменты репликации вроде Sling.
- **Качество и валидация:** например, Great Expectations, тесты dbt.

Поэтому интеграции (библиотеки и шаблоны, представляющие эти инструменты в Dagster) играют центральную роль. Экосистема [Dagster Integrations](https://docs.dagster.io/integrations) охватывает более 82 интеграций; скилл `dagster-expert` предоставляет агенту контекст для их выбора, настройки и использования.

### Что такое компоненты?

[Компоненты](https://docs.dagster.io/guides/build/components) предоставляют предопределённые структуры для распространённых интеграций. Они позволяют единообразно представить сторонние сервисы (например, проект dbt или задание репликации Sling) в Dagster: стандартные расположения файлов, структуры конфигурации и объекты Dagster (ассеты, ресурсы, задания).

Хороший пример применения компонентов — [dbt](https://www.getdbt.com/). Это одна из самых распространённых интеграций Dagster, поэтому мы упрощаем её с помощью специального компонента dbt ([`DbtProjectComponent`](https://docs.dagster.io/integrations/libraries/dbt)). Пользователь просто указывает проект dbt и профили, а компонент превращает модели dbt (и, при необходимости, тесты) в ассеты Dagster и связанные проверки с правильными зависимостями и метаданными.

Это очень полезно, но требует некоторого понимания компонента или скилла, предоставляющего такое понимание.

### Почему компоненты хорошо работают с агентами

Как и `dg`, компоненты сокращают область взаимодействия агента при генерации кода. Вместо самостоятельного выяснения:

- Где разместить конфигурацию dbt.
- Как связать модели dbt с ассетами Dagster.
- Как добавить репликацию (например, DuckDB → S3) и где хранить её конфигурацию.

Агент может создать заготовку компонента через `dg`, а затем заполнить параметры конкретной интеграции (модели dbt, YAML Sling и т. д.). Это означает:

- **Меньше неоднозначности:** структура и шаблоны фиксированы, агент следует им.
- **Лучшие практики по умолчанию:** компоненты отражают рекомендуемые способы использования интеграций с Dagster.
- **Удобство итераций:** можно чередовать команды `dg`, `dbt` и Sling, позволяя агенту предлагать дальнейшие шаги при наличии ясных критериев хорошего результата.

![Промпт с компонентом](/images/ai-driven-data-engineering/lesson-5/prompt-component.png)

{% /reading_section %}

{% reading_section mode="simple" %}

Компонент описывает повторяемую механику интеграции и принимает параметры. Агенту проще заполнить проверяемую схему конфигурации, чем писать интеграцию с нуля.

**Примеры и практические шаги**

### Интеграции как основная часть Dagster

Dagster не заменяет твои инструменты обработки данных, а оркестрирует их. Обычно подключаются:

- **Преобразования:** например, dbt, Pandas, SQL.
- **Хранение и перенос:** например, S3, DuckDB, озёра данных, инструменты репликации вроде Sling.
- **Качество и валидация:** например, Great Expectations, тесты dbt.

Поэтому интеграции (библиотеки и шаблоны, представляющие эти инструменты в Dagster) играют центральную роль. Экосистема [Dagster Integrations](https://docs.dagster.io/integrations) охватывает более 82 интеграций; скилл `dagster-expert` предоставляет агенту контекст для их выбора, настройки и использования.

### Что такое компоненты?

[Компоненты](https://docs.dagster.io/guides/build/components) предоставляют предопределённые структуры для распространённых интеграций. Они позволяют единообразно представить сторонние сервисы (например, проект dbt или задание репликации Sling) в Dagster: стандартные расположения файлов, структуры конфигурации и объекты Dagster (ассеты, ресурсы, задания).

Хороший пример применения компонентов — [dbt](https://www.getdbt.com/). Это одна из самых распространённых интеграций Dagster, поэтому мы упрощаем её с помощью специального компонента dbt ([`DbtProjectComponent`](https://docs.dagster.io/integrations/libraries/dbt)). Пользователь просто указывает проект dbt и профили, а компонент превращает модели dbt (и, при необходимости, тесты) в ассеты Dagster и связанные проверки с правильными зависимостями и метаданными.

Это очень полезно, но требует некоторого понимания компонента или скилла, предоставляющего такое понимание.

### Почему компоненты хорошо работают с агентами

Как и `dg`, компоненты сокращают область взаимодействия агента при генерации кода. Вместо самостоятельного выяснения:

- Где разместить конфигурацию dbt.
- Как связать модели dbt с ассетами Dagster.
- Как добавить репликацию (например, DuckDB → S3) и где хранить её конфигурацию.

Агент может создать заготовку компонента через `dg`, а затем заполнить параметры конкретной интеграции (модели dbt, YAML Sling и т. д.). Это означает:

- **Меньше неоднозначности:** структура и шаблоны фиксированы, агент следует им.
- **Лучшие практики по умолчанию:** компоненты отражают рекомендуемые способы использования интеграций с Dagster.
- **Удобство итераций:** можно чередовать команды `dg`, `dbt` и Sling, позволяя агенту предлагать дальнейшие шаги при наличии ясных критериев хорошего результата.

![Промпт с компонентом](/images/ai-driven-data-engineering/lesson-5/prompt-component.png)

{% /reading_section %}

## Установка скилла dbt {% #2-install-dbt-skill %}

{% reading_section mode="original" %}

Всё это можно выполнить только со скиллом `dagster-expert`: он много знает о dbt, в частности о связи dbt с Dagster. Однако скилл dbt даёт агенту более глубокий контекст о шаблонах моделей, YAML-схемах, использовании `ref()` и `source()`, командах dbt.

С обоими скиллами агент может учитывать `DbtProjectComponent` со стороны Dagster и особенности dbt, когда это необходимо. Это станет понятнее при обсуждении цепочек скиллов.

Установка аналогична для разных агентов программирования и должна быть знакома по разделу [установки скилла Dagster](/ai-driven-data-engineering/lesson-3/0-overview).

---

### Claude Code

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

### Codex, Cursor, Copilot

Установи с помощью команды `npx skills`:

```bash
npx skills add dbt-labs/dbt-agent-skills
```

Убедись, что скиллы dbt присутствуют в списке скиллов и включены. Как минимум должен быть доступен `dbt:using-dbt-for-analytics-engineering`.

---

### Всё готово

После установки скилл dbt автоматически активируется, когда промпт касается работы с dbt: написания моделей, обновления `schema.yml`, выполнения команд dbt. В рабочем процессе курса он загружается на основе содержания запроса, а не через slash-команду. В следующем разделе ты увидишь его активацию при создании структуры проекта dbt вместе с интеграцией Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Установим отдельный скилл dbt. Он нужен для SQL-моделей и правил dbt, тогда как Dagster Skills помогают организовать их выполнение.

**Примеры и практические шаги**

С обоими скиллами агент может учитывать `DbtProjectComponent` со стороны Dagster и особенности dbt, когда это необходимо. Это станет понятнее при обсуждении цепочек скиллов.

Установка аналогична для разных агентов программирования и должна быть знакома по разделу [установки скилла Dagster](/ai-driven-data-engineering/lesson-3/0-overview).

### Claude Code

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

### Codex, Cursor, Copilot

Установи с помощью команды `npx skills`:

```bash
npx skills add dbt-labs/dbt-agent-skills
```

{% /reading_section %}

## Добавление dbt {% #3-adding-dbt %}

{% reading_section mode="original" %}

Исходные ассеты работают: три таблицы DuckDB с загруженными данными `customer`, `order` и `payment` готовы. Это хорошая основа, но пока она никому не приносит пользы. Прежде чем аналитики смогут работать с исходными данными, их нужно очистить, стандартизировать и объединить. Для этого нужен слой преобразования, и dbt хорошо подходит для этой задачи.

Чаще всего в Dagster интегрируют *существующий* проект dbt. У команды уже есть модели, которые нужно подключить к слою оркестрации. Здесь мы создаём весь проект dbt с нуля одновременно с интеграцией Dagster. Это полезная демонстрация: с помощью одного промпта агент создаёт структуру обеих сторон интеграции, сразу правильно связывая их.

### Скилл dbt в этом уроке

До сих пор ты использовал `/dagster-expert` для всего: структуры проекта, ассетов, ресурсов и работы с `dg`. Это подходящий скилл для основных абстракций Dagster. Но при добавлении dbt возникают специфические вопросы: как должны выглядеть модели, какую структуру проекта ожидает `DbtProjectComponent`, как `dbt parse` подтверждает корректность проекта?

Скилл dbt предоставляет глубокий контекст о `DbtProjectComponent`, шаблонах моделей dbt и структуре `dbt_project.yml`. В отличие от `dagster-expert`, в этом рабочем процессе скилл dbt активируется автоматически, когда промпт явно относится к dbt. Это первый пример цепочки скиллов в данном уроке: агент переключается между ними на естественной границе между структурой Dagster и проектом dbt.

### Промпт

Задай агенту чёткую цель в терминах продуктов данных: какие модели нужны, в каком формате и с какими зависимостями:

```text {% obfuscated="true" %}
/dagster-expert Add a dbt project that models the data from the three raw data assets. Each raw asset should map to a corresponding dbt model in the traditional stg_ format, and the dbt models should be dependent on the raw assets.
```

Обрати внимание, что мы используем скилл `dagster-expert`. Можно было бы сначала создать проект с помощью скиллов dbt, а затем использовать `dagster-expert` для интеграции в проект, но мы выполним оба шага вместе.

Промпт описывает требуемый граф ассетов, а не код: staging-модели для каждой исходной таблицы с явно указанными зависимостями. Агент сам определяет механику реализации.

### Что делает агент

Рабочий процесс интеграции dbt очень похож на первый процесс определения ассетов.

1. Зависимости: скилл направляет агента к `DbtProjectComponent` вместо самостоятельной реализации интеграции dbt на Python. Поэтому агент знает, что понадобится библиотека `dagster-dbt`.

В версии зависимостей, используемой в исходном уроке, `dagster-dbt` не поддерживает Python 3.14. Если проект создан с Python 3.14 (это распространено при использовании Homebrew для системного Python), зафиксируй версию Python перед установкой:

```bash
uv python pin 3.13
uv sync
```

Затем установи зависимость:

```bash
uv add dagster-dbt
```

2. Создание заготовок и бизнес-логика: агент создаёт заготовку компонента через `dg`, формируя ожидаемую структуру, чтобы Dagster мог загружать проект dbt и превращать модели в ассеты:

```bash
dg scaffold defs dagster_dbt.DbtProjectComponent jaffle_shop --project-path dbt_project
```

После создания компонента агент формирует сам проект dbt: `stg_customers`, `stg_orders` и `stg_payments` в традиционном staging-формате, каждая модель читает соответствующую исходную таблицу DuckDB.

3. Валидация: на протяжении процесса агент чередует команды CLI `dg` и `dbt`, проверяя структуру на каждом шаге, а не только в конце:

```bash
dbt parse --project-dir dbt_project --profiles-dir dbt_project
```

Успешное выполнение `dbt parse` подтверждает, что проект разбирается и Dagster может использовать полученный манифест для загрузки моделей как ассетов. Это не заменяет выполнение SQL-моделей.

```bash
dg check defs
```

### Что видно в интерфейсе

Открой каталог ассетов (можно попросить агента или выполнить `dg dev` из проекта Dagster). Теперь должно быть шесть ассетов: три исходных слева (`raw_customers`, `raw_orders`, `raw_payments`) и три staging-модели dbt справа (`stg_customers`, `stg_orders`, `stg_payments`).

![Граф с исходными ассетами и моделями dbt](/images/ai-driven-data-engineering/lesson-5/project-dbt.png)

Каждая стрелка представляет зависимость: staging-модель должна получать данные после загрузки соответствующего исходного ассета. Это происхождение данных, описанное в промпте и теперь видимое на графе. Новый участник команды сразу поймёт структуру пайплайна, просто посмотрев на граф, без чтения кода.

Остаётся немного навести порядок: ассеты dbt и исходные ассеты находятся в одном неподписанном пространстве каталога, а зависимости между ними можно сделать более явными. Это тема следующего раздела.

### Если что-то пойдёт не так

Перед продолжением можно использовать скилл `dagster-expert` для отладки:

```bash {% obfuscated="true" %}
> /dagster-expert Help me debug my failed materialization. Share the error and logs, then fix the issue.
```

Агент может изучить журналы, Definitions и конфигурацию ресурсов, чтобы исправить проблемы путей, зависимостей или профилей dbt. Такая передача задачи (скилл dbt для настройки, expert для отладки) сама по себе является примером цепочки скиллов и предваряет шаблон, используемый в оставшейся части урока.

{% /reading_section %}

{% reading_section mode="simple" %}

Попроси агента добавить проект dbt и связать его с Dagster. После генерации проверь, что SQL-модели появились в графе и материализуются.

**Примеры и практические шаги**

### Промпт

Задай агенту чёткую цель в терминах продуктов данных: какие модели нужны, в каком формате и с какими зависимостями:

```text {% obfuscated="true" %}
/dagster-expert Add a dbt project that models the data from the three raw data assets. Each raw asset should map to a corresponding dbt model in the traditional stg_ format, and the dbt models should be dependent on the raw assets.
```

Обрати внимание, что мы используем скилл `dagster-expert`. Можно было бы сначала создать проект с помощью скиллов dbt, а затем использовать `dagster-expert` для интеграции в проект, но мы выполним оба шага вместе.

### Что делает агент

Рабочий процесс интеграции dbt очень похож на первый процесс определения ассетов.

1. Зависимости: скилл направляет агента к `DbtProjectComponent` вместо самостоятельной реализации интеграции dbt на Python. Поэтому агент знает, что понадобится библиотека `dagster-dbt`.

В версии зависимостей, используемой в исходном уроке, `dagster-dbt` не поддерживает Python 3.14. Если проект создан с Python 3.14 (это распространено при использовании Homebrew для системного Python), зафиксируй версию Python перед установкой:

```bash
uv python pin 3.13
uv sync
```

Затем установи зависимость:

```bash
uv add dagster-dbt
```

2. Создание заготовок и бизнес-логика: агент создаёт заготовку компонента через `dg`, формируя ожидаемую структуру, чтобы Dagster мог загружать проект dbt и превращать модели в ассеты:

```bash
dg scaffold defs dagster_dbt.DbtProjectComponent jaffle_shop --project-path dbt_project
```

После создания компонента агент формирует сам проект dbt: `stg_customers`, `stg_orders` и `stg_payments` в традиционном staging-формате, каждая модель читает соответствующую исходную таблицу DuckDB.

3. Валидация: на протяжении процесса агент чередует команды CLI `dg` и `dbt`, проверяя структуру на каждом шаге, а не только в конце:

```bash
dbt parse --project-dir dbt_project --profiles-dir dbt_project
```

Успешное выполнение `dbt parse` подтверждает, что проект разбирается и Dagster может использовать полученный манифест для загрузки моделей как ассетов. Это не заменяет выполнение SQL-моделей.

```bash
dg check defs
```

### Что видно в интерфейсе

Открой каталог ассетов (можно попросить агента или выполнить `dg dev` из проекта Dagster). Теперь должно быть шесть ассетов: три исходных слева (`raw_customers`, `raw_orders`, `raw_payments`) и три staging-модели dbt справа (`stg_customers`, `stg_orders`, `stg_payments`).

![Граф с исходными ассетами и моделями dbt](/images/ai-driven-data-engineering/lesson-5/project-dbt.png)

### Если что-то пойдёт не так

Перед продолжением можно использовать скилл `dagster-expert` для отладки:

```bash {% obfuscated="true" %}
> /dagster-expert Help me debug my failed materialization. Share the error and logs, then fix the issue.
```

{% /reading_section %}

## Изменение проекта {% #4-modifying-our-project %}

{% reading_section mode="original" %}

Компонент и модели dbt готовы, но проект ещё не совсем правильный. Ассеты dbt не связаны с исходными ассетами на графе, не объединены в группу, и у нас нет проверок качества данных. Каждая из этих задач — отдельный следующий промпт. Это хорошая возможность попрактиковаться в цепочках скиллов: часть задач относится к связям Dagster, а одна специфична для dbt.

### Связывание ассетов dbt с исходными ассетами

Самое важное исправление — настройка зависимости: модели dbt должны материализоваться после выполнения исходных ассетов. Без этой связи Dagster не знает требуемый порядок выполнения. Попроси скилл создать связь:

```text {% obfuscated="true" %}
/dagster-expert Connect the dbt assets to the raw assets.
```

Агент обновляет граф так, чтобы staging-модели dbt зависели от соответствующих исходных ассетов. После изменения Dagster знает правильный порядок при совместной материализации `raw_customers` и `stg_customers`. Автоматический запуск устаревших вышестоящих ассетов дополнительно зависит от настройки автоматизации и выборки ассетов. Так работает происхождение данных.

### Задание группы ассетов dbt

При наличии нескольких слоёв ассетов в каталоге (исходные таблицы, staging-модели, таблица фактов, впоследствии экспорт S3) организация имеет значение. Помещение ассетов dbt в группу `transformation` упрощает чтение графа и навигацию по каталогу:

```text {% obfuscated="true" %}
/dagster-expert The dbt assets should have a group name of "transformation".
```

Агент обновляет конфигурацию компонента. При YAML-конфигурации это обычно означает добавление блока `translation`, задающего имя группы всех ассетов, создаваемых компонентом:

```yaml
attributes:
  project: '{{ context.project_root }}/dbt_project'
  translation:
    group_name: transformation
```

После применения все ассеты dbt появляются в группе **transformation** интерфейса Dagster, визуально отделённой от слоя исходной загрузки.

![Граф с ассетами dbt в группе transformation](/images/ai-driven-data-engineering/lesson-5/project-dbt-translator.png)

### Расширение проекта dbt

Когда проект dbt успешно настроен в Dagster, можно работать непосредственно с ним. Изменения проекта dbt будут отражаться в Dagster при обновлении Definitions.

Скилл dbt автоматически активируется, если промпт явно относится к работе с dbt: SQL моделей, `schema.yml`, тестам dbt. Поэтому не нужен префикс slash-команды. Просто опиши, что хочешь получить.

Добавим ещё одну модель, использующую данные staging-моделей.

```text {% obfuscated="true" %}
Add a new dbt model called fct_orders that uses the data from the staging models.
```

Это добавит модель в проект dbt, которая отобразится при перезагрузке каталога Dagster (`dg dev`).

Далее можно добавить проверки качества данных, например тесты `not_null` и `unique` для столбцов идентификаторов моделей dbt. Они требуют немного усилий и обнаруживают широкий класс реальных проблем:

```text {% obfuscated="true" %}
Add dbt tests to the schema.yml to ensure that there are not NULLs for the id columns.
```

Агент добавляет подходящие тесты dbt к моделям. Поскольку компонент dbt настроен на представление тестов как [проверок ассетов](https://docs.dagster.io/guides/test/asset-checks) Dagster, эти тесты выполняются в рамках графа ассетов и появляются в интерфейсе рядом с проверяемыми ассетами. Ты получаешь одновременно семантику dbt, наблюдаемость и отслеживание зависимостей Dagster.

Если что-то выглядит неправильно, попроси агента исправить это.

{% /reading_section %}

{% reading_section mode="simple" %}

Свяжем источники dbt с Python-ассетами, организуем группы и добавим модели. Граф должен показывать настоящие зависимости данных, а не две отдельные системы.

**Примеры и практические шаги**

### Связывание ассетов dbt с исходными ассетами

Самое важное исправление — настройка зависимости: модели dbt должны материализоваться после выполнения исходных ассетов. Без этой связи Dagster не знает требуемый порядок выполнения. Попроси скилл создать связь:

```text {% obfuscated="true" %}
/dagster-expert Connect the dbt assets to the raw assets.
```

### Задание группы ассетов dbt

При наличии нескольких слоёв ассетов в каталоге (исходные таблицы, staging-модели, таблица фактов, впоследствии экспорт S3) организация имеет значение. Помещение ассетов dbt в группу `transformation` упрощает чтение графа и навигацию по каталогу:

```text {% obfuscated="true" %}
/dagster-expert The dbt assets should have a group name of "transformation".
```

Агент обновляет конфигурацию компонента. При YAML-конфигурации это обычно означает добавление блока `translation`, задающего имя группы всех ассетов, создаваемых компонентом:

```yaml
attributes:
  project: '{{ context.project_root }}/dbt_project'
  translation:
    group_name: transformation
```

После применения все ассеты dbt появляются в группе **transformation** интерфейса Dagster, визуально отделённой от слоя исходной загрузки.

![Граф с ассетами dbt в группе transformation](/images/ai-driven-data-engineering/lesson-5/project-dbt-translator.png)

### Расширение проекта dbt

Добавим ещё одну модель, использующую данные staging-моделей.

```text {% obfuscated="true" %}
Add a new dbt model called fct_orders that uses the data from the staging models.
```

Это добавит модель в проект dbt, которая отобразится при перезагрузке каталога Dagster (`dg dev`).

Далее можно добавить проверки качества данных, например тесты `not_null` и `unique` для столбцов идентификаторов моделей dbt. Они требуют немного усилий и обнаруживают широкий класс реальных проблем:

```text {% obfuscated="true" %}
Add dbt tests to the schema.yml to ensure that there are not NULLs for the id columns.
```

Агент добавляет подходящие тесты dbt к моделям. Поскольку компонент dbt настроен на представление тестов как [проверок ассетов](https://docs.dagster.io/guides/test/asset-checks) Dagster, эти тесты выполняются в рамках графа ассетов и появляются в интерфейсе рядом с проверяемыми ассетами. Ты получаешь одновременно семантику dbt, наблюдаемость и отслеживание зависимостей Dagster.

{% /reading_section %}

## Дополнительные компоненты {% #5-additional-components %}

{% reading_section mode="original" %}

Слой преобразования готов, но dbt, вероятно, не единственная интеграция твоей платформы данных. Допустим, нужно также передать данные из DuckDB в системы, которыми пользуются нижестоящие потребители. В данном случае нужно экспортировать данные `fct_orders` в S3 в формате Parquet.

Можно написать отдельный ассет, выполняющий запрос DuckDB и загружающий результат в S3. Это сработает. Но лучше использовать полноценный механизм репликации, который аккуратно выполняет необходимые операции и обеспечивает структуру компонента, согласованную с остальным проектом. Скилл `dagster-expert` поможет определить подход.

### Запрашиваем варианты у агента

Если не уверен, какую интеграцию использовать, просто спроси:

```text
/dagster-expert I would like to export the data from the fct_orders model to S3. What are some good open-source tools that can handle this with Dagster?
```

Вместо возврата кода агент поделится соображениями о возможных решениях:

```text
For exporting from DuckDB to S3, there are two strong open-source options with first-class
  Dagster support:

  ---
  Sling (dagster-sling) — Recommended for this use case

  Sling is purpose-built for data replication between databases and file systems, including
  DuckDB → S3. It's the most direct fit here.

  - Reads directly from DuckDB and writes to S3 as CSV, Parquet, JSON, etc.
  - Component-based Dagster integration with a simple YAML config
  - Low complexity, high performance
  - Open-source CLI tool

  # replication config example
  source: DUCKDB
  target: S3

  streams:
    main.fct_orders:
      object: s3://my-bucket/exports/fct_orders.parquet
      mode: full-refresh

  ---
  dlt (dagster-dlt) — Best if you need schema evolution or incremental loads

  dlt is a Python-native EL library that handles schema inference, incremental state, and
  normalization. It supports DuckDB as a source and S3 as a destination.

  - More code-centric than Sling (Python-based pipeline definitions)
  - Strong incremental loading with built-in state management
  - Good fit if the export logic needs transformation or filtering in Python
  - Open-source

  ---
  Quick comparison for your case

  ┌─────────────────────┬─────────────────┬─────────────────┐
  │                     │      Sling      │       dlt       │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ DuckDB → S3         │ ✅ Native       │ ✅ Supported    │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ Config style        │ YAML            │ Python          │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ Incremental         │ ✅              │ ✅ Strong       │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ Complexity          │ Low             │ Medium          │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ Dagster integration │ Component-based │ Component-based │
  └─────────────────────┴─────────────────┴─────────────────┘

  Recommendation: Start with Sling — it's the least overhead for a straightforward DuckDB → S3
   export and integrates cleanly as a Dagster component alongside your existing dbt setup.
  Would you like to implement one of these?
```

Это именно то, для чего создан экспертный скилл: ты описал цель, а он сузил пространство решений до двух хорошо поддерживаемых вариантов с конкретной рекомендацией. Тебе не нужно было знать о существовании [Sling](https://slingdata.io/) или [dlt](https://dlthub.com/context/).

### Настройка компонента Sling

На основании рекомендации агента попробуем Sling. Попроси агента подключить Sling и экспортировать таблицу fct_orders в S3:

```text {% obfuscated="true" %}
/dagster-expert Setup a Sling component that exports the DuckDB data from fct_orders to S3 (assume the bucket is called test-bucket).
```

Этот рабочий процесс уже должен быть знаком. Агент управляет зависимостью, создаёт заготовку компонента и настраивает репликацию, а затем проверяет успешность:

```bash
uv add dagster-sling
```

```bash
dg scaffold defs dagster_sling.SlingReplicationCollectionComponent fct_orders_s3_export
```

```bash
dg check defs
```

Компонент Sling похож на компонент dbt, однако у каждого своя специфическая конфигурация. Одно из отличий: для компонента Sling требуется дополнительный конфигурационный файл, определяющий сведения об источнике (`source`) и назначении (`target`). Агент обрабатывает всё это и помещает информацию из промпта в правильные места.

Перед материализацией ассета Sling необходимы реальные учётные данные AWS или локальное S3-совместимое хранилище. Если у тебя нет аккаунта AWS, см. раздел [Локальное тестирование с MinIO](#testing-locally-with-minio) в конце страницы.

```yaml
# /src/university/defs/fct_orders_s3_export/replication.yaml
source: DUCKDB
target: S3

streams:
  "main.fct_orders":
    object: "s3://test-bucket/fct_orders.parquet"
    mode: full-refresh
```

### Настройка зависимости

В промпте мы не указали явно зависимость нашего ассета. Если посмотреть на каталог ассетов, можно обнаружить, что ассет Sling отсоединён от остальных. Это легко исправить:

```text {% obfuscated="true" %}
/dagster-expert The parquet asset should have a dependency on the fct_orders asset.
```

Агент настраивает зависимость. Теперь полный граф корректен: исходные ассеты → staging-модели dbt → `fct_orders` → экспорт Parquet в S3. Можно запустить весь пайплайн одной командой, и всё материализуется в правильном порядке.

![Граф ассетов с dbt и экспортом Sling в S3](/images/ai-driven-data-engineering/lesson-5/project-dbt-sling.png)

Открой каталог ассетов и посмотри на результат. Это полный ELT-пайплайн из обзора проекта, построенный с помощью промптов, без ручного создания структуры проекта и чтения документации Sling.

### Локальное тестирование с MinIO {% #testing-locally-with-minio %}

Для материализации ассета Sling нужны учётные данные AWS и бакет S3 либо их локальный совместимый аналог. Для локального тестирования без аккаунта AWS в репозитории курса предусмотрена настройка S3 на основе MinIO. MinIO — S3-совместимое объектное хранилище, запускаемое в Docker.

Возьми `docker-compose.yaml` из репозитория курса: `dagster_university/ai_driven_data_engineering/docker-compose.yaml` ([посмотреть на GitHub](https://github.com/dagster-io/project-dagster-university/blob/main/dagster_university/ai_driven_data_engineering/docker-compose.yaml)). Помести его в удобный каталог и выполни:

```bash
docker compose up -d
```

Это создаёт бакет `test-bucket` по адресу `http://localhost:9000` с учётными данными `minioadmin` / `minioadmin`. Настрой компонент Sling на использование этой конечной точки вместо AWS. Попроси агента обновить конфигурацию ресурса:

```text
/dagster-expert Update the Sling resource to use a local MinIO endpoint at http://localhost:9000 with access key minioadmin and secret key minioadmin.
```

{% /reading_section %}

{% reading_section mode="simple" %}

Добавим экспорт через Sling: готовая модель из DuckDB попадёт в S3 как Parquet. Локальный MinIO позволит проверить перенос без настоящего облака.

**Примеры и практические шаги**

### Запрашиваем варианты у агента

Если не уверен, какую интеграцию использовать, просто спроси:

```text
/dagster-expert I would like to export the data from the fct_orders model to S3. What are some good open-source tools that can handle this with Dagster?
```

Вместо возврата кода агент поделится соображениями о возможных решениях:

```text
For exporting from DuckDB to S3, there are two strong open-source options with first-class
  Dagster support:

  ---
  Sling (dagster-sling) — Recommended for this use case

  Sling is purpose-built for data replication between databases and file systems, including
  DuckDB → S3. It's the most direct fit here.

  - Reads directly from DuckDB and writes to S3 as CSV, Parquet, JSON, etc.
  - Component-based Dagster integration with a simple YAML config
  - Low complexity, high performance
  - Open-source CLI tool

  # replication config example
  source: DUCKDB
  target: S3

  streams:
    main.fct_orders:
      object: s3://my-bucket/exports/fct_orders.parquet
      mode: full-refresh

  ---
  dlt (dagster-dlt) — Best if you need schema evolution or incremental loads

  dlt is a Python-native EL library that handles schema inference, incremental state, and
  normalization. It supports DuckDB as a source and S3 as a destination.

  - More code-centric than Sling (Python-based pipeline definitions)
  - Strong incremental loading with built-in state management
  - Good fit if the export logic needs transformation or filtering in Python
  - Open-source

  ---
  Quick comparison for your case

  ┌─────────────────────┬─────────────────┬─────────────────┐
  │                     │      Sling      │       dlt       │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ DuckDB → S3         │ ✅ Native       │ ✅ Supported    │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ Config style        │ YAML            │ Python          │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ Incremental         │ ✅              │ ✅ Strong       │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ Complexity          │ Low             │ Medium          │
  ├─────────────────────┼─────────────────┼─────────────────┤
  │ Dagster integration │ Component-based │ Component-based │
  └─────────────────────┴─────────────────┴─────────────────┘

  Recommendation: Start with Sling — it's the least overhead for a straightforward DuckDB → S3
   export and integrates cleanly as a Dagster component alongside your existing dbt setup.
  Would you like to implement one of these?
```

Это именно то, для чего создан экспертный скилл: ты описал цель, а он сузил пространство решений до двух хорошо поддерживаемых вариантов с конкретной рекомендацией. Тебе не нужно было знать о существовании [Sling](https://slingdata.io/) или [dlt](https://dlthub.com/context/).

### Настройка компонента Sling

На основании рекомендации агента попробуем Sling. Попроси агента подключить Sling и экспортировать таблицу fct_orders в S3:

```text {% obfuscated="true" %}
/dagster-expert Setup a Sling component that exports the DuckDB data from fct_orders to S3 (assume the bucket is called test-bucket).
```

Этот рабочий процесс уже должен быть знаком. Агент управляет зависимостью, создаёт заготовку компонента и настраивает репликацию, а затем проверяет успешность:

```bash
uv add dagster-sling
```

```bash
dg scaffold defs dagster_sling.SlingReplicationCollectionComponent fct_orders_s3_export
```

```bash
dg check defs
```

Компонент Sling похож на компонент dbt, однако у каждого своя специфическая конфигурация. Одно из отличий: для компонента Sling требуется дополнительный конфигурационный файл, определяющий сведения об источнике (`source`) и назначении (`target`). Агент обрабатывает всё это и помещает информацию из промпта в правильные места.

Перед материализацией ассета Sling необходимы реальные учётные данные AWS или локальное S3-совместимое хранилище. Если у тебя нет аккаунта AWS, см. раздел [Локальное тестирование с MinIO](#testing-locally-with-minio-simple) в конце страницы.

```yaml
# /src/university/defs/fct_orders_s3_export/replication.yaml
source: DUCKDB
target: S3

streams:
  "main.fct_orders":
    object: "s3://test-bucket/fct_orders.parquet"
    mode: full-refresh
```

### Настройка зависимости

В промпте мы не указали явно зависимость нашего ассета. Если посмотреть на каталог ассетов, можно обнаружить, что ассет Sling отсоединён от остальных. Это легко исправить:

```text {% obfuscated="true" %}
/dagster-expert The parquet asset should have a dependency on the fct_orders asset.
```

Агент настраивает зависимость. Теперь полный граф корректен: исходные ассеты → staging-модели dbt → `fct_orders` → экспорт Parquet в S3. Можно запустить весь пайплайн одной командой, и всё материализуется в правильном порядке.

![Граф ассетов с dbt и экспортом Sling в S3](/images/ai-driven-data-engineering/lesson-5/project-dbt-sling.png)

Открой каталог ассетов и посмотри на результат. Это полный ELT-пайплайн из обзора проекта, построенный с помощью промптов, без ручного создания структуры проекта и чтения документации Sling.

### Локальное тестирование с MinIO {% #testing-locally-with-minio-simple %}

Для материализации ассета Sling нужны учётные данные AWS и бакет S3 либо их локальный совместимый аналог. Для локального тестирования без аккаунта AWS в репозитории курса предусмотрена настройка S3 на основе MinIO. MinIO — S3-совместимое объектное хранилище, запускаемое в Docker.

Возьми `docker-compose.yaml` из репозитория курса: `dagster_university/ai_driven_data_engineering/docker-compose.yaml` ([посмотреть на GitHub](https://github.com/dagster-io/project-dagster-university/blob/main/dagster_university/ai_driven_data_engineering/docker-compose.yaml)). Помести его в удобный каталог и выполни:

```bash
docker compose up -d
```

Это создаёт бакет `test-bucket` по адресу `http://localhost:9000` с учётными данными `minioadmin` / `minioadmin`. Настрой компонент Sling на использование этой конечной точки вместо AWS. Попроси агента обновить конфигурацию ресурса:

```text
/dagster-expert Update the Sling resource to use a local MinIO endpoint at http://localhost:9000 with access key minioadmin and secret key minioadmin.
```

{% /reading_section %}

## Цепочки скиллов {% #6-when-to-use-each-skill %}

{% reading_section mode="original" %}

Если оглянуться на урок, заметишь, что использовал не один скилл. Скилл `dagster-expert` применялся для создания структуры и построения проекта dbt и компонента Dagster, а скилл dbt автоматически активировался при более детальной работе с самим проектом dbt.

Это цепочка скиллов: переключение между скиллами по мере изменения характера задачи. У каждого скилла своя область знаний. Использование правильного скилла в нужный момент помогает сохранять надёжность результатов агента.

### Как об этом думать

Используй `/dagster-expert`, когда работаешь с самим Dagster:

- Создание ассетов, расписаний, сенсоров и заданий или их заготовок.
- Понимание структуры проекта и Definitions.
- Запуск или материализация ассетов (`dg launch`, `dg list`).
- Отладка неудачных запусков.
- Автоматизация: условия, партиции, backfill.
- Любые общие понятия Dagster, включая проверки ассетов и ресурсы.

Скилл dbt автоматически активируется при выполнении специфических задач dbt:

- Написание или изменение моделей dbt.
- Создание или обновление `schema.yml` с тестами и документацией.
- Корректное использование `ref()` и `source()`.
- Выполнение `dbt parse`, `dbt compile` или `dbt test`.
- Настройка `dbt_project.yml` и профилей.

Правило: если задача относится к dbt (модели, схема, команды), опиши её, и скилл dbt загрузится. Если задача относится к Dagster (структура, Definitions, работа с dg, отладка), используй `/dagster-expert`.

### Шаблон цепочки

Посмотрим, как происходили переключения в ходе урока:

1. `/dagster-expert` создал заготовку проекта dbt, staging-модели и выполнил проверку через `dbt parse`. Здесь достаточно скилла Dagster: создание `DbtProjectComponent`, структуры проекта и подключение к Dagster — вопросы Dagster. Скилл dbt особенно полезен при непосредственном написании или изменении моделей dbt, что происходит дальше в цепочке.

2. `/dagster-expert` связал ассеты dbt с исходными ассетами, задал имена групп и выполнил валидацию через `dg check defs`. После появления проекта dbt как сущности Dagster вопросы вроде «в какой группе должны находиться эти ассеты?» или «как сделать исходные ассеты вышестоящими для моделей dbt?» относятся к основам Dagster.

3. Скилл dbt автоматически активировался для добавления тестов схемы staging-моделей. Написание тестов `not_null` и `unique` в `schema.yml` — работа с dbt, а не с Dagster.

4. `/dagster-expert` обеспечил отладку неудачной материализации. Чтение журналов запуска, поиск ошибки в конфигурации ресурса и её исправление — отладка Dagster.

![Цепочка скиллов](/images/ai-driven-data-engineering/lesson-5/chaining.png)

Каждое переключение происходит на естественной границе: когда задача меняется с «построй проект dbt» на «подключи его к Dagster» и обратно.

### Естественная граница

Граница между двумя скиллами обычно соответствует реальной границе в работе. Модели dbt — SQL-файлы со специфичными для dbt соглашениями. Ассеты Dagster — объекты Python. `DbtProjectComponent` связывает эти стороны, а его настройка затрагивает обе.

Цепочки скиллов — не лишние накладные расходы. Каждый скилл обладает глубоким контекстом своей области и поверхностным контекстом другой. При написании моделей dbt скилл dbt знает гораздо больше о соглашениях dbt, чем expert. При отладке неудачного запуска Dagster экспертный скилл гораздо лучше знает модель выполнения Dagster.

### Частота вызова

Используй `/dagster-expert` один раз в начале задачи, относящейся к Dagster, или при возвращении к работе с ним. Не нужно добавлять префикс в каждое последующее сообщение: агент переносит контекст в пределах сессии. Повторный вызов того же скилла сам по себе не улучшает результат; первый вызов задаёт поведение. Если контекст был сжат или потерян, повторная загрузка может понадобиться.

Скилл dbt не требует явного вызова. Напиши промпт о dbt — скилл загрузится. Напиши промпт о Dagster и используй `/dagster-expert`. Это весь шаблон.

### Явный и неявный вызов

У двух скиллов разные модели вызова. `dagster-expert` поддерживает явный вызов через `/dagster-expert`, показанный в примерах курса: он делает границу скилла видимой и обеспечивает загрузку нужного контекста. В описанной настройке скилл dbt работает по триггеру: загружается автоматически, если промпт явно относится к dbt (SQL моделей, `schema.yml`, команды dbt). В этом рабочем процессе вместо slash-команды нужно написать промпт о dbt, и скилл активируется самостоятельно.

{% /reading_section %}

{% reading_section mode="simple" %}

Скиллы можно комбинировать: один помогает с моделями dbt, другой — с интеграцией Dagster. Выбирай инструкцию по текущей задаче, а не по принципу «подключить всё».

**Примеры и практические шаги**

### Как об этом думать

Используй `/dagster-expert`, когда работаешь с самим Dagster:

- Создание ассетов, расписаний, сенсоров и заданий или их заготовок.
- Понимание структуры проекта и Definitions.
- Запуск или материализация ассетов (`dg launch`, `dg list`).
- Отладка неудачных запусков.
- Автоматизация: условия, партиции, backfill.
- Любые общие понятия Dagster, включая проверки ассетов и ресурсы.

Скилл dbt автоматически активируется при выполнении специфических задач dbt:

- Написание или изменение моделей dbt.
- Создание или обновление `schema.yml` с тестами и документацией.
- Корректное использование `ref()` и `source()`.
- Выполнение `dbt parse`, `dbt compile` или `dbt test`.
- Настройка `dbt_project.yml` и профилей.

### Шаблон цепочки

Посмотрим, как происходили переключения в ходе урока:

1. `/dagster-expert` создал заготовку проекта dbt, staging-модели и выполнил проверку через `dbt parse`. Здесь достаточно скилла Dagster: создание `DbtProjectComponent`, структуры проекта и подключение к Dagster — вопросы Dagster. Скилл dbt особенно полезен при непосредственном написании или изменении моделей dbt, что происходит дальше в цепочке.

2. `/dagster-expert` связал ассеты dbt с исходными ассетами, задал имена групп и выполнил валидацию через `dg check defs`. После появления проекта dbt как сущности Dagster вопросы вроде «в какой группе должны находиться эти ассеты?» или «как сделать исходные ассеты вышестоящими для моделей dbt?» относятся к основам Dagster.

3. Скилл dbt автоматически активировался для добавления тестов схемы staging-моделей. Написание тестов `not_null` и `unique` в `schema.yml` — работа с dbt, а не с Dagster.

4. `/dagster-expert` обеспечил отладку неудачной материализации. Чтение журналов запуска, поиск ошибки в конфигурации ресурса и её исправление — отладка Dagster.

![Цепочка скиллов](/images/ai-driven-data-engineering/lesson-5/chaining.png)

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
