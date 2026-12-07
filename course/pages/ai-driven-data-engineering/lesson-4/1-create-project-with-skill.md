---
title: 'Урок 4: Создание проекта со скиллом'
module: 'ai_driven_data_engineering'
lesson: '4'
readingMode: true
---

# Создание проекта со скиллом

{% reading_section mode="original" %}

Перед началом открой агента программирования в **пустом каталоге**, в котором должен находиться проект. Агент создаст внутри него каталог `university/`. Если ты выполнял урок 2 и уже создал там проект `university/`, удали или перенеси этот учебный каталог: в уроке 4 создаётся новый проект с активным скиллом.

Начнём с тех же промптов, что и раньше, но теперь используем скилл `dagster-expert`. Цель не изменилась: создать структуру проекта и добавить три ассета, загружающих CSV в DuckDB, но теперь скилл направляет работу, а центральную роль играет `dg`.

## Создание структуры проекта со скиллом

Используй промпт с префиксом скилла:

```text
/dagster-expert create a new Dagster project called university
```

![Со скиллом: первый запрос](/images/ai-driven-data-engineering/lesson-4/with-1.png)

Со скиллом агент использует рекомендованную команду создания проекта. На этот раз видно, что он применяет CLI создания проектов:

```bash
uvx create-dagster project university --uv-sync
```

![Со скиллом: создание проекта](/images/ai-driven-data-engineering/lesson-4/with-2.png)

Теперь ты получишь современную структуру (например, `src/university/`, `pyproject.toml`, `uv`) вместо старой плоской структуры `dagster project scaffold`, которую агент выбрал самостоятельно.

```text
tree university/src/university
├── __init__.py
├── definitions.py
└── defs
    ├── __init__.py
    ├── assets
    │   └── raw_data.py
    └── resources.py
```

На первый взгляд результат может выглядеть похоже на новый проект без скилла, но структура и инструменты соответствуют рекомендациям Dagster. Использование `dg` таким образом помогает выполнять последующие шаги в контексте структурированного проекта Dagster.

## Добавление трёх ассетов со скиллом

Далее попросим создать те же три ассета с помощью `dagster-expert`.

```text
/dagster-expert create 3 assets in the university Dagster project that load data into DuckDB tables for the following external files:

https://raw.githubusercontent.com/dbt-labs/jaffle-shop-classic/refs/heads/main/seeds/raw_customers.csv
https://raw.githubusercontent.com/dbt-labs/jaffle-shop-classic/refs/heads/main/seeds/raw_orders.csv
https://raw.githubusercontent.com/dbt-labs/jaffle-shop-classic/refs/heads/main/seeds/raw_payments.csv
```

![Со скиллом: запрос на создание ассетов](/images/ai-driven-data-engineering/lesson-4/with-3.png)

Скилл снова направляет агента к `dg` и рекомендованной структуре проекта из первого шага. Вместо написания кода на основе догадок агент выполнит ряд команд CLI для решения основных задач промпта:

- Управление зависимостями.
- Создание заготовок и бизнес-логика.
- Валидация.

1. Зависимости: агент понимает, что необходим DuckDB, и добавляет его через менеджер пакетов проекта. Dagster работает с любым менеджером пакетов, но по умолчанию `dg` и Dagster используют `uv` для управления зависимостями. Это решает одну из основных проблем разработки на Python — разнообразие и неочевидность способов управления пакетами.

   ```bash
   uv add dagster-duckdb
   ```

   ![Со скиллом: зависимости](/images/ai-driven-data-engineering/lesson-4/with-4.png)

2. Создание заготовок и бизнес-логика: после настройки зависимостей агент может создать заготовки необходимых файлов. Вместо самостоятельного выбора расположения он использует `dg`, чтобы файлы оказались там, где их ожидает проект:

   ```bash
   dg scaffold defs dagster.asset assets/raw_data.py
   ```

   ![Со скиллом: заготовки](/images/ai-driven-data-engineering/lesson-4/with-5.png)

   Это сохраняет Definitions в правильных местах и уменьшает объём контекста, который агенту приходится восстанавливать по догадкам. Затем он может добавить код, относящийся к нашему промпту, именно в эти файлы. Так результат гораздо проще проверять и агенту, и разработчикам.

3. Валидация: после редактирования агент может убедиться, что Definitions загружаются и корректны (без выполнения бизнес-логики):

   ```bash
   dg check defs
   ```

   ![Со скиллом: проверка Definitions](/images/ai-driven-data-engineering/lesson-4/with-6.png)

   Эти проверки быстры и недороги. Они упрощают выполнение крупных изменений небольшими проверяемыми шагами и обеспечивают удобную обратную связь для агента.

   Твой агент может использовать другую команду проверки, например `uv run dg list defs`. Если это произойдёт, явно попроси выполнить `dg check defs` — это наиболее надёжный способ убедиться в корректной загрузке Definitions.

## Как это работает со скиллами

Но как именно скилл влияет на происходящее? Поскольку скиллы — структурированные документы, объясняющие порядок работы, соответствующие инструкции можно найти в библиотеке скилла (`skills/dagster-expert/skills/dagster-expert/references/project-structure.md`):

```text
## Creating and Scaffolding Projects

Use the `dg` CLI to create projects and scaffold Dagster objects. For detailed scaffolding commands and options, see the [CLI scaffold reference](./cli/scaffold.md).

**Quick reference:**

# Create new project
uvx create-dagster my_project

# Scaffold objects (see dg skill for full details)
dg scaffold defs dagster.asset assets/new_asset.py

# Validate and run
dg check defs
dg dev
```

Этот небольшой объём дополнительного контекста задаёт агенту правильную последовательность шагов. Обрати внимание, что агенту не нужно загружать полную схему, документацию API или документацию о структуре проекта. Каждая команда возвращает компактный ответ: код завершения и несколько строк вывода. В этом и заключается рассмотренная ранее эффективность CLI. Агент получает ровно то, что ему нужно, в нужный момент, вместо предварительной загрузки обширного контекста.

## Итоговая структура

После создания заготовки и добавления трёх ассетов со скиллом проект может выглядеть так:

![Структура проекта со скиллом](/images/ai-driven-data-engineering/lesson-4/project-with-skills.png)

В итоге получается структура на основе defs: ассеты в `defs/assets/`, общие ресурсы в `defs/resources.py` и единый `definitions.py`, объединяющий всё вместе. Это соответствует ожиданиям `dg` и скилла Dagster Expert и упрощает дальнейшее добавление ассетов, заданий и расписаний.

{% /reading_section %}

{% reading_section mode="simple" %}

Попроси создать проект и три исходных ассета, используя скилл. Вместо выдумывания структуры агент сможет пользоваться dg scaffold и рекомендованными шаблонами.

**Примеры и практические шаги**

## Создание структуры проекта со скиллом

Используй промпт с префиксом скилла:

```text
/dagster-expert create a new Dagster project called university
```

![Со скиллом: первый запрос](/images/ai-driven-data-engineering/lesson-4/with-1.png)

Со скиллом агент использует рекомендованную команду создания проекта. На этот раз видно, что он применяет CLI создания проектов:

```bash
uvx create-dagster project university --uv-sync
```

![Со скиллом: создание проекта](/images/ai-driven-data-engineering/lesson-4/with-2.png)

Теперь ты получишь современную структуру (например, `src/university/`, `pyproject.toml`, `uv`) вместо старой плоской структуры `dagster project scaffold`, которую агент выбрал самостоятельно.

```text
tree university/src/university
├── __init__.py
├── definitions.py
└── defs
    ├── __init__.py
    ├── assets
    │   └── raw_data.py
    └── resources.py
```

## Добавление трёх ассетов со скиллом

Далее попросим создать те же три ассета с помощью `dagster-expert`.

```text
/dagster-expert create 3 assets in the university Dagster project that load data into DuckDB tables for the following external files:

https://raw.githubusercontent.com/dbt-labs/jaffle-shop-classic/refs/heads/main/seeds/raw_customers.csv
https://raw.githubusercontent.com/dbt-labs/jaffle-shop-classic/refs/heads/main/seeds/raw_orders.csv
https://raw.githubusercontent.com/dbt-labs/jaffle-shop-classic/refs/heads/main/seeds/raw_payments.csv
```

![Со скиллом: запрос на создание ассетов](/images/ai-driven-data-engineering/lesson-4/with-3.png)

Скилл снова направляет агента к `dg` и рекомендованной структуре проекта из первого шага. Вместо написания кода на основе догадок агент выполнит ряд команд CLI для решения основных задач промпта:

- Управление зависимостями.
- Создание заготовок и бизнес-логика.
- Валидация.

1. Зависимости: агент понимает, что необходим DuckDB, и добавляет его через менеджер пакетов проекта. Dagster работает с любым менеджером пакетов, но по умолчанию `dg` и Dagster используют `uv` для управления зависимостями. Это решает одну из основных проблем разработки на Python — разнообразие и неочевидность способов управления пакетами.

   ```bash
   uv add dagster-duckdb
   ```

   ![Со скиллом: зависимости](/images/ai-driven-data-engineering/lesson-4/with-4.png)

2. Создание заготовок и бизнес-логика: после настройки зависимостей агент может создать заготовки необходимых файлов. Вместо самостоятельного выбора расположения он использует `dg`, чтобы файлы оказались там, где их ожидает проект:

   ```bash
   dg scaffold defs dagster.asset assets/raw_data.py
   ```

   ![Со скиллом: заготовки](/images/ai-driven-data-engineering/lesson-4/with-5.png)

   Это сохраняет Definitions в правильных местах и уменьшает объём контекста, который агенту приходится восстанавливать по догадкам. Затем он может добавить код, относящийся к нашему промпту, именно в эти файлы. Так результат гораздо проще проверять и агенту, и разработчикам.

3. Валидация: после редактирования агент может убедиться, что Definitions загружаются и корректны (без выполнения бизнес-логики):

   ```bash
   dg check defs
   ```

   ![Со скиллом: проверка Definitions](/images/ai-driven-data-engineering/lesson-4/with-6.png)

## Как это работает со скиллами

Но как именно скилл влияет на происходящее? Поскольку скиллы — структурированные документы, объясняющие порядок работы, соответствующие инструкции можно найти в библиотеке скилла (`skills/dagster-expert/skills/dagster-expert/references/project-structure.md`):

```text
## Creating and Scaffolding Projects

Use the `dg` CLI to create projects and scaffold Dagster objects. For detailed scaffolding commands and options, see the [CLI scaffold reference](./cli/scaffold.md).

**Quick reference:**

# Create new project
uvx create-dagster my_project

# Scaffold objects (see dg skill for full details)
dg scaffold defs dagster.asset assets/new_asset.py

# Validate and run
dg check defs
dg dev
```

Этот небольшой объём дополнительного контекста задаёт агенту правильную последовательность шагов. Обрати внимание, что агенту не нужно загружать полную схему, документацию API или документацию о структуре проекта. Каждая команда возвращает компактный ответ: код завершения и несколько строк вывода. В этом и заключается рассмотренная ранее эффективность CLI. Агент получает ровно то, что ему нужно, в нужный момент, вместо предварительной загрузки обширного контекста.

## Итоговая структура

После создания заготовки и добавления трёх ассетов со скиллом проект может выглядеть так:

![Структура проекта со скиллом](/images/ai-driven-data-engineering/lesson-4/project-with-skills.png)

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
