---
title: 'Урок 6: Code locations'
module: 'dagster_testing'
lesson: '6'
readingMode: true
---

# Code locations

{% reading_section mode="original" %}

Мы рассмотрели, как тестировать всё, что находится внутри Definitions. Теперь посмотрим на платформу в целом и обсудим тестирование нескольких объектов Definitions, из которых она состоит.

Каждый объект Definitions связан с отдельным code location и имеет собственные зависимости Python. Важно, чтобы тесты соответствовали конкретному code location. Часть зрелого развёртывания Dagster — настройка CI (непрерывной интеграции) для выполнения тестов. Правильная настройка зависит от организации кода: используешь ли ты один репозиторий для всех code locations (монорепозиторий) или отдельный репозиторий для каждого (мультирепозиторий).

## Монорепозиторий

![Монорепозиторий](/images/dagster-testing/lesson-6/monorepo.png)

В монорепозитории различные code locations находятся в разных каталогах основного проекта. Каждый из этих каталогов содержит конфигурацию окружения своего code location и должен тестироваться отдельно.

Система CI должна создавать отдельные окружения Python и выполнять в каждом из них тесты соответствующего каталога.

Если для выполнения тестов используется система сборки вроде GitHub Actions, последовательность шагов может выглядеть следующим образом.

```yaml
name: dagster-example-action

on: [push]

jobs:
  test:
    runs-on: ubuntu-latest

    strategy:
      matrix:
        code-locations-dir:
          - code_location_1
          - code_location_2
          - code_location_3

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install uv and set the python version
        uses: astral-sh/setup-uv@v5

      - name: Sync dependencies
        working-directory: ${{ matrix.code-locations-dir }}
        run: uv sync

      - name: Pytest
        working-directory: ${{ matrix.code-locations-dir }}
        run: uv run pytest -v
```

Приведённый код:

1. Задаёт список всех code locations внутри монорепозитория.
2. Получает код всего репозитория.
3. Настраивает `uv` для использования в GitHub Actions.
4. Для каждого code location устанавливает необходимые зависимости Python через `uv`.
5. Выполняет тесты каждого code location.

## Мультирепозиторий

![Несколько репозиториев](/images/dagster-testing/lesson-6/multi-repo.png)

При использовании отдельных репозиториев в каждом будет одно окружение, поскольку весь репозиторий посвящён одному code location. Обычно это означает одно место определения зависимостей Python и один набор тестов.

Настройка GitHub Actions будет очень похожа на настройку монорепозитория, но все операции нужно выполнять только для одного code location.

```yaml
name: dagster-example-action

on: [push]

jobs:
  test:
    runs-on: ubuntu-latest

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install uv and set the python version
        uses: astral-sh/setup-uv@v5

      - name: Sync dependencies
        run: uv sync

      - name: Pytest
        run: uv run pytest -v
```

Приведённый код:

1. Получает код всего репозитория.
2. Настраивает `uv` для использования в GitHub Actions.
3. Устанавливает необходимые зависимости Python через `uv`.
4. Выполняет тесты code location.

{% /reading_section %}

{% reading_section mode="simple" %}

Code location — отдельная граница загрузки кода. Проверяй каждую location самостоятельно, чтобы ошибка одной команды обнаруживалась до deployment.

**Примеры и практические шаги**

## Монорепозиторий

![Монорепозиторий](/images/dagster-testing/lesson-6/monorepo.png)

Если для выполнения тестов используется система сборки вроде GitHub Actions, последовательность шагов может выглядеть следующим образом.

```yaml
name: dagster-example-action

on: [push]

jobs:
  test:
    runs-on: ubuntu-latest

    strategy:
      matrix:
        code-locations-dir:
          - code_location_1
          - code_location_2
          - code_location_3

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install uv and set the python version
        uses: astral-sh/setup-uv@v5

      - name: Sync dependencies
        working-directory: ${{ matrix.code-locations-dir }}
        run: uv sync

      - name: Pytest
        working-directory: ${{ matrix.code-locations-dir }}
        run: uv run pytest -v
```

Приведённый код:

1. Задаёт список всех code locations внутри монорепозитория.
2. Получает код всего репозитория.
3. Настраивает `uv` для использования в GitHub Actions.
4. Для каждого code location устанавливает необходимые зависимости Python через `uv`.
5. Выполняет тесты каждого code location.

## Мультирепозиторий

![Несколько репозиториев](/images/dagster-testing/lesson-6/multi-repo.png)

Настройка GitHub Actions будет очень похожа на настройку монорепозитория, но все операции нужно выполнять только для одного code location.

```yaml
name: dagster-example-action

on: [push]

jobs:
  test:
    runs-on: ubuntu-latest

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install uv and set the python version
        uses: astral-sh/setup-uv@v5

      - name: Sync dependencies
        run: uv sync

      - name: Pytest
        run: uv run pytest -v
```

Приведённый код:

1. Получает код всего репозитория.
2. Настраивает `uv` для использования в GitHub Actions.
3. Устанавливает необходимые зависимости Python через `uv`.
4. Выполняет тесты code location.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
