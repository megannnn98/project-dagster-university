---
title: "Урок 2: Установка и настройка"
module: dbt_dagster
lesson: "2"
readingMode: true
---

# Урок 2: Установка и настройка

[К оглавлению курса](/dagster-dbt)

## Содержание

- [Требования](#requirements)
- [Локальная настройка](#set-up-local)
- [Настройка Codespace](#set-up-codespace)
- [Настройка проекта Dagster](#3-set-up-dagster-project)
- [Настройка проекта dbt](#4-set-up-the-dbt-project)
- [Файлы проекта dbt](#5-dbt-project-files)
- [Проверка установки dbt](#6-verify-dbt-installation)

## Требования {% #requirements %}

{% reading_section mode="original" %}

### Требования к окружению

Это интерактивный курс, в котором ты будешь писать код. Для прохождения курса можно запускать проект локально на своём компьютере или работать с кодом в GitHub Codespaces, где все необходимые компоненты уже будут настроены.

***Достаточно выполнить настройку для одного из вариантов. Второй можно пропустить:***

- [Локальная разработка](/installation/set-up-local)
- [GitHub Codespaces](/installation/set-up-codespace)

{% /reading_section %}

{% reading_section mode="simple" %}

Для работы нужен Python и окружение Dagster. Выбери либо локальную установку, либо готовый Codespace. Оба варианта выполнять не нужно.

**Примеры и практические шаги**

### Требования к окружению

***Достаточно выполнить настройку для одного из вариантов. Второй можно пропустить:***

- [Локальная разработка](/installation/set-up-local)
- [GitHub Codespaces](/installation/set-up-codespace)

{% /reading_section %}

## Локальная настройка {% #set-up-local %}

{% reading_section mode="original" %}

Эта инструкция поможет настроить Dagster на твоём компьютере. Если ты предпочитаешь проходить курс в GitHub Codespaces, воспользуйся [соответствующей инструкцией](/installation/set-up-codespace).

- **Установить Git.** Если Git ещё не установлен, обратись к [документации Git](https://github.com/git-guides/install-git).
- **Установить Python.** Для этого курса поддерживаются Python 3.10–3.13 (рекомендуется 3.12).
- **Установить менеджер пакетов.** Для управления пакетами Python мы рекомендуем [`uv`](https://docs.astral.sh/uv/), который используется и в самом Dagster.

---

### Клонирование проекта Dagster University

[Клонируй репозиторий GitHub](https://docs.github.com/en/repositories/creating-and-managing-repositories/cloning-a-repository). Команда зависит от выбранного способа клонирования: [SSH или HTTPS](https://graphite.dev/guides/git-clone-ssh-vs-https).

| Вариант | Команда |
| --- | --- |
| ssh | ```git clone git@github.com:dagster-io/project-dagster-university.git``` |
| https | ```git clone https://github.com/dagster-io/project-dagster-university.git``` |

После клонирования проекта Dagster University перейди в каталог нужного курса внутри репозитория. Все курсы находятся в папке `dagster_university`.

Например, если ты проходишь Dagster Essentials, перейди в соответствующий каталог:

```bash
cd project-dagster-university/dagster_university/dagster_essentials
```

### Установка зависимостей

**uv**

Если [`uv`](https://docs.astral.sh/uv/) ещё не установлен, это можно сделать [несколькими способами](https://docs.astral.sh/uv/getting-started/installation/). Для установки зависимостей Python с помощью `uv` выполни следующую команду из каталога выбранного курса:

```bash
uv sync
```

Команда создаст виртуальное окружение и установит необходимые зависимости. Для активации созданного виртуального окружения используй соответствующую команду:

| ОС | Команда |
| --- | --- |
| Linux / macOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

---

**pip**

Для установки зависимостей Python с помощью [pip](https://pypi.org/project/pip/) выполни следующую команду из каталога выбранного курса:

```bash
python3 -m venv .venv
```

Команда создаст виртуальное окружение. Для его активации:

| ОС | Команда |
| --- | --- |
| Linux / macOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

Чтобы установить необходимые зависимости, выполни:

```bash
pip install -e ".[dev]"
```

{% /reading_section %}

{% reading_section mode="simple" %}

На своём компьютере установи Git, Python и uv. Клонируй учебный проект, перейди в каталог нужного курса и установи зависимости. Не смешивай окружения разных курсов.

**Примеры и практические шаги**

Эта инструкция поможет настроить Dagster на твоём компьютере. Если ты предпочитаешь проходить курс в GitHub Codespaces, воспользуйся [соответствующей инструкцией](/installation/set-up-codespace).

- **Установить Git.** Если Git ещё не установлен, обратись к [документации Git](https://github.com/git-guides/install-git).
- **Установить Python.** Для этого курса поддерживаются Python 3.10–3.13 (рекомендуется 3.12).
- **Установить менеджер пакетов.** Для управления пакетами Python мы рекомендуем [`uv`](https://docs.astral.sh/uv/), который используется и в самом Dagster.

### Клонирование проекта Dagster University

[Клонируй репозиторий GitHub](https://docs.github.com/en/repositories/creating-and-managing-repositories/cloning-a-repository). Команда зависит от выбранного способа клонирования: [SSH или HTTPS](https://graphite.dev/guides/git-clone-ssh-vs-https).

| Вариант | Команда |
| --- | --- |
| ssh | ```git clone git@github.com:dagster-io/project-dagster-university.git``` |
| https | ```git clone https://github.com/dagster-io/project-dagster-university.git``` |

После клонирования проекта Dagster University перейди в каталог нужного курса внутри репозитория. Все курсы находятся в папке `dagster_university`.

Например, если ты проходишь Dagster Essentials, перейди в соответствующий каталог:

```bash
cd project-dagster-university/dagster_university/dagster_essentials
```

### Установка зависимостей

**uv**

Если [`uv`](https://docs.astral.sh/uv/) ещё не установлен, это можно сделать [несколькими способами](https://docs.astral.sh/uv/getting-started/installation/). Для установки зависимостей Python с помощью `uv` выполни следующую команду из каталога выбранного курса:

```bash
uv sync
```

Команда создаст виртуальное окружение и установит необходимые зависимости. Для активации созданного виртуального окружения используй соответствующую команду:

| ОС | Команда |
| --- | --- |
| Linux / macOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

**pip**

Для установки зависимостей Python с помощью [pip](https://pypi.org/project/pip/) выполни следующую команду из каталога выбранного курса:

```bash
python3 -m venv .venv
```

Команда создаст виртуальное окружение. Для его активации:

| ОС | Команда |
| --- | --- |
| Linux / macOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

Чтобы установить необходимые зависимости, выполни:

```bash
pip install -e ".[dev]"
```

{% /reading_section %}

## Настройка Codespace {% #set-up-codespace %}

{% reading_section mode="original" %}

Вместо настройки локального окружения можно воспользоваться [GitHub Codespaces](https://github.com/features/codespaces). Это позволит проходить курс и редактировать код репозитория в облачном окружении.

### Создание GitHub Codespace

Для разных курсов Dagster University предусмотрены отдельные конфигурации Codespaces. При создании Codespace убедись, что выбрана конфигурация нужного курса.

1. Войди в аккаунт GitHub и перейди на [страницу Codespaces](https://github.com/codespaces).
2. В правом верхнем углу выбери «New Codespace».
3. Создай Codespace, используя следующие параметры.

    | Поле | Значение |
    |--- | --- |
    | Repository | dagster-io/project-dagster-university |
    | Branch | main |
    | Dev container configuration | Название нужного курса |
    | Region | US East |
    | Machine type | 2-core |

    ![Создание Codespace](/images/shared/codespaces/codespaces-create.png)

4. Нажми «Create codespace».

При первом создании Codespace запуск всех компонентов может занять некоторое время. Затем откроется интерактивный редактор с кодом всего репозитория Dagster University.

### Работа в Codespace

В терминале в нижней части IDE перейди в каталог нужного курса. Например, если ты проходишь Dagster Essentials, перейди в следующий каталог:

```bash
cd dagster_university/dagster_essentials
```

Чтобы убедиться, что всё работает, запусти пользовательский интерфейс Dagster.

```bash
dg dev
```

После запуска Dagster появится предложение открыть интерфейс в браузере. Нажми «Open in Browser».

![Запуск Dagster в Codespace](/images/shared/codespaces/codespaces-launch.png)

### Остановка GitHub Codespace

Обязательно останавливай Codespace, когда не используешь его. Согласно оригинальному курсу, GitHub предоставляет личным аккаунтам [120 ядро-часов в месяц](https://docs.github.com/en/billing/managing-billing-for-your-products/managing-billing-for-github-codespaces/about-billing-for-github-codespaces#monthly-included-storage-and-core-hours-for-personal-accounts).

![Остановка Codespace](/images/shared/codespaces/codespaces-stop.png)

{% /reading_section %}

{% reading_section mode="simple" %}

Codespace — удалённый компьютер с готовым редактором и терминалом. Выбери конфигурацию своего курса, запусти dg dev и открой интерфейс. Останови окружение после работы.

**Примеры и практические шаги**

Вместо настройки локального окружения можно воспользоваться [GitHub Codespaces](https://github.com/features/codespaces). Это позволит проходить курс и редактировать код репозитория в облачном окружении.

### Создание GitHub Codespace

Для разных курсов Dagster University предусмотрены отдельные конфигурации Codespaces. При создании Codespace убедись, что выбрана конфигурация нужного курса.

1. Войди в аккаунт GitHub и перейди на [страницу Codespaces](https://github.com/codespaces).
2. В правом верхнем углу выбери «New Codespace».
3. Создай Codespace, используя следующие параметры.

    | Поле | Значение |
    |--- | --- |
    | Repository | dagster-io/project-dagster-university |
    | Branch | main |
    | Dev container configuration | Название нужного курса |
    | Region | US East |
    | Machine type | 2-core |

    ![Создание Codespace](/images/shared/codespaces/codespaces-create.png)

4. Нажми «Create codespace».

### Работа в Codespace

В терминале в нижней части IDE перейди в каталог нужного курса. Например, если ты проходишь Dagster Essentials, перейди в следующий каталог:

```bash
cd dagster_university/dagster_essentials
```

Чтобы убедиться, что всё работает, запусти пользовательский интерфейс Dagster.

```bash
dg dev
```

После запуска Dagster появится предложение открыть интерфейс в браузере. Нажми «Open in Browser».

![Запуск Dagster в Codespace](/images/shared/codespaces/codespaces-launch.png)

### Остановка GitHub Codespace

Обязательно останавливай Codespace, когда не используешь его. Согласно оригинальному курсу, GitHub предоставляет личным аккаунтам [120 ядро-часов в месяц](https://docs.github.com/en/billing/managing-billing-for-your-products/managing-billing-for-github-codespaces/about-billing-for-github-codespaces#monthly-included-storage-and-core-hours-for-personal-accounts).

![Остановка Codespace](/images/shared/codespaces/codespaces-stop.png)

{% /reading_section %}

## Настройка проекта Dagster {% #3-set-up-dagster-project %}

{% reading_section mode="original" %}

Убедитесь, что всё работает:

1. Выполните `dagster dev` из каталога `dagster_university/dagster_and_dbt`.
2. Откройте интерфейс Dagster ([`http://localhost:3000`](http://localhost:3000/)) в браузере.
3. Нажмите **Catalog** (или **Assets** в старых версиях) на левой боковой панели, затем **View global asset lineage**, чтобы открыть граф ассетов. Убедитесь, что он соответствует изображению ниже.

   ![Граф ассетов в интерфейсе Dagster](/images/dagster-dbt/lesson-2/asset-graph.png)

4. Проверьте, что ассеты можно материализовать:
   1. Перейдите в **Overview > Jobs**.
   2. Выберите задание `trip_update_job`, затем нажмите **Materialize all...**.
   3. В диалоге выбора партиции материализуйте последнюю доступную в учебном наборе (`2023-03-01`). Начнётся запуск или backfill; ассеты должны успешно материализоваться.

{% /reading_section %}

{% reading_section mode="simple" %}

Создай проект Dagster в отдельном окружении, установи зависимости и проверь запуск. Сначала убедимся, что Python-часть работает без dbt.

**Примеры и практические шаги**

Убедитесь, что всё работает:

1. Выполните `dagster dev` из каталога `dagster_university/dagster_and_dbt`.
2. Откройте интерфейс Dagster ([`http://localhost:3000`](http://localhost:3000/)) в браузере.
3. Нажмите **Catalog** (или **Assets** в старых версиях) на левой боковой панели, затем **View global asset lineage**, чтобы открыть граф ассетов. Убедитесь, что он соответствует изображению ниже.

   ![Граф ассетов в интерфейсе Dagster](/images/dagster-dbt/lesson-2/asset-graph.png)

4. Проверьте, что ассеты можно материализовать:
   1. Перейдите в **Overview > Jobs**.
   2. Выберите задание `trip_update_job`, затем нажмите **Materialize all...**.
   3. В диалоге выбора партиции материализуйте последнюю доступную в учебном наборе (`2023-03-01`). Начнётся запуск или backfill; ассеты должны успешно материализоваться.

{% /reading_section %}

## Настройка проекта dbt {% #4-set-up-the-dbt-project %}

{% reading_section mode="original" %}

В клонированном репозитории есть проект dbt под названием `analytics`. В ходе курса вы будете добавлять в него модели dbt и видеть их в Dagster.

1. Перейдите в каталог проекта:

    ```bash
    cd dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics
    ```

2. Установите зависимости из пакетов dbt:

    ```bash
    dbt deps
    ```

3. Откройте каталог `analytics` в файловом менеджере или IDE. В нём должны быть следующие файлы — описания источников и начальные модели:

    - `models/sources/raw_taxis.yml`
    - `models/staging/staging.yml`
    - `models/staging/stg_trips.sql`
    - `models/staging/stg_zones.sql`

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь добавим SQL-проект и адаптер базы данных. dbt должен знать, где лежат модели и в какую базу записывать их результаты.

**Примеры и практические шаги**

В клонированном репозитории есть проект dbt под названием `analytics`. В ходе курса вы будете добавлять в него модели dbt и видеть их в Dagster.

1. Перейдите в каталог проекта:

    ```bash
    cd dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics
    ```

2. Установите зависимости из пакетов dbt:

    ```bash
    dbt deps
    ```

3. Откройте каталог `analytics` в файловом менеджере или IDE. В нём должны быть следующие файлы — описания источников и начальные модели:

    - `models/sources/raw_taxis.yml`
    - `models/staging/staging.yml`
    - `models/staging/stg_trips.sql`
    - `models/staging/stg_zones.sql`

{% /reading_section %}

## Файлы проекта dbt {% #5-dbt-project-files %}

{% reading_section mode="original" %}

Прежде чем развивать проект dbt, рассмотрим некоторые его файлы.

---

### dbt_project.yml

Согласно документации dbt:

> Каждому [проекту dbt](https://docs.getdbt.com/docs/build/projects) нужен файл `dbt_project.yml`: по нему dbt определяет, что каталог содержит проект dbt. В этом файле также находится важная информация, управляющая работой проекта.

Подробнее о `dbt_project.yml` — в [документации dbt](https://docs.getdbt.com/reference/dbt_project.yml).

---

### profiles.yml

Файл `profiles.yml` содержит параметры подключения к платформе данных — в нашем случае к базе DuckDB, которую мы будем использовать в курсе. На этом шаге мы настроим целевое окружение `dev`, указывающее на эту базу.

Перед началом работы учтите:

- **Не записывайте секреты непосредственно в этот файл!** Мы будем отправлять `profiles.yml` в git, что приведёт к их раскрытию. При настройке покажем, как использовать переменные окружения для безопасной передачи параметров подключения.
- **Мы создадим файл в каталоге `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics`, а не в рекомендованном dbt каталоге `.dbt`.** Это позволит:
    - Использовать в dbt те же переменные окружения, что и в Dagster.
    - Единообразно настраивать подключения по мере подключения новых участников к проекту.

#### Настройка profiles.yml

1. Перейдите в каталог `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics`.
2. Создайте в нём файл `profiles.yml`.
3. Скопируйте в него следующий код:

    ```yaml
    dagster_dbt_university:
      target: dev
      outputs:
        dev:
          type: duckdb
          path: '../../../{{ env_var("DUCKDB_DATABASE", "data/staging/data.duckdb") }}'
    ```

Этот код:

- Создаёт профиль `dagster_dbt_university`.
- Устанавливает `dev` как целевое окружение по умолчанию для этого профиля.
- Определяет одно целевое окружение: `dev`.
- Устанавливает `type` в `duckdb`.
- Задаёт `path` с помощью [макроса dbt](https://docs.getdbt.com/reference/dbt-jinja-functions/env_var), обращающегося к переменной окружения `DUCKDB_DATABASE` из файла `.env` проекта. Благодаря этому модели dbt строятся в той же базе DuckDB, в которой материализуются ассеты Dagster.

Переменная `DUCKDB_DATABASE` содержит путь относительно корня учебного проекта. Префикс `../../../` позволяет dbt правильно найти базу из каталога `analytics`.

{% /reading_section %}

{% reading_section mode="simple" %}

dbt_project.yml описывает проект и модели, profiles.yml — соединение с базой и окружения. Не смешивай настройку проекта с секретами доступа.

**Примеры и практические шаги**

### dbt_project.yml

Согласно документации dbt:

> Каждому [проекту dbt](https://docs.getdbt.com/docs/build/projects) нужен файл `dbt_project.yml`: по нему dbt определяет, что каталог содержит проект dbt. В этом файле также находится важная информация, управляющая работой проекта.

Подробнее о `dbt_project.yml` — в [документации dbt](https://docs.getdbt.com/reference/dbt_project.yml).

### profiles.yml

Перед началом работы учтите:

- **Не записывайте секреты непосредственно в этот файл!** Мы будем отправлять `profiles.yml` в git, что приведёт к их раскрытию. При настройке покажем, как использовать переменные окружения для безопасной передачи параметров подключения.
- **Мы создадим файл в каталоге `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics`, а не в рекомендованном dbt каталоге `.dbt`.** Это позволит:
    - Использовать в dbt те же переменные окружения, что и в Dagster.
    - Единообразно настраивать подключения по мере подключения новых участников к проекту.

#### Настройка profiles.yml

1. Перейдите в каталог `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics`.
2. Создайте в нём файл `profiles.yml`.
3. Скопируйте в него следующий код:

    ```yaml
    dagster_dbt_university:
      target: dev
      outputs:
        dev:
          type: duckdb
          path: '../../../{{ env_var("DUCKDB_DATABASE", "data/staging/data.duckdb") }}'
    ```

Этот код:

- Создаёт профиль `dagster_dbt_university`.
- Устанавливает `dev` как целевое окружение по умолчанию для этого профиля.
- Определяет одно целевое окружение: `dev`.
- Устанавливает `type` в `duckdb`.
- Задаёт `path` с помощью [макроса dbt](https://docs.getdbt.com/reference/dbt-jinja-functions/env_var), обращающегося к переменной окружения `DUCKDB_DATABASE` из файла `.env` проекта. Благодаря этому модели dbt строятся в той же базе DuckDB, в которой материализуются ассеты Dagster.

{% /reading_section %}

## Проверка установки dbt {% #6-verify-dbt-installation %}

{% reading_section mode="original" %}

Перед продолжением запустим проект dbt из командной строки и убедимся, что всё настроено правильно.

Из каталога `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics` выполните:

```bash
dbt build
```

Обе staging-модели должны успешно материализоваться и пройти тесты:

```bash
19:12:41  Running with dbt=1.9.3
19:12:42  Registered adapter: duckdb=1.9.2
19:12:43  Found 2 models, 2 data tests, 2 sources, 540 macros
19:12:43  
19:12:43  Concurrency: 1 threads (target='dev')
19:12:43  
19:12:43  1 of 4 START sql table model main.stg_trips .................................... [RUN]
19:12:49  1 of 4 OK created sql table model main.stg_trips ............................... [OK in 6.07s]
19:12:49  2 of 4 START sql table model main.stg_zones .................................... [RUN]
19:12:49  2 of 4 OK created sql table model main.stg_zones ............................... [OK in 0.03s]
19:12:49  3 of 4 START test accepted_values_stg_zones_borough__Manhattan__Bronx__Brooklyn__Queens__Staten_Island__EWR  [RUN]
19:12:49  3 of 4 PASS accepted_values_stg_zones_borough__Manhattan__Bronx__Brooklyn__Queens__Staten_Island__EWR  [PASS in 0.03s]
19:12:49  4 of 4 START test not_null_stg_zones_zone_id ................................... [RUN]
19:12:49  4 of 4 PASS not_null_stg_zones_zone_id ......................................... [PASS in 0.02s]
19:12:49  
19:12:49  Finished running 2 table models, 2 data tests in 0 hours 0 minutes and 6.28 seconds (6.28s).
19:12:49  
19:12:49  Completed successfully
19:12:49  
19:12:49  Done. PASS=4 WARN=0 ERROR=0 SKIP=0 TOTAL=4
```

{% /reading_section %}

{% reading_section mode="simple" %}

Прежде чем подключать оркестратор, проверь сам dbt: соединение, разбор проекта и запуск моделей. Так легче определить источник ошибки.

**Примеры и практические шаги**

Из каталога `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics` выполните:

```bash
dbt build
```

Обе staging-модели должны успешно материализоваться и пройти тесты:

```bash
19:12:41  Running with dbt=1.9.3
19:12:42  Registered adapter: duckdb=1.9.2
19:12:43  Found 2 models, 2 data tests, 2 sources, 540 macros
19:12:43  
19:12:43  Concurrency: 1 threads (target='dev')
19:12:43  
19:12:43  1 of 4 START sql table model main.stg_trips .................................... [RUN]
19:12:49  1 of 4 OK created sql table model main.stg_trips ............................... [OK in 6.07s]
19:12:49  2 of 4 START sql table model main.stg_zones .................................... [RUN]
19:12:49  2 of 4 OK created sql table model main.stg_zones ............................... [OK in 0.03s]
19:12:49  3 of 4 START test accepted_values_stg_zones_borough__Manhattan__Bronx__Brooklyn__Queens__Staten_Island__EWR  [RUN]
19:12:49  3 of 4 PASS accepted_values_stg_zones_borough__Manhattan__Bronx__Brooklyn__Queens__Staten_Island__EWR  [PASS in 0.03s]
19:12:49  4 of 4 START test not_null_stg_zones_zone_id ................................... [RUN]
19:12:49  4 of 4 PASS not_null_stg_zones_zone_id ......................................... [PASS in 0.02s]
19:12:49  
19:12:49  Finished running 2 table models, 2 data tests in 0 hours 0 minutes and 6.28 seconds (6.28s).
19:12:49  
19:12:49  Completed successfully
19:12:49  
19:12:49  Done. PASS=4 WARN=0 ERROR=0 SKIP=0 TOTAL=4
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
