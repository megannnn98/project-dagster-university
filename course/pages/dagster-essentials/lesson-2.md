---
title: 'Урок 2: Требования и установка'
module: 'dagster_essentials'
lesson: '2'
readingMode: true
---

# Урок 2: Требования и установка

[К оглавлению курса](/dagster-essentials)

## Содержание

- [Требования](#requirements)
- [Локальная настройка](#set-up-local)
- [Настройка Codespace](#set-up-codespace)
- [Файлы проекта](#3-project-files)

## Требования {% #requirements %}

{% reading_section mode="original" %}

Это интерактивный курс, в котором ты будешь писать код. Для прохождения курса можно запускать проект локально на своём компьютере или работать с кодом в GitHub Codespaces, где все необходимые компоненты уже будут настроены.

***Достаточно выполнить настройку для одного из вариантов. Второй можно пропустить:***

- [Локальная разработка](/dagster-essentials/lesson-2#set-up-local)
- [GitHub Codespaces](/dagster-essentials/lesson-2#set-up-codespace)

{% /reading_section %}

{% reading_section mode="simple" %}

Для курса нужна среда, в которой можно запускать Python и сервер Dagster. Есть два пути. Если работаешь на своём компьютере, установишь зависимости один раз и получишь полный контроль над файлами. Если не хочется возиться с установкой, GitHub Codespaces даст готовую удалённую среду с терминалом и редактором.

Выбери один вариант — выполнять оба не нужно.

{% /reading_section %}

## Локальная настройка {% #set-up-local %}

{% reading_section mode="original" %}

Эта инструкция поможет настроить Dagster на твоём компьютере. Если ты предпочитаешь проходить курс в GitHub Codespaces, воспользуйся [соответствующей инструкцией](/dagster-essentials/lesson-2#set-up-codespace).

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

Сначала подготовь три вещи: Git для скачивания репозитория, Python 3.10–3.13 (лучше 3.12) и uv для установки Python-пакетов. Затем клонируй учебный проект. Рабочая директория важна: команды нужно выполнять из каталога dagster_essentials, иначе uv и Dagster могут не найти настройки проекта.

После установки зависимостей и активации окружения выполни dg dev и открой адрес, который он напечатает. Если интерфейс открылся, окружение работает; дальше будем писать ассеты.

**Практические материалы**

| Вариант | Команда |
| --- | --- |
| ssh | ```git clone git@github.com:dagster-io/project-dagster-university.git``` |
| https | ```git clone https://github.com/dagster-io/project-dagster-university.git``` |

```bash
cd project-dagster-university/dagster_university/dagster_essentials
```

```bash
uv sync
```

| ОС | Команда |
| --- | --- |
| Linux / macOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

```bash
python3 -m venv .venv
```

| ОС | Команда |
| --- | --- |
| Linux / macOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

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

Codespace — компьютер для разработки в облаке GitHub. Вместо установки Python на свой ПК открываешь удалённый редактор и работаешь в его терминале. Создай Codespace для учебного репозитория с настройками из инструкции, дождись подготовки окружения и запусти Dagster из каталога учебного проекта.

Вкладка Ports позволяет открыть веб-интерфейс сервера. Закончив работу, останови Codespace, чтобы он не расходовал доступное время. Для конфигурации выбери dagster-io/project-dagster-university, ветку main, контейнер Dagster Essentials, US East и 2-core.

**Практические материалы**

| Поле | Значение |
|--- | --- |
| Repository | dagster-io/project-dagster-university |
| Branch | main |
| Dev container configuration | Название нужного курса |
| Region | US East |
| Machine type | 2-core |

![Создание Codespace](/images/shared/codespaces/codespaces-create.png)

```bash
cd dagster_university/dagster_essentials
```

```bash
dg dev
```

![Запуск Dagster в Codespace](/images/shared/codespaces/codespaces-launch.png)

![Остановка Codespace](/images/shared/codespaces/codespaces-stop.png)

{% /reading_section %}

## Файлы проекта {% #3-project-files %}

{% reading_section mode="original" %}

Рассмотрим файлы курса Dagster Essentials. Каталог `dagster_university/dagster_essentials` должен выглядеть примерно так:

```bash
dagster_university/dagster_essentials
.
├── .env
├── dagster_cloud.yaml
├── data
├── Makefile
├── pyproject.toml
├── pytest.ini
├── README.md
├── src
│   └── dagster_essentials
│       ├── __init__.py
│       ├── completed
│       ├── definitions.py
│       └── defs
│           ├── __init__.py
│           └── assets
│               ├── __init__.py
│               └── constants.py
├── tests
└── uv.lock
```

**Пока мы рассмотрим только несколько файлов**, но в следующих уроках подробнее познакомимся с остальными.

Столбцы следующей таблицы:

- **Файл/каталог** — имя файла или каталога.
- **Контекст** — причина, по которой файл или каталог присутствует в проекте:
  - **Dagster** — встречается в каждом проекте Dagster.
  - **Dagster U** — относится именно к проекту, который ты будешь создавать в ходе Dagster University.
  - **Python** — настоятельно рекомендуется в соответствии с практиками разработки ПО и Python, но технически не обязателен для Dagster.
- **Описание** — что содержит файл или каталог и для чего используется.

{% table %}

- Файл/каталог {% width="20%" %}
- Контекст {% width="10%" %}
- Описание

---

- `README.md`
- Python
- Описание проекта Dagster и руководство по началу работы.

---

- `dagster_essentials/`
- Dagster U
- Содержит файлы, с которыми мы будем работать в ходе курса.

---

- `src/dagster_essentials/completed/`
- Dagster U
- Готовый код для каждого урока курса.

---

- `src/tests/`
- Dagster U
- Модуль Python, содержащий модульные тесты готового кода.

---

- `data/`
- Dagster U
- В этом каталоге и его подкаталогах будут храниться ассеты данных, создаваемые в ходе курса. В рабочей среде для этого можно использовать, например, Amazon S3 или хранилище данных.

---

- `.env`
- Python
- Текстовый файл с предварительно настроенными переменными окружения. Подробнее рассмотрим его в уроке 6, когда будем подключаться к внешним сервисам.

---

- `pyproject.toml`
- Python
- Файл, в котором основные метаданные пакета задаются статически, независимо от инструментов. В файле есть раздел `tool.dagster`, ссылающийся на модуль Python, в котором Definitions доступны на верхнем уровне. Благодаря этому можно использовать команду `dagster dev` без параметров для загрузки кода Dagster.

---

- `pytest.ini`
- Python
- Конфигурационный файл pytest, в котором задаются параметры тестирования: опции командной строки, маркеры и настройки плагинов.

---

- `uv.lock`
- Python
- Файл, используемый менеджером пакетов uv для фиксации зависимостей, аналогично `poetry.lock` или `requirements.txt`. Он обеспечивает воспроизводимость установки.

{% /table %}

Подробнее о других файлах проекта можно прочитать в [справочнике по структуре проекта в документации Dagster](https://docs.dagster.io/guides/build/projects/project-structure/project-overview).

---

{% /reading_section %}

{% reading_section mode="simple" %}

Не пытайся запомнить сразу весь репозиторий. Нас интересуют три места: src/dagster_essentials — код проекта, data — результаты работы пайплайна, pyproject.toml — настройки и зависимости. В src/dagster_essentials/completed лежат готовые варианты уроков, а src/tests содержит тесты.

Файл .env пригодится для параметров окружения, uv.lock фиксирует зависимости, pytest.ini содержит настройки тестирования. README подсказывает порядок запуска. Не путай описание ассета в Python с данными самого ассета на диске.

**Практические материалы**

```bash
dagster_university/dagster_essentials
.
├── .env
├── dagster_cloud.yaml
├── data
├── Makefile
├── pyproject.toml
├── pytest.ini
├── README.md
├── src
│   └── dagster_essentials
│       ├── __init__.py
│       ├── completed
│       ├── definitions.py
│       └── defs
│           ├── __init__.py
│           └── assets
│               ├── __init__.py
│               └── constants.py
├── tests
└── uv.lock
```

{% table %}

- Файл/каталог {% width="20%" %}
- Контекст {% width="10%" %}
- Описание

---

- `README.md`
- Python
- Описание проекта Dagster и руководство по началу работы.

---

- `dagster_essentials/`
- Dagster U
- Содержит файлы, с которыми мы будем работать в ходе курса.

---

- `src/dagster_essentials/completed/`
- Dagster U
- Готовый код для каждого урока курса.

---

- `src/tests/`
- Dagster U
- Модуль Python, содержащий модульные тесты готового кода.

---

- `data/`
- Dagster U
- В этом каталоге и его подкаталогах будут храниться ассеты данных, создаваемые в ходе курса. В рабочей среде для этого можно использовать, например, Amazon S3 или хранилище данных.

---

- `.env`
- Python
- Текстовый файл с предварительно настроенными переменными окружения. Подробнее рассмотрим его в уроке 6, когда будем подключаться к внешним сервисам.

---

- `pyproject.toml`
- Python
- Файл, в котором основные метаданные пакета задаются статически, независимо от инструментов. В файле есть раздел `tool.dagster`, ссылающийся на модуль Python, в котором Definitions доступны на верхнем уровне. Благодаря этому можно использовать команду `dagster dev` без параметров для загрузки кода Dagster.

---

- `pytest.ini`
- Python
- Конфигурационный файл pytest, в котором задаются параметры тестирования: опции командной строки, маркеры и настройки плагинов.

---

- `uv.lock`
- Python
- Файл, используемый менеджером пакетов uv для фиксации зависимостей, аналогично `poetry.lock` или `requirements.txt`. Он обеспечивает воспроизводимость установки.

{% /table %}

{% /reading_section %}

[← Урок 1: Введение](/dagster-essentials/lesson-1) · [К оглавлению курса](/dagster-essentials) · [Урок 3: Программно определяемые ассеты (SDA) →](/dagster-essentials/lesson-3)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
