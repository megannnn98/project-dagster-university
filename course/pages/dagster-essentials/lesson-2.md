---
title: 'Урок 2: Требования и установка'
module: 'dagster_essentials'
lesson: '2'
---

# Урок 2: Требования и установка

[К оглавлению курса](/dagster-essentials)

## Содержание

- [Требования](#requirements)
- [Локальная настройка](#set-up-local)
- [Настройка Codespace](#set-up-codespace)
- [Файлы проекта](#3-project-files)

## Требования {% #requirements %}

Это интерактивный курс, в котором ты будешь писать код. Для прохождения курса можно запускать проект локально на своём компьютере или работать с кодом в GitHub Codespaces, где все необходимые компоненты уже будут настроены.

***Достаточно выполнить настройку для одного из вариантов. Второй можно пропустить:***

- [Локальная разработка](/dagster-essentials/lesson-2#set-up-local)
- [GitHub Codespaces](/dagster-essentials/lesson-2#set-up-codespace)

## Локальная настройка {% #set-up-local %}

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

## Настройка Codespace {% #set-up-codespace %}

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

## Файлы проекта {% #3-project-files %}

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
- Файл, в котором основные метаданные пакета задаются статически, независимо от инструментов. В файле есть раздел `tool.dagster`, ссылающийся на модуль Python, определения Dagster в котором доступны на верхнем уровне. Благодаря этому можно использовать команду `dagster dev` без параметров для загрузки кода Dagster.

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

[← Урок 1: Введение](/dagster-essentials/lesson-1) · [К оглавлению курса](/dagster-essentials) · [Урок 3: Программно определяемые ассеты (SDA) →](/dagster-essentials/lesson-3)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
