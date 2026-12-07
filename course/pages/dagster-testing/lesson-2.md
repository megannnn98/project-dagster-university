---
title: "Урок 2: Требования и установка"
module: dagster_testing
lesson: "2"
readingMode: true
---

# Урок 2: Требования и установка

[К оглавлению курса](/dagster-testing)

## Содержание

- [Требования](#requirements)
- [Локальная настройка](#set-up-local)
- [Настройка Codespace](#set-up-codespace)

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

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
