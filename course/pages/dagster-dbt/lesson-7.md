---
title: "Урок 7: Развёртывание в production"
module: dbt_dagster
lesson: "7"
readingMode: true
---

# Урок 7: Развёртывание в production

[К оглавлению курса](/dagster-dbt)

## Содержание

- [Обзор](#1-overview)
- [Отправка проекта на GitHub](#2-pushing-the-project-to-github)
- [Настройка Dagster+](#3-setting-up-dagster-cloud)
- [Создание манифеста при развёртывании](#4-creating-the-manifest-during-deployment)
- [Подготовка к успешному запуску](#5-preparing-for-a-successful-run)
- [Использование dbt Cloud](#6-using-dbt-cloud)

## Обзор {% #1-overview %}

{% reading_section mode="original" %}

Теперь у вас есть объединённый проект Dagster и dbt. Вы научились загружать модели dbt как ассеты Dagster, создавать зависимости, добавлять партиции, выполнять пайплайн и отслеживать его через интерфейс Dagster.

В этом уроке подготовим проект к работе в локальном окружении и production. Рассмотрим особенности включения проекта dbt в развёртывание Dagster.

Вы отправите проект на GitHub и настроите CI/CD с учётом dbt. Для примера используем Dagster+, позволяющий пройти единый процесс развёртывания; общие принципы применимы и к другим способам размещения Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Пора перенести проект с ноутбука в production. Нужно подготовить код, зависимости, манифест и настройки соединений.

{% /reading_section %}

## Отправка проекта на GitHub {% #2-pushing-the-project-to-github %}

{% reading_section mode="original" %}

В этом уроке используем GitHub, поскольку Dagster+ имеет встроенную интеграцию с ним для быстрого развёртывания. Аналогичный процесс можно организовать с другой системой размещения репозиториев. Работать через командную строку или GitHub Desktop — на ваш выбор.

У клонированного учебного проекта уже есть история git. Создадим для своей работы отдельный репозиторий:

1. Создайте репозиторий на GitHub и клонируйте его на компьютер.
2. Скопируйте содержимое `project-dagster-university/dagster_university/dagster_and_dbt/` в корень нового репозитория. Например: `cp -R ~/project-dagster-university/dagster_university/dagster_and_dbt/* ~/my-dagster-and-dbt-repo/`.
3. Скопируйте `.gitignore` из репозитория Dagster University, чтобы не закоммитить переменные окружения или большой файл DuckDB. Например: `cp ~/project-dagster-university/.gitignore ~/my-dagster-and-dbt-repo/`.
4. Отправьте код проекта в ветку `main` нового репозитория на GitHub.

{% callout %}
> 💡 **Важно:** убедитесь, что файл `.env` не попал в коммит. Он должен исключаться через `.gitignore`; проверьте это перед отправкой конфиденциальных данных.
{% /callout %}

{% /reading_section %}

{% reading_section mode="simple" %}

Deployment должен брать код из воспроизводимого источника. Отправь проект в GitHub, исключив секреты и временные файлы.

**Примеры и практические шаги**

У клонированного учебного проекта уже есть история git. Создадим для своей работы отдельный репозиторий:

1. Создайте репозиторий на GitHub и клонируйте его на компьютер.
2. Скопируйте содержимое `project-dagster-university/dagster_university/dagster_and_dbt/` в корень нового репозитория. Например: `cp -R ~/project-dagster-university/dagster_university/dagster_and_dbt/* ~/my-dagster-and-dbt-repo/`.
3. Скопируйте `.gitignore` из репозитория Dagster University, чтобы не закоммитить переменные окружения или большой файл DuckDB. Например: `cp ~/project-dagster-university/.gitignore ~/my-dagster-and-dbt-repo/`.
4. Отправьте код проекта в ветку `main` нового репозитория на GitHub.

{% callout %}
> 💡 **Важно:** убедитесь, что файл `.env` не попал в коммит. Он должен исключаться через `.gitignore`; проверьте это перед отправкой конфиденциальных данных.
{% /callout %}

{% /reading_section %}

## Настройка Dagster+ {% #3-setting-up-dagster-cloud %}

{% reading_section mode="original" %}

Проект готов на GitHub — перейдём к Dagster+. Для простоты используем [Serverless-развёртывание](https://docs.dagster.io/dagster-plus/deployment/serverless): управление инфраструктурой берёт на себя Dagster Labs.

1. Зарегистрируйте [пробную учётную запись Dagster+](https://dagster.cloud/signup). В оригинале курса предлагается отдельная учётная запись даже при наличии существующей. Там также указано, что пробный период начинается автоматически, а списания после него требуют добавленной банковской карты; актуальные условия проверьте при регистрации.
2. Завершите регистрацию: создайте организацию и заполните профиль.
3. При выборе типа развёртывания нажмите **Serverless**.
4. Выберите **Import a Dagster project**:
    1. В **Git scope** укажите аккаунт или организацию GitHub, где находится проект.

       {% callout %}
       > 💡 **Нужного аккаунта или организации нет в списке?** Возможно, сначала нужно установить GitHub-приложение Dagster+. Нажмите **+ Add account or organization**, завершите настройку на GitHub и вернитесь в Dagster+. Для установки в организацию компании может потребоваться согласование её администратора GitHub.
       {% /callout %}

    2. В **Repository** выберите репозиторий проекта Dagster.
    3. Нажмите **Deploy**. Развёртывание может занять несколько минут.

---

### Что происходит при развёртывании кода в Dagster+

- В окружении `prod` создаётся code location для репозитория.
- В репозиторий добавляются два файла GitHub Actions:
    - `.github/workflows/deploy.yml` настраивает непрерывное развёртывание (CD). При изменении ветки `main` workflow собирает проект Dagster и развёртывает его в Dagster+.
    - `.github/workflows/branch_deployments.yml` включает [Branch Deployments](https://docs.dagster.io/deployment/dagster-plus/deploying-code/branch-deployments): отдельные проверочные окружения кода для pull request. В этом уроке они не используются, но их можно изучить отдельно.

---

### Проверка состояния развёртывания

Процесс завершился, но развёртывание не удалось. В журнале GitHub Actions, на шаге **Python Executable Deploy**, можно увидеть такую ошибку:

```yaml
Error: Some locations failed to load after being synced by the agent:
Error loading dagster_university: {'__typename': 'PythonError', 'message': "FileNotFoundError: [Errno 2] No such file or directory: '/venvs/3eca07cc1eb5/lib/python3.8/site-packages/working_directory/root/analytics/target/manifest.json'\n" ...
```

Dagster не нашёл манифест dbt. В следующем разделе исправим это.

{% /reading_section %}

{% reading_section mode="simple" %}

Dagster+ загрузит code location из развёрнутого проекта. Проверь состояние deployment прежде, чем материализовать ассеты.

**Примеры и практические шаги**

Проект готов на GitHub — перейдём к Dagster+. Для простоты используем [Serverless-развёртывание](https://docs.dagster.io/dagster-plus/deployment/serverless): управление инфраструктурой берёт на себя Dagster Labs.

1. Зарегистрируйте [пробную учётную запись Dagster+](https://dagster.cloud/signup). В оригинале курса предлагается отдельная учётная запись даже при наличии существующей. Там также указано, что пробный период начинается автоматически, а списания после него требуют добавленной банковской карты; актуальные условия проверьте при регистрации.
2. Завершите регистрацию: создайте организацию и заполните профиль.
3. При выборе типа развёртывания нажмите **Serverless**.
4. Выберите **Import a Dagster project**:
    1. В **Git scope** укажите аккаунт или организацию GitHub, где находится проект.

       {% callout %}
       > 💡 **Нужного аккаунта или организации нет в списке?** Возможно, сначала нужно установить GitHub-приложение Dagster+. Нажмите **+ Add account or organization**, завершите настройку на GitHub и вернитесь в Dagster+. Для установки в организацию компании может потребоваться согласование её администратора GitHub.
       {% /callout %}

    2. В **Repository** выберите репозиторий проекта Dagster.
    3. Нажмите **Deploy**. Развёртывание может занять несколько минут.

### Что происходит при развёртывании кода в Dagster+

- В окружении `prod` создаётся code location для репозитория.
- В репозиторий добавляются два файла GitHub Actions:
    - `.github/workflows/deploy.yml` настраивает непрерывное развёртывание (CD). При изменении ветки `main` workflow собирает проект Dagster и развёртывает его в Dagster+.
    - `.github/workflows/branch_deployments.yml` включает [Branch Deployments](https://docs.dagster.io/deployment/dagster-plus/deploying-code/branch-deployments): отдельные проверочные окружения кода для pull request. В этом уроке они не используются, но их можно изучить отдельно.

### Проверка состояния развёртывания

Процесс завершился, но развёртывание не удалось. В журнале GitHub Actions, на шаге **Python Executable Deploy**, можно увидеть такую ошибку:

```yaml
Error: Some locations failed to load after being synced by the agent:
Error loading dagster_university: {'__typename': 'PythonError', 'message': "FileNotFoundError: [Errno 2] No such file or directory: '/venvs/3eca07cc1eb5/lib/python3.8/site-packages/working_directory/root/analytics/target/manifest.json'\n" ...
```

{% /reading_section %}

## Создание манифеста при развёртывании {% #4-creating-the-manifest-during-deployment %}

{% reading_section mode="original" %}

На предыдущем шаге Dagster не нашёл манифест, необходимый для представления моделей dbt как ассетов. При локальной разработке мы создавали его через `dbt parse` в третьем уроке, затем автоматизировали подготовку методом `DbtProject.prepare_if_dev` в четвёртом. При развёртывании манифест тоже нужно создавать. Для автоматизации используем CI/CD.

Это требуется и при самостоятельном размещении Dagster, и в Dagster+. Исходный workflow `deploy.yml` в Dagster+ ещё не учитывает, что вместе с Dagster нужно развёртывать проект dbt.

CI/CD работает в новом окружении, поэтому перед созданием манифеста необходимо установить dbt и остальные зависимости.

Добавим в GitHub Actions шаг подготовки `manifest.json` с помощью команды `dagster-dbt project prepare-and-package` из пакета `dagster_dbt`.

1. Получите последние изменения проекта (`git fetch && git pull`) и откройте каталог `.github/workflows`.
2. Откройте `deploy.yml`.
3. Найдите шаг `Checkout for Python Executable Deploy` (в исходном примере примерно строка 38).
4. После него добавьте:

    ```yaml
    - name: Prepare DBT project for deployment
      if: steps.prerun.outputs.result == 'pex-deploy'
      run: |
        python -m pip install pip --upgrade
        cd project-repo
        pip install . --upgrade --upgrade-strategy eager
        dagster-dbt project prepare-and-package --file dagster_and_dbt/project.py
      shell: bash
    ```

Этот шаг:

1. Называется `Prepare DBT project for deployment`.
2. Обновляет установщик пакетов Python `pip`.
3. Переходит в каталог `project-repo`.
4. Устанавливает проект и обновляет зависимости.
5. Подготавливает манифест командой `dagster-dbt project prepare-and-package`, передавая файл с объектом `DbtProject`.

**Путь в исходном примере устарел:** в текущей структуре учебного проекта объект находится в `src/dagster_and_dbt/defs/project.py`. В своём workflow замените значение `--file` на этот путь. Приведённый выше исходный блок сохранён для сопоставления с оригиналом.

После отправки изменений GitHub автоматически запустит обновлённый workflow. При правильной подготовке манифеста проект будет развёрнут в Dagster+, а модели появятся в графе ассетов:

![Модели dbt в графе ассетов Dagster+](/images/dagster-dbt/lesson-7/asset-graph.png)

### Если возникли проблемы

Dagster+ Serverless поддерживает разные способы развёртывания. В этом примере изменён процесс Fast Deploys с PEX (Python Executable).

**Если сообщение об ошибке предлагает отключить Fast Deploys**, учтите: условный шаг подготовки dbt из примера тогда будет пропущен. При возможности сохраните Fast Deploys либо адаптируйте подготовку dbt к выбранному способу сборки.

**Если локально всё работает**, проверьте, совпадают ли пути создания и поиска манифеста в локальном окружении и production.

Если нужна помощь, обратитесь в канал `#dagster-university` сообщества Dagster в [Slack](https://dagster.io/slack).

{% /reading_section %}

{% reading_section mode="simple" %}

Манифест нужен уже при загрузке Definitions. Генерируй его при сборке приложения, используя ту же версию проекта dbt.

**Примеры и практические шаги**

Добавим в GitHub Actions шаг подготовки `manifest.json` с помощью команды `dagster-dbt project prepare-and-package` из пакета `dagster_dbt`.

1. Получите последние изменения проекта (`git fetch && git pull`) и откройте каталог `.github/workflows`.
2. Откройте `deploy.yml`.
3. Найдите шаг `Checkout for Python Executable Deploy` (в исходном примере примерно строка 38).
4. После него добавьте:

    ```yaml
    - name: Prepare DBT project for deployment
      if: steps.prerun.outputs.result == 'pex-deploy'
      run: |
        python -m pip install pip --upgrade
        cd project-repo
        pip install . --upgrade --upgrade-strategy eager
        dagster-dbt project prepare-and-package --file dagster_and_dbt/project.py
      shell: bash
    ```

Этот шаг:

1. Называется `Prepare DBT project for deployment`.
2. Обновляет установщик пакетов Python `pip`.
3. Переходит в каталог `project-repo`.
4. Устанавливает проект и обновляет зависимости.
5. Подготавливает манифест командой `dagster-dbt project prepare-and-package`, передавая файл с объектом `DbtProject`.

После отправки изменений GitHub автоматически запустит обновлённый workflow. При правильной подготовке манифеста проект будет развёрнут в Dagster+, а модели появятся в графе ассетов:

![Модели dbt в графе ассетов Dagster+](/images/dagster-dbt/lesson-7/asset-graph.png)

### Если возникли проблемы

**Если локально всё работает**, проверьте, совпадают ли пути создания и поиска манифеста в локальном окружении и production.

Если нужна помощь, обратитесь в канал `#dagster-university` сообщества Dagster в [Slack](https://dagster.io/slack).

{% /reading_section %}

## Подготовка к успешному запуску {% #5-preparing-for-a-successful-run %}

{% reading_section mode="original" %}

{% callout %}
>💡 **Этот раздел необязателен.** Цель урока — научиться развёртывать проект в Dagster+ — достигнута на предыдущем шаге. Для выполнения пайплайна понадобятся внешние сервисы; вы можете предпочесть другие, поэтому этот раздел вынесен отдельно.
{% /callout %}

В прошлых уроках вы добавляли примеры в локальный проект, материализовали ассеты и сохраняли результаты в локальной базе DuckDB.

Настройка production сложнее. Здесь разберём изменения в пайплайне, необходимые для успешного запуска, предполагая, что внешние хранилища уже настроены и готовы к работе. Сам процесс их создания в раздел не входит.

---

### Обзор развёртывания

Для чтения и записи ассетов в production используем:

- **Amazon S3** вместо локальной файловой системы. В оригинале предполагается небольшой объём данных, укладывающийся в бесплатный тариф AWS; актуальные лимиты и стоимость зависят от условий вашего аккаунта. Пример настройки бакета — в [этом руководстве](https://www.gormanalysis.com/blog/connecting-to-aws-s3-with-python/).
- **MotherDuck** вместо локальной базы DuckDB, в том числе для запросов к данным в S3. Это облачное хранилище данных; в оригинале предлагается бесплатный вариант регистрации. Настройка описана в [документации](https://motherduck.com/docs/getting-started), а подключение S3 — в [отдельном руководстве](https://motherduck.com/docs/integrations/amazon-s3).

В начальном проекте уже есть логика переключения локальных и облачных хранилищ и путей. Переменная окружения `DAGSTER_ENVIRONMENT=prod` включает пути и ресурсы production.

Перед запуском в Dagster+ нужно:

1. Настроить бакет S3 для скачиваемых и создаваемых файлов ассетов.
2. Создать аккаунт MotherDuck для замены локальной базы DuckDB.
3. Настроить в MotherDuck доступ к бакету S3 с помощью учётных данных AWS с нужными правами.
4. Добавить целевое окружение production в проект dbt.
5. Добавить в Dagster+ переменные окружения с параметрами AWS и токеном MotherDuck.

Далее рассмотрим шаги 4 и 5.

---

### Целевое окружение production в profiles.yml

Добавим второе целевое окружение в профиль `dagster_dbt_university` файла `analytics/profiles.yml`. [Target в dbt](https://docs.getdbt.com/docs/core/connect-data-platform/connection-profiles#understanding-targets-in-profiles) описывает подключение к хранилищу данных. До сих пор это была локальная база DuckDB.

Чтобы разделить разработку и production, добавьте `prod`:

```yaml
dagster_dbt_university:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: '../../../{{ env_var("DUCKDB_DATABASE", "data/staging/data.duckdb") }}'
    prod:
      type: duckdb
      path: '{{ env_var("DUCKDB_DATABASE", "") }}'
```

MotherDuck использует DuckDB, поэтому тип подключения `prod` тоже будет `duckdb`. Сохраните файл и закоммитьте его.

**Примечание:** dbt поддерживает и другие платформы, но учебный проект рассчитан на DuckDB. Настройки другого `type` будут отличаться. Примеры — в [документации dbt](https://docs.getdbt.com/docs/supported-data-platforms).

---

### Целевое окружение prod в DbtProject

Обновим объект `DbtProject` в `src/dagster_and_dbt/defs/project.py`, чтобы выбирать target через переменную окружения.

1. В `.env` задайте `DBT_TARGET=dev`:

   ```python
   DBT_TARGET=dev
   ```

2. В начало `project.py` добавьте импорт `os`:

   ```python
   import os
   ```

3. При инициализации `DbtProject` задайте target из переменной окружения:

```python
dbt_project = DbtProject(
   project_dir=Path(__file__).joinpath("../..", "analytics").resolve(),
   target=os.getenv("DBT_TARGET")
)
```

---

### Целевое окружение prod в deploy.yml

В `.github/workflows/deploy.yml` укажите `DBT_TARGET=prod`, чтобы при подготовке проекта в GitHub Actions dbt использовал нужное подключение.

Найдите раздел переменных окружения (в оригинале примерно строка 12) и добавьте значение:

```bash
env:
  DAGSTER_CLOUD_URL: ${{ secrets.DAGSTER_CLOUD_ORGANIZATION }}
  DAGSTER_CLOUD_API_TOKEN: ${{ secrets.DAGSTER_CLOUD_API_TOKEN }}
  ENABLE_FAST_DEPLOYS: 'true'
  PYTHON_VERSION: '3.12'
  DAGSTER_CLOUD_FILE: 'dagster_cloud.yaml'
  DBT_TARGET: 'prod'
```

Сохраните файл, закоммитьте и отправьте изменения в удалённый репозиторий.

---

### Переменные окружения в Dagster+

При локальной работе переменные были доступны через `.env`. В новом окружении их нужно настроить заново.

#### Необходимые переменные

{% table %}

- Переменная {% width="30%" %}
- Описание

---

- `DUCKDB_DATABASE`
- Строка подключения MotherDuck с сервисным токеном: `md:?motherduck_token=<insert_token_here>`. Подробнее — в [документации MotherDuck](https://motherduck.com/docs/authenticating-to-motherduck/#authentication-using-a-service-token).

---

- `DAGSTER_ENVIRONMENT`
- Установите `prod`. Используется ресурсами и константами проекта.

---

- `DBT_TARGET`
- Установите `prod`. Указывает проекту и ресурсу dbt, какое целевое окружение использовать.

---

- `AWS_ACCESS_KEY_ID`
- Идентификатор ключа доступа AWS с правами на нужный бакет S3.

---

- `AWS_SECRET_ACCESS_KEY`
- Секретный ключ доступа AWS, соответствующий этому идентификатору.

---

- `AWS_REGION`
- Регион, в котором находится бакет S3.

---

- `S3_BUCKET_PREFIX`
- URI бакета S3 для данных такси. Значение по умолчанию в примере — `"s3://dagster-university/"`; укажите свой бакет.

{% /table %}

#### Создание переменных окружения

1. В интерфейсе Dagster+ откройте **Deployment > Environment variables**.
2. Нажмите **Add environment variable** справа.
3. В окне **Create environment variable** заполните:
    1. **Name** — имя переменной, например `DUCKDB_DATABASE`.
    2. **Value** — её значение.
    3. **Code location scope** — снимите **All code locations** и выберите только code location учебного проекта.
4. Нажмите **Save**.

Повторите действия для всех переменных.

---

### Запуск пайплайна

Теперь пайплайн готов к выполнению в production. Откройте граф ассетов, нажмите **Materialize all** и наблюдайте за запуском.

{% /reading_section %}

{% reading_section mode="simple" %}

Development и production могут обращаться к разным базам. Согласуй target в профиле, DbtProject и deployment; секреты передавай через переменные окружения.

**Примеры и практические шаги**

{% callout %}
>💡 **Этот раздел необязателен.** Цель урока — научиться развёртывать проект в Dagster+ — достигнута на предыдущем шаге. Для выполнения пайплайна понадобятся внешние сервисы; вы можете предпочесть другие, поэтому этот раздел вынесен отдельно.
{% /callout %}

### Обзор развёртывания

Для чтения и записи ассетов в production используем:

- **Amazon S3** вместо локальной файловой системы. В оригинале предполагается небольшой объём данных, укладывающийся в бесплатный тариф AWS; актуальные лимиты и стоимость зависят от условий вашего аккаунта. Пример настройки бакета — в [этом руководстве](https://www.gormanalysis.com/blog/connecting-to-aws-s3-with-python/).
- **MotherDuck** вместо локальной базы DuckDB, в том числе для запросов к данным в S3. Это облачное хранилище данных; в оригинале предлагается бесплатный вариант регистрации. Настройка описана в [документации](https://motherduck.com/docs/getting-started), а подключение S3 — в [отдельном руководстве](https://motherduck.com/docs/integrations/amazon-s3).

Перед запуском в Dagster+ нужно:

1. Настроить бакет S3 для скачиваемых и создаваемых файлов ассетов.
2. Создать аккаунт MotherDuck для замены локальной базы DuckDB.
3. Настроить в MotherDuck доступ к бакету S3 с помощью учётных данных AWS с нужными правами.
4. Добавить целевое окружение production в проект dbt.
5. Добавить в Dagster+ переменные окружения с параметрами AWS и токеном MotherDuck.

### Целевое окружение production в profiles.yml

Добавим второе целевое окружение в профиль `dagster_dbt_university` файла `analytics/profiles.yml`. [Target в dbt](https://docs.getdbt.com/docs/core/connect-data-platform/connection-profiles#understanding-targets-in-profiles) описывает подключение к хранилищу данных. До сих пор это была локальная база DuckDB.

Чтобы разделить разработку и production, добавьте `prod`:

```yaml
dagster_dbt_university:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: '../../../{{ env_var("DUCKDB_DATABASE", "data/staging/data.duckdb") }}'
    prod:
      type: duckdb
      path: '{{ env_var("DUCKDB_DATABASE", "") }}'
```

MotherDuck использует DuckDB, поэтому тип подключения `prod` тоже будет `duckdb`. Сохраните файл и закоммитьте его.

**Примечание:** dbt поддерживает и другие платформы, но учебный проект рассчитан на DuckDB. Настройки другого `type` будут отличаться. Примеры — в [документации dbt](https://docs.getdbt.com/docs/supported-data-platforms).

### Целевое окружение prod в DbtProject

Обновим объект `DbtProject` в `src/dagster_and_dbt/defs/project.py`, чтобы выбирать target через переменную окружения.

1. В `.env` задайте `DBT_TARGET=dev`:

   ```python
   DBT_TARGET=dev
   ```

2. В начало `project.py` добавьте импорт `os`:

   ```python
   import os
   ```

3. При инициализации `DbtProject` задайте target из переменной окружения:

```python
dbt_project = DbtProject(
   project_dir=Path(__file__).joinpath("../..", "analytics").resolve(),
   target=os.getenv("DBT_TARGET")
)
```

### Целевое окружение prod в deploy.yml

Найдите раздел переменных окружения (в оригинале примерно строка 12) и добавьте значение:

```bash
env:
  DAGSTER_CLOUD_URL: ${{ secrets.DAGSTER_CLOUD_ORGANIZATION }}
  DAGSTER_CLOUD_API_TOKEN: ${{ secrets.DAGSTER_CLOUD_API_TOKEN }}
  ENABLE_FAST_DEPLOYS: 'true'
  PYTHON_VERSION: '3.12'
  DAGSTER_CLOUD_FILE: 'dagster_cloud.yaml'
  DBT_TARGET: 'prod'
```

Сохраните файл, закоммитьте и отправьте изменения в удалённый репозиторий.

#### Необходимые переменные

{% table %}

- Переменная {% width="30%" %}
- Описание

---

- `DUCKDB_DATABASE`
- Строка подключения MotherDuck с сервисным токеном: `md:?motherduck_token=<insert_token_here>`. Подробнее — в [документации MotherDuck](https://motherduck.com/docs/authenticating-to-motherduck/#authentication-using-a-service-token).

---

- `DAGSTER_ENVIRONMENT`
- Установите `prod`. Используется ресурсами и константами проекта.

---

- `DBT_TARGET`
- Установите `prod`. Указывает проекту и ресурсу dbt, какое целевое окружение использовать.

---

- `AWS_ACCESS_KEY_ID`
- Идентификатор ключа доступа AWS с правами на нужный бакет S3.

---

- `AWS_SECRET_ACCESS_KEY`
- Секретный ключ доступа AWS, соответствующий этому идентификатору.

---

- `AWS_REGION`
- Регион, в котором находится бакет S3.

---

- `S3_BUCKET_PREFIX`
- URI бакета S3 для данных такси. Значение по умолчанию в примере — `"s3://dagster-university/"`; укажите свой бакет.

{% /table %}

#### Создание переменных окружения

1. В интерфейсе Dagster+ откройте **Deployment > Environment variables**.
2. Нажмите **Add environment variable** справа.
3. В окне **Create environment variable** заполните:
    1. **Name** — имя переменной, например `DUCKDB_DATABASE`.
    2. **Value** — её значение.
    3. **Code location scope** — снимите **All code locations** и выберите только code location учебного проекта.
4. Нажмите **Save**.

{% /reading_section %}

## Использование dbt Cloud {% #6-using-dbt-cloud %}

{% reading_section mode="original" %}

До сих пор мы выполняли команды dbt локально и в CI/CD через CLI и `DbtCliResource`. Если ваша команда использует dbt Cloud, Dagster подключается к нему через API и выполняет команды удалённо.

Рассмотрим отличия и общие принципы.

---

### Отличия интеграции с dbt Cloud

| | CLI dbt в этом курсе | dbt Cloud |
|---|---|---|
| Декоратор | `@dbt_assets` | `@dbt_cloud_assets` |
| Ресурс | `DbtCliResource` | `DbtCloudWorkspace` |
| Источник манифеста | Локальная генерация через `dbt parse` | Получение через API dbt Cloud |
| Объект проекта | `DbtProject` | Не используется |
| `prepare_if_dev()` | Используется при локальной разработке | Не применяется |
| Тело функции | `yield from dbt.cli([...]).stream()` | `yield from dbt_cloud.cli(args=[...]).wait()` |

Метод `.stream()` обрабатывает события по мере выполнения локального процесса dbt. Метод `.wait()` опрашивает API dbt Cloud до завершения удалённого задания, затем возвращает результаты. Локального процесса для потокового чтения здесь нет.

`DagsterDbtTranslator` работает одинаково в обоих вариантах.

---

### Настройка интеграции с dbt Cloud

#### 1. Учётные данные и рабочее пространство

```python
import os
import dagster as dg
from dagster_dbt import DbtCloudCredentials, DbtCloudWorkspace

workspace = DbtCloudWorkspace(
    credentials=DbtCloudCredentials(
        account_id=int(os.environ["DBT_CLOUD_ACCOUNT_ID"]),
        token=os.environ["DBT_CLOUD_API_TOKEN"],
        access_url="https://cloud.getdbt.com",  # your dbt Cloud URL
    ),
    project_id=int(os.environ["DBT_CLOUD_PROJECT_ID"]),
    environment_id=int(os.environ["DBT_CLOUD_ENVIRONMENT_ID"]),
)
```

Значения `account_id` и `project_id` можно найти в URL dbt Cloud. `environment_id` — идентификатор окружения развёртывания, которое должен использовать Dagster.

#### 2. Определение ассетов через @dbt_cloud_assets

```python
from dagster_dbt import dbt_cloud_assets

@dbt_cloud_assets(workspace=workspace)
def my_dbt_cloud_assets(
    context: dg.AssetExecutionContext,
    dbt_cloud: DbtCloudWorkspace,
):
    yield from dbt_cloud.cli(args=["build"], context=context).wait()
```

В теле функции используется `dbt_cloud.cli(...).wait()` вместо `dbt.cli(...).stream()`. Именованный аргумент `args` принимает те же команды dbt, которые вы передали бы в терминале.

#### 3. Регистрация в Definitions

```python
defs = dg.Definitions(
    assets=[my_dbt_cloud_assets],
    resources={"dbt_cloud": workspace},
)
```

---

### Партиционированные ассеты dbt Cloud

Переменные партиций передаются так же, как через CLI: аргументом `--vars` со словарём в формате JSON.

```python
import json

@dbt_cloud_assets(
    workspace=workspace,
    partitions_def=dg.DailyPartitionsDefinition(start_date="2024-01-01"),
)
def my_partitioned_dbt_cloud_assets(
    context: dg.AssetExecutionContext,
    dbt_cloud: DbtCloudWorkspace,
):
    time_window = context.partition_time_window
    dbt_vars = {
        "min_date": time_window.start.isoformat(),
        "max_date": time_window.end.isoformat(),
    }
    yield from dbt_cloud.cli(
        args=["build", "--vars", json.dumps(dbt_vars)],
        context=context,
    ).wait()
```

---

### Собственный транслятор для dbt Cloud

Передайте экземпляр `DagsterDbtTranslator` в декоратор так же, как при работе через CLI:

```python
@dbt_cloud_assets(
    workspace=workspace,
    dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
)
def my_dbt_cloud_assets(
    context: dg.AssetExecutionContext,
    dbt_cloud: DbtCloudWorkspace,
):
    yield from dbt_cloud.cli(args=["build"], context=context).wait()
```

---

### Когда выбирать dbt Cloud, а когда CLI dbt

Используйте **интеграцию с CLI**, если:

- Самостоятельно запускаете dbt Core на своей инфраструктуре или в CI/CD.
- Хотите полностью управлять выполнением dbt через Dagster.
- Нужен подробный контроль команд, селекторов и переменных во время выполнения.

Используйте **интеграцию с dbt Cloud**, если:

- Проектом и окружениями управляет dbt Cloud.
- Хотите оркестрировать dbt Cloud вместе с остальными шагами пайплайна через Dagster.
- Команда настраивает dbt через интерфейс dbt Cloud.

{% /reading_section %}

{% reading_section mode="simple" %}

Вместо локального CLI можно использовать dbt Cloud. Dagster получает описание моделей через интеграцию и запускает их удалённо; настройки доступа и исполнения отличаются.

**Примеры и практические шаги**

### Отличия интеграции с dbt Cloud

| | CLI dbt в этом курсе | dbt Cloud |
|---|---|---|
| Декоратор | `@dbt_assets` | `@dbt_cloud_assets` |
| Ресурс | `DbtCliResource` | `DbtCloudWorkspace` |
| Источник манифеста | Локальная генерация через `dbt parse` | Получение через API dbt Cloud |
| Объект проекта | `DbtProject` | Не используется |
| `prepare_if_dev()` | Используется при локальной разработке | Не применяется |
| Тело функции | `yield from dbt.cli([...]).stream()` | `yield from dbt_cloud.cli(args=[...]).wait()` |

#### 1. Учётные данные и рабочее пространство

```python
import os
import dagster as dg
from dagster_dbt import DbtCloudCredentials, DbtCloudWorkspace

workspace = DbtCloudWorkspace(
    credentials=DbtCloudCredentials(
        account_id=int(os.environ["DBT_CLOUD_ACCOUNT_ID"]),
        token=os.environ["DBT_CLOUD_API_TOKEN"],
        access_url="https://cloud.getdbt.com",  # your dbt Cloud URL
    ),
    project_id=int(os.environ["DBT_CLOUD_PROJECT_ID"]),
    environment_id=int(os.environ["DBT_CLOUD_ENVIRONMENT_ID"]),
)
```

#### 2. Определение ассетов через @dbt_cloud_assets

```python
from dagster_dbt import dbt_cloud_assets

@dbt_cloud_assets(workspace=workspace)
def my_dbt_cloud_assets(
    context: dg.AssetExecutionContext,
    dbt_cloud: DbtCloudWorkspace,
):
    yield from dbt_cloud.cli(args=["build"], context=context).wait()
```

#### 3. Регистрация в Definitions

```python
defs = dg.Definitions(
    assets=[my_dbt_cloud_assets],
    resources={"dbt_cloud": workspace},
)
```

### Партиционированные ассеты dbt Cloud

Переменные партиций передаются так же, как через CLI: аргументом `--vars` со словарём в формате JSON.

```python
import json

@dbt_cloud_assets(
    workspace=workspace,
    partitions_def=dg.DailyPartitionsDefinition(start_date="2024-01-01"),
)
def my_partitioned_dbt_cloud_assets(
    context: dg.AssetExecutionContext,
    dbt_cloud: DbtCloudWorkspace,
):
    time_window = context.partition_time_window
    dbt_vars = {
        "min_date": time_window.start.isoformat(),
        "max_date": time_window.end.isoformat(),
    }
    yield from dbt_cloud.cli(
        args=["build", "--vars", json.dumps(dbt_vars)],
        context=context,
    ).wait()
```

### Собственный транслятор для dbt Cloud

Передайте экземпляр `DagsterDbtTranslator` в декоратор так же, как при работе через CLI:

```python
@dbt_cloud_assets(
    workspace=workspace,
    dagster_dbt_translator=CustomizedDagsterDbtTranslator(),
)
def my_dbt_cloud_assets(
    context: dg.AssetExecutionContext,
    dbt_cloud: DbtCloudWorkspace,
):
    yield from dbt_cloud.cli(args=["build"], context=context).wait()
```

### Когда выбирать dbt Cloud, а когда CLI dbt

Используйте **интеграцию с CLI**, если:

- Самостоятельно запускаете dbt Core на своей инфраструктуре или в CI/CD.
- Хотите полностью управлять выполнением dbt через Dagster.
- Нужен подробный контроль команд, селекторов и переменных во время выполнения.

Используйте **интеграцию с dbt Cloud**, если:

- Проектом и окружениями управляет dbt Cloud.
- Хотите оркестрировать dbt Cloud вместе с остальными шагами пайплайна через Dagster.
- Команда настраивает dbt через интерфейс dbt Cloud.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
