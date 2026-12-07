---
title: "Урок 2: Файлы проекта dbt"
module: 'dagster_dbt'
lesson: '2'
readingMode: true
---

# Файлы проекта dbt

{% reading_section mode="original" %}

Прежде чем развивать проект dbt, рассмотрим некоторые его файлы.

---

## dbt_project.yml

Согласно документации dbt:

> Каждому [проекту dbt](https://docs.getdbt.com/docs/build/projects) нужен файл `dbt_project.yml`: по нему dbt определяет, что каталог содержит проект dbt. В этом файле также находится важная информация, управляющая работой проекта.

Подробнее о `dbt_project.yml` — в [документации dbt](https://docs.getdbt.com/reference/dbt_project.yml).

---

## profiles.yml

Файл `profiles.yml` содержит параметры подключения к платформе данных — в нашем случае к базе DuckDB, которую мы будем использовать в курсе. На этом шаге мы настроим целевое окружение `dev`, указывающее на эту базу.

Перед началом работы учтите:

- **Не записывайте секреты непосредственно в этот файл!** Мы будем отправлять `profiles.yml` в git, что приведёт к их раскрытию. При настройке покажем, как использовать переменные окружения для безопасной передачи параметров подключения.
- **Мы создадим файл в каталоге `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics`, а не в рекомендованном dbt каталоге `.dbt`.** Это позволит:
    - Использовать в dbt те же переменные окружения, что и в Dagster.
    - Единообразно настраивать подключения по мере подключения новых участников к проекту.

### Настройка profiles.yml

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

## dbt_project.yml

Согласно документации dbt:

> Каждому [проекту dbt](https://docs.getdbt.com/docs/build/projects) нужен файл `dbt_project.yml`: по нему dbt определяет, что каталог содержит проект dbt. В этом файле также находится важная информация, управляющая работой проекта.

Подробнее о `dbt_project.yml` — в [документации dbt](https://docs.getdbt.com/reference/dbt_project.yml).

## profiles.yml

Перед началом работы учтите:

- **Не записывайте секреты непосредственно в этот файл!** Мы будем отправлять `profiles.yml` в git, что приведёт к их раскрытию. При настройке покажем, как использовать переменные окружения для безопасной передачи параметров подключения.
- **Мы создадим файл в каталоге `dagster_university/dagster_and_dbt/src/dagster_and_dbt/analytics`, а не в рекомендованном dbt каталоге `.dbt`.** Это позволит:
    - Использовать в dbt те же переменные окружения, что и в Dagster.
    - Единообразно настраивать подключения по мере подключения новых участников к проекту.

### Настройка profiles.yml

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

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
