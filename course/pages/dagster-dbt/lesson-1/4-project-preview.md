---
title: "Урок 1: Обзор проекта"
module: 'dbt_dagster'
lesson: '1'
readingMode: true
---

# Обзор проекта

{% reading_section mode="original" %}

В этом курсе мы рассмотрим полный процесс интеграции проекта dbt с Dagster. За основу возьмём проект Dagster из курса Dagster Essentials, использующий данные [NYC OpenData](https://opendata.cityofnewyork.us/). Если вы ещё не прошли Dagster Essentials, ничего страшного — в следующем уроке мы объясним, что нужно сделать.

К концу курса вы научитесь:

- Создавать модели dbt и загружать их в Dagster в качестве ассетов
- Запускать dbt и сохранять преобразованные данные в базе DuckDB
- Применять партиции к инкрементальным моделям dbt
- Развёртывать проект Dagster в Dagster+

Если вы столкнулись с трудностями или хотите забежать вперёд, посмотрите [готовый проект на GitHub](https://github.com/dagster-io/project-dagster-university/tree/main/dagster_university/dagster_and_dbt).

{% /reading_section %}

{% reading_section mode="simple" %}

Будем строить аналитический проект поэтапно: Python загружает исходные данные, dbt преобразует таблицы, Dagster управляет всем процессом.

**Примеры и практические шаги**

В этом курсе мы рассмотрим полный процесс интеграции проекта dbt с Dagster. За основу возьмём проект Dagster из курса Dagster Essentials, использующий данные [NYC OpenData](https://opendata.cityofnewyork.us/). Если вы ещё не прошли Dagster Essentials, ничего страшного — в следующем уроке мы объясним, что нужно сделать.

К концу курса вы научитесь:

- Создавать модели dbt и загружать их в Dagster в качестве ассетов
- Запускать dbt и сохранять преобразованные данные в базе DuckDB
- Применять партиции к инкрементальным моделям dbt
- Развёртывать проект Dagster в Dagster+

Если вы столкнулись с трудностями или хотите забежать вперёд, посмотрите [готовый проект на GitHub](https://github.com/dagster-io/project-dagster-university/tree/main/dagster_university/dagster_and_dbt).

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
