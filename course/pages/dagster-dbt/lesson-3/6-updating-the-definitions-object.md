---
title: "Урок 3: Обновление объекта Definitions"
module: 'dagster_dbt'
lesson: '3'
readingMode: true
---

# Обновление объекта Definitions

{% reading_section mode="original" %}

Мы уже зарегистрировали ресурсы в `defs/resources.py`, поэтому обновлять `definitions.py` не нужно: он автоматически загрузит все объекты Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Недостаточно написать функции: их нужно зарегистрировать вместе с ресурсом dbt. Definitions соединяет все эти части в загружаемый проект.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
