---
title: 'Урок 9: Обновление объекта Definitions'
module: 'dagster_essentials'
lesson: '9'
readingMode: true
---

# Обновление объекта Definitions

{% reading_section mode="original" %}

Как и ранее, сенсоры могут автоматически загружаться как часть модуля в объект `Definitions`. Поэтому вносить дополнительные изменения не нужно.

Поздравляем с созданием сенсора! Чуть позже мы обсудим, как включить сенсор, но сначала посмотрим на интерфейс Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Сохрани sensors.py и jobs.py. Автоматическая загрузка из defs обнаружит новые объекты при обновлении code location. Перезагрузи Definitions и проверь, что Dagster увидел adhoc_request, adhoc_request_job и adhoc_request_sensor. Ошибка импорта на этом этапе означает, что сенсор ещё не начал проверять файлы.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
