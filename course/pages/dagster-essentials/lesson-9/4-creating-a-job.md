---
title: 'Урок 9: Создание задания'
module: 'dagster_essentials'
lesson: '9'
readingMode: true
---

# Создание задания

{% reading_section mode="original" %}

Далее создай задание для материализации нового ассета `adhoc_request`. Оно будет практически идентично заданиям из урока 7.

Открой файл `defs/jobs.py` и добавь следующие строки перед `trip_update_job`, чтобы создать задание для разовых запросов:

```python
# src/dagster_essentials/defs/jobs.py
adhoc_request = dg.AssetSelection.assets(["adhoc_request"])

adhoc_request_job = dg.define_asset_job(
    name="adhoc_request_job",
    selection=adhoc_request,
)
```

Также необходимо обновить существующее задание `trip_update_job`. Используемая в нём исходная выборка `AssetSelection.all()` выберет и новый ассет `adhoc_request`, но нам это не нужно. Как и в случае исключения ассета `trips_by_week`, исключим из выборки ассет `adhoc_request`, как показано ниже:

```python
# src/dagster_essentials/defs/jobs.py
trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    partitions_def=monthly_partition,
    selection=dg.AssetSelection.all() - trips_by_week - adhoc_request
)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Для отчётов нужен отдельный job. В jobs.py выдели adhoc_request с помощью AssetSelection и передай его в define_asset_job с именем adhoc_request_job. Затем исключи новый ассет из trip_update_job: иначе месячное расписание попробует запустить его без пользовательской конфигурации.

Проверь, что обычное обновление данных не запускает обработку запроса.

**Практические материалы**

```python
# src/dagster_essentials/defs/jobs.py
adhoc_request = dg.AssetSelection.assets(["adhoc_request"])

adhoc_request_job = dg.define_asset_job(
    name="adhoc_request_job",
    selection=adhoc_request,
)
```

```python
# src/dagster_essentials/defs/jobs.py
trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    partitions_def=monthly_partition,
    selection=dg.AssetSelection.all() - trips_by_week - adhoc_request
)
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
