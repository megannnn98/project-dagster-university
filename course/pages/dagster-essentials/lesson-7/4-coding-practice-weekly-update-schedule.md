---
title: 'Урок 7: Практика: создание weekly_update_schedule'
module: 'dagster_essentials'
lesson: '7'
readingMode: true
---

# Практика: создание weekly_update_schedule

{% reading_section mode="original" %}

Чтобы закрепить изученное, добавь в `src/dagster_essentials/defs/schedules.py` расписание, которое:

- Называется `weekly_update_schedule`.
- Материализует ассет `trips_by_week`.
- Выполняется каждый понедельник в полночь.

---

## Проверь свою работу

Созданное расписание должно выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с расписанием ниже и внеси изменения: в следующих уроках оно будет использоваться в таком виде.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/schedules.py
import dagster as dg

from dagster_essentials.defs.jobs import weekly_update_job

weekly_update_schedule = dg.ScheduleDefinition(
    job=weekly_update_job,
    cron_schedule="0 0 * * 1", # every Monday at midnight
)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь сделай отдельное расписание для недельного отчёта. В schedules.py создай weekly_update_schedule, связанный с weekly_update_job. Нужен запуск каждый понедельник в 00:00. Подумай, какие поля cron должны быть нулями, какое поле отвечает за понедельник и где нужны звёздочки.

После этого сравни с ответом.

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/schedules.py
import dagster as dg

from dagster_essentials.defs.jobs import weekly_update_job

weekly_update_schedule = dg.ScheduleDefinition(
    job=weekly_update_job,
    cron_schedule="0 0 * * 1", # every Monday at midnight
)
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
