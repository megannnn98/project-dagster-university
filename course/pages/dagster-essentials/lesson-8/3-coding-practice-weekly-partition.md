---
title: 'Урок 8: Практика: создание недельной партиции'
module: 'dagster_essentials'
lesson: '8'
readingMode: true
---

# Практика: создание недельной партиции

{% reading_section mode="original" %}

Чтобы закрепить изученное, создай `weekly_partition` с помощью `WeeklyPartitionsDefinition` Dagster, используя те же начальную и конечную даты.

---

## Проверь свою работу

Созданное определение партиций должно выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с определением ниже и внеси изменения: в следующих уроках оно будет использоваться в таком виде.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/partitions.py
import dagster as dg
from dagster_essentials.defs.assets import constants

start_date = constants.START_DATE
end_date = constants.END_DATE

weekly_partition = dg.WeeklyPartitionsDefinition(
    start_date=start_date,
    end_date=end_date
)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Создай в том же partitions.py второй календарь. Он должен называться weekly_partition и использовать WeeklyPartitionsDefinition с теми же начальной и конечной датами. Сравни готовый код с ответом. Разница с monthly_partition только в размере интервала, а не в назначении объекта.

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/partitions.py
import dagster as dg
from dagster_essentials.defs.assets import constants

start_date = constants.START_DATE
end_date = constants.END_DATE

weekly_partition = dg.WeeklyPartitionsDefinition(
    start_date=start_date,
    end_date=end_date
)
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
