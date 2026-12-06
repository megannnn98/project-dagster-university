---
title: 'Дополнительный раздел: Практика: группировка ассетов'
module: 'dagster_essentials'
lesson: 'extra-credit'
readingMode: true
---

# Практика: группировка ассетов

{% reading_section mode="original" %}

Чтобы закрепить знания о группах ассетов, организуй ассеты своего проекта следующим образом:

- **С помощью декоратора ассетов**:
  - Добавь `taxi_trips_file` в группу `raw_files`.
  - Добавь ассеты `taxi_zones` и `taxi_trips` в группу `ingested`.
  - Добавь ассет `adhoc_request` в группу `requests`.

---

## Проверь свою работу

Созданные группы ассетов должны выглядеть примерно как код, скрытый под переключателем **View answer**. Нажми на него, чтобы открыть ответ.

### Для способа с декоратором ассетов:

Ассеты групп `raw_files` и `ingested` должны выглядеть так:

```python {% obfuscated="true" %}
@dg.asset(
    group_name="GROUP_NAME"
)
def name_of_asset():
```

### Интерфейс Dagster:

После добавления ассетов в группы граф ассетов должен выглядеть следующим образом:

![Обновлённый граф ассетов в интерфейсе Dagster](/images/dagster-essentials/extra-credit/ui-asset-groups-practice-answer.png)

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь рассортируй остальные ассеты. Помести taxi_trips_file в raw_files, taxi_zones и taxi_trips в ingested, adhoc_request в requests. Задай group_name в декораторах или на уровне модуля, как в предыдущем разделе. Сверь готовый код и проверь группы в интерфейсе; зависимости должны остаться прежними.

**Практические материалы**

```python {% obfuscated="true" %}
@dg.asset(
    group_name="GROUP_NAME"
)
def name_of_asset():
```

![Обновлённый граф ассетов в интерфейсе Dagster](/images/dagster-essentials/extra-credit/ui-asset-groups-practice-answer.png)

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
