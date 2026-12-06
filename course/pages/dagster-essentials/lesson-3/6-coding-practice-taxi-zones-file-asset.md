---
title: 'Урок 3: Практика: создание ассета taxi_zones_file'
module: 'dagster_essentials'
lesson: '3'
readingMode: true
---

# Практика: создание ассета taxi_zones_file

{% reading_section mode="original" %}

Чтобы закрепить изученное, создай в `trips.py` ассет, который:

- Называется `taxi_zones_file`. Этот ассет будет содержать уникальный идентификатор и название каждой части Нью-Йорка, выделенной в отдельную зону такси.
- Использует библиотеку `requests` для получения данных [NYC Taxi Zones](https://opendata.cityofnewyork.us/) по [этой ссылке](https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv): `https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv`
- Сохраняет данные в формате CSV в файл `data/raw/taxi_zones.csv`. Этот путь уже задан в `constants.TAXI_ZONES_FILE_PATH`.

---

## Проверь свою работу

Созданный ассет должен выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с ассетом ниже и внеси необходимые изменения: в следующих уроках этот ассет будет использоваться в таком виде.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
@dg.asset
def taxi_zones_file() -> None:
    """
      The raw CSV file for the taxi zones dataset. Sourced from the NYC Open Data portal.
    """
    raw_taxi_zones = requests.get(
        "https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv"
    )

    with open(constants.TAXI_ZONES_FILE_PATH, "wb") as output_file:
        output_file.write(raw_taxi_zones.content)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь повтори то же самое без подсказки: в trips.py создай ассет taxi_zones_file. Он должен скачать CSV со справочником зон такси через requests и записать байты по пути constants.TAXI_ZONES_FILE_PATH (data/raw/taxi_zones.csv). Адрес источника: https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv .

Сначала попробуй написать свой вариант, потом открой View answer, сравни код и материализуй ассет. Он понадобится в следующем уроке.

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
@dg.asset
def taxi_zones_file() -> None:
    """
      The raw CSV file for the taxi zones dataset. Sourced from the NYC Open Data portal.
    """
    raw_taxi_zones = requests.get(
        "https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv"
    )

    with open(constants.TAXI_ZONES_FILE_PATH, "wb") as output_file:
        output_file.write(raw_taxi_zones.content)
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
