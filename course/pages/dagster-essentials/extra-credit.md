---
title: 'Дополнительный раздел: Метаданные'
module: 'dagster_essentials'
readingMode: true
---

# Дополнительный раздел: Метаданные

[К оглавлению курса](/dagster-essentials)

## Содержание

- [Обзор](#0-overview)
- [Что такое метаданные?](#1-whats-metadata)
- [Метаданные определения — описания ассетов](#2-definition-metadata-asset-descriptions)
- [Метаданные определения — группы ассетов](#3-definition-metadata-asset-groups)
- [Практика: группировка ассетов](#4-coding-practice-grouping-assets)
- [Метаданные материализации](#5-materialization-metadata)
- [Практика: добавление метаданных в taxi_zones_file](#6-coding-practice-metadata-taxi-zones-file)
- [Метаданные ассета в формате Markdown](#7-asset-metadata-as-markdown)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

Добро пожаловать в дополнительный раздел, любознательный студент!

К этому моменту у тебя есть два работающих пайплайна данных: один ты последовательно построил в ходе уроков, второй — в рамках итогового проекта. Умение построить пайплайн данных от начала до конца очень полезно, но можно освоить ещё один навык. С помощью **метаданных**, то есть данных, предоставляющих информацию о других данных, можно документировать пайплайн и облегчить его понимание другими людьми.

В этом уроке мы рассмотрим:

- Что такое метаданные и чем они полезны.
- Метаданные определения.
- Метаданные материализации.
- Как найти метаданные в интерфейсе.

{% /reading_section %}

{% reading_section mode="simple" %}

Мы умеем создавать данные, но в интерфейсе часто видно только название ассета и статус. Хочется понять, что внутри файла, сколько записей он содержит, кто его использует и как выглядит отчёт. Для этого нужны метаданные. Разберём постоянные сведения об ассете и сведения о конкретной материализации.

{% /reading_section %}

## Что такое метаданные? {% #1-whats-metadata %}

{% reading_section mode="original" %}

Два ключевых преимущества Dagster — совместная работа инженеров и обмен ассетами между подразделениями. Даже если ты работаешь один, документация пайплайнов поможет при отладке и позволит восстановить контекст кода спустя несколько месяцев после его написания.

В этом уроке мы рассмотрим два типа метаданных: метаданные определения и **материализации**. Вернёмся к примеру с печеньем, чтобы объяснить каждый тип.

---

### Метаданные определения

{% table %}

- {% width="60%" %}
  Метаданные _определения_ — это информация, которая фиксирована или меняется нечасто.

  В примере с печеньем такими метаданными может быть рекомендация по подаче, как показано ниже.

- ![Рекомендация по подаче — пример метаданных определения, помогающих лучше насладиться печеньем](/images/dagster-essentials/extra-credit/definition-cookies-ru.svg) {% rowspan=2 %}

{% /table %}

---

### Метаданные материализации

{% table %}

- {% width="60%" %}
  Метаданные _материализации_ динамические: информация меняется после выполнения действия.

  В примере с печеньем такими метаданными могут быть дата выпечки партии, имя пекаря и количество печенья в партии.

- ![Информация, собранная после выпечки печенья, — пример метаданных материализации](/images/dagster-essentials/extra-credit/materialization-cookies-ru.svg) {% rowspan=2 %}

{% /table %}

---

### Как это связано с Dagster?

Использование метаданных определения для описания ассетов позволяет легко предоставить контекст твоей команде и тебе самому в будущем. К таким метаданным относятся описания ассетов, их типы и роль в общей системе данных организации.

Затем во время выполнения можно использовать метаданные для отображения информации о материализации, например о количестве обработанных записей или времени материализации.

Начнём с метаданных определения: рассмотрим добавление описаний к ассетам и объединение ассетов в группы.

{% /reading_section %}

{% reading_section mode="simple" %}

Метаданные — данные о данных. Представь файл CSV: сами строки — данные, а название столбцов, описание и количество записей — дополнительные сведения. В Dagster полезно различать metadata определения и materialization metadata. Первые описывают ассет независимо от запусков: например его назначение или группу.

Вторые относятся к конкретному результату: размер файла, число строк, ссылка на диаграмму. Количество строк может меняться от запуска к запуску, а назначение таблицы почти не меняется. Поэтому храним их отдельно.

**Практические материалы**

{% table %}

- {% width="60%" %}
  Метаданные _определения_ — это информация, которая фиксирована или меняется нечасто.

  В примере с печеньем такими метаданными может быть рекомендация по подаче, как показано ниже.

- ![Рекомендация по подаче — пример метаданных определения, помогающих лучше насладиться печеньем](/images/dagster-essentials/extra-credit/definition-cookies-ru.svg) {% rowspan=2 %}

{% /table %}

{% table %}

- {% width="60%" %}
  Метаданные _материализации_ динамические: информация меняется после выполнения действия.

  В примере с печеньем такими метаданными могут быть дата выпечки партии, имя пекаря и количество печенья в партии.

- ![Информация, собранная после выпечки печенья, — пример метаданных материализации](/images/dagster-essentials/extra-credit/materialization-cookies-ru.svg) {% rowspan=2 %}

{% /table %}

{% /reading_section %}

## Метаданные определения — описания ассетов {% #2-definition-metadata-asset-descriptions %}

{% reading_section mode="original" %}

Если для ассета задано описание, оно отображается рядом с ним в интерфейсе Dagster. Добавить описание можно двумя способами:

- С помощью строк документации Python.
- С помощью параметра `description` декоратора ассета.

---

### Использование строк документации

По мере прохождения курса ты мог заметить, что ассеты содержат **строки документации (docstrings)**. [Строка документации Python](https://peps.python.org/pep-0257/) позволяет включить документацию о классе, модуле, функции или методе непосредственно в код. Хотя комментарии служат похожей цели, строки документации поддерживаются встроенными средствами Python, например [`help`](https://docs.python.org/3/library/functions.html#help).

Строку документации задают как первую инструкцию в определении объекта, заключая её в тройные кавычки (`"""`). Например:

```python
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg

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

---

### Использование параметра description

Другой способ добавить описание ассета — использовать параметр `description` декоратора ассета. **Примечание:** в интерфейсе Dagster такое описание имеет приоритет над строкой документации.

Например:

```python
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg

@dg.asset(
    description="The raw CSV file for the taxi zones dataset. Sourced from the NYC Open Data portal."
)
def taxi_zones_file() -> None:
    """
      This will not show in the Dagster UI
    """
    raw_taxi_zones = requests.get(
        "https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv"
    )

    with open(constants.TAXI_ZONES_FILE_PATH, "wb") as output_file:
        output_file.write(raw_taxi_zones.content)
```

---

### Описания ассетов в интерфейсе Dagster

Теперь, когда ты знаешь, как задавать описания ассетов, посмотрим на них в интерфейсе Dagster.

{% table %}

- Страница ассетов

---

- {% width="60%" %}
  Для каждого ассета на вкладке **Lineage** описание отображается под ключом ассета.

{% /table %}

{% /reading_section %}

{% reading_section mode="simple" %}

Ассет taxi_zones_file может быть понятен автору, но не новому разработчику. Добавь описание: откуда файл берётся, что в нём содержится и зачем он нужен. Dagster может получить его из docstring функции или из description декоратора. Это два способа задать описание, выбирай подходящий.

После сохранения и перезагрузки Definitions открой страницу ассета в интерфейсе и проверь отображение. Материализовывать файл для изменения описания не требуется.

**Практические материалы**

```python
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg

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

```python
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg

@dg.asset(
    description="The raw CSV file for the taxi zones dataset. Sourced from the NYC Open Data portal."
)
def taxi_zones_file() -> None:
    """
      This will not show in the Dagster UI
    """
    raw_taxi_zones = requests.get(
        "https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv"
    )

    with open(constants.TAXI_ZONES_FILE_PATH, "wb") as output_file:
        output_file.write(raw_taxi_zones.content)
```

{% table %}

- Страница ассетов

---

- {% width="60%" %}
  Для каждого ассета на вкладке **Lineage** описание отображается под ключом ассета.

{% /table %}

{% /reading_section %}

## Метаданные определения — группы ассетов {% #3-definition-metadata-asset-groups %}

{% reading_section mode="original" %}

По мере добавления новых ассетов сходство между ними становится более заметным. Например, несколько ассетов могут быть связаны с dbt или преобразованием данных, тогда как другие сосредоточены на извлечении исходных данных CSV. Их можно логически объединить в **группы ассетов**.

Группа ассетов позволяет поддерживать порядок среди ассетов и упрощает наблюдение за ними в интерфейсе. Кроме того, группы упрощают выбор ассетов для задания, поскольку вместо перечисления отдельных ассетов можно сослаться на группу.

В Dagster группы ассетов можно задавать двумя способами:

- Для всех ассетов модуля.
- Для отдельных ассетов.

---

### Что нужно учитывать

При добавлении ассетов в группы помни:

- Если ассет не входит ни в одну группу, он будет помещён в группу с именем `default`.
- Один ассет может одновременно принадлежать только одной группе.

---

### Группировка отдельных ассетов с помощью декоратора

Для отдельных ассетов можно задать группу с помощью параметра `group_name` декоратора ассета. Например:

```python
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg

@dg.asset(
    group_name="raw_files",
)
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

В этом примере ассет `taxi_zones_file` входит в группу `raw_files`.

---

### Группы ассетов в интерфейсе Dagster

Когда группы определены, страница **Global Asset Lineage** помещает их участников в отдельные серые прямоугольники. Например, на следующем изображении показаны три группы:

- `raw_files`, которая сейчас содержит только `taxi_zones_file`.
- `metrics`, включающая все ассеты подмодуля `metrics`.
- `default`, содержащая ассеты, пока не входящие в другие группы. **Примечание:** если другие группы не определены, группа `default` здесь не отображается.

![Страница Global Asset Lineage с тремя определёнными группами ассетов](/images/dagster-essentials/extra-credit/ui-asset-groups.png)

{% /reading_section %}

{% reading_section mode="simple" %}

Когда ассетов десятки, искать нужный в общем списке неудобно. Группа — способ разложить их по смыслу, например raw_files для исходных файлов, metrics для отчётов. Она не меняет зависимости и не определяет порядок запуска. У ассета одна группа; если ничего не указать, используется default.

Укажи group_name в декораторе taxi_zones_file, а для модуля metrics используй подход из примера. После Reload definitions открой граф и посмотри, как изменилось представление.

**Практические материалы**

```python
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg

@dg.asset(
    group_name="raw_files",
)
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

![Страница Global Asset Lineage с тремя определёнными группами ассетов](/images/dagster-essentials/extra-credit/ui-asset-groups.png)

{% /reading_section %}

## Практика: группировка ассетов {% #4-coding-practice-grouping-assets %}

{% reading_section mode="original" %}

Чтобы закрепить знания о группах ассетов, организуй ассеты своего проекта следующим образом:

- **С помощью декоратора ассетов**:
  - Добавь `taxi_trips_file` в группу `raw_files`.
  - Добавь ассеты `taxi_zones` и `taxi_trips` в группу `ingested`.
  - Добавь ассет `adhoc_request` в группу `requests`.

---

### Проверь свою работу {% #4-coding-practice-grouping-assets-check-answer %}

Созданные группы ассетов должны выглядеть примерно как код, скрытый под переключателем **View answer**. Нажми на него, чтобы открыть ответ.

#### Для способа с декоратором ассетов:

Ассеты групп `raw_files` и `ingested` должны выглядеть так:

```python {% obfuscated="true" %}
@dg.asset(
    group_name="GROUP_NAME"
)
def name_of_asset():
```

#### Интерфейс Dagster:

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

## Метаданные материализации {% #5-materialization-metadata %}

{% reading_section mode="original" %}

Теперь, когда мы рассмотрели метаданные определения, перейдём к другому типу — метаданным материализации.

---

### Добавление метаданных материализации к ассету

Чтобы добавить метаданные к ассету, нужно сделать две вещи:

- Вернуть из ассета объект `MaterializeResult` с параметром `metadata`.
- Обернуть данные с помощью вспомогательного класса `MetadataValue`, чтобы они корректно отображались в интерфейсе.

Для наглядности добавим метаданные к ассету `taxi_trips_file`. Это позволит записывать количество записей в метаданные материализации ассета.

1. Открой файл `assets/trips.py`.

2. Найди ассет `taxi_trips_file`. На данном этапе курса он должен выглядеть следующим образом:

   ```python
   # src/dagster_essentials/defs/assets/trips.py
   import dagster as dg
   import requests
   from dagster_essentials.defs.assets import constants
   from dagster_essentials.defs.partitions import monthly_partition

   @dg.asset(
       partitions_def=monthly_partition,
       group_name="raw_files",
   )
   def taxi_trips_file(context) -> None:
       """
         The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal.
       """

       partition_date_str = context.partition_key
       month_to_fetch = partition_date_str[:-3]

       raw_trips = requests.get(
           f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
       )

       with open(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb") as output_file:
           output_file.write(raw_trips.content)
   ```

3. Сначала нужно вычислить количество записей в файле. Скопируй следующий код после последней строки ассета:

   ```python
   num_rows = len(pd.read_parquet(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch)))
   ```

4. Далее добавим метаданные с указанным типом:

   ```python
   return dg.MaterializeResult(
       metadata={
           'Number of records': dg.MetadataValue.int(num_rows)
       }
   )
   ```

5. Поскольку теперь функция возвращает значение, обновим тип возвращаемого значения ассета на `MaterializeResult`:

   ```python
   import dagster as dg

   @dg.asset(
       partitions_def=monthly_partition,
       group_name="raw_files",
   )
   def taxi_trips_file(context) -> dg.MaterializeResult:
   ```

   Разберём, что происходит:

   - Вместо того чтобы ничего не возвращать, мы вернём информацию о произошедшей материализации с помощью класса `MaterializeResult`.
   - Параметр `metadata` принимает словарь `dict`, где ключ — метка или имя метаданных, а значение — сами данные. В данном случае ключом является `Number of records`. Значение — выражение после `Number of records`.
   - С помощью `MetadataValue.int` значение переменной `num_rows` обозначается как целое число. Это сообщает Dagster, что данные нужно отображать как целое число.

   На этом этапе ассет должен выглядеть так:

   ```python
   # src/dagster_essentials/defs/assets/trips.py
   import pandas as pd
   import dagster as dg

   @dg.asset(
       partitions_def=monthly_partition,
       group_name="raw_files",
   )
   def taxi_trips_file(context) -> dg.MaterializeResult:
       """
         The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal.
       """

       partition_date_str = context.partition_key
       month_to_fetch = partition_date_str[:-3]

       raw_trips = requests.get(
           f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
       )

       with open(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb") as output_file:
           output_file.write(raw_trips.content)

       num_rows = len(pd.read_parquet(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch)))

       return dg.MaterializeResult(
           metadata={
               'Number of records': dg.MetadataValue.int(num_rows)
           }
       )
   ```

---

### Метаданные материализации в интерфейсе Dagster

Теперь посмотрим на метаданные в интерфейсе Dagster. Это удобный способ изучить данные и убедиться, что всё сохранилось как ожидалось.

1. Перейди на страницу **Global Asset Lineage**.
2. Нажми **Reload definitions**.
3. Когда Definitions загрузятся, выбери ассет `taxi_trips_file` и материализуй все его партиции.

После завершения материализации ассета можно будет просмотреть связанные с ним графики. На оси X отмечены партиции с подписями месяцев, а на оси Y — количество записей в каждой партиции.

Эти метаданные также можно просмотреть, нажав **View in Asset Catalog** под именем ассета и затем перейдя на вкладку **Plots**.

![График метаданных ассета taxi_trips_file на вкладке Asset Catalog > Plots](/images/dagster-essentials/extra-credit/ui-plots-tab.png)

{% /reading_section %}

{% reading_section mode="simple" %}

Допустим, файл успешно скачался, но в нём ноль строк. Зелёный статус мало что говорит о содержимом. Добавим к материализации число записей. В trips.py найди taxi_trips_file, после сохранения Parquet вычисли его количество строк с помощью примера. Верни dg.MaterializeResult(metadata=...) и используй dg.MetadataValue для нужного способа отображения.

Теперь тип возвращаемого значения функции — MaterializeResult, не None. Перезагрузи Definitions, материализуй несколько партиций и посмотри метаданные отдельных запусков. Это история измерений; сама по себе запись количества строк не делает проверку качества и не вызывает ошибку при нуле.

**Практические материалы**

```python
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg
import requests
from dagster_essentials.defs.assets import constants
from dagster_essentials.defs.partitions import monthly_partition

@dg.asset(
    partitions_def=monthly_partition,
    group_name="raw_files",
)
def taxi_trips_file(context) -> None:
    """
      The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal.
    """

    partition_date_str = context.partition_key
    month_to_fetch = partition_date_str[:-3]

    raw_trips = requests.get(
        f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
    )

    with open(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb") as output_file:
        output_file.write(raw_trips.content)
```

```python
num_rows = len(pd.read_parquet(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch)))
```

```python
return dg.MaterializeResult(
    metadata={
        'Number of records': dg.MetadataValue.int(num_rows)
    }
)
```

```python
import dagster as dg

@dg.asset(
    partitions_def=monthly_partition,
    group_name="raw_files",
)
def taxi_trips_file(context) -> dg.MaterializeResult:
```

```python
# src/dagster_essentials/defs/assets/trips.py
import pandas as pd
import dagster as dg

@dg.asset(
    partitions_def=monthly_partition,
    group_name="raw_files",
)
def taxi_trips_file(context) -> dg.MaterializeResult:
    """
      The raw parquet files for the taxi trips dataset. Sourced from the NYC Open Data portal.
    """

    partition_date_str = context.partition_key
    month_to_fetch = partition_date_str[:-3]

    raw_trips = requests.get(
        f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
    )

    with open(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb") as output_file:
        output_file.write(raw_trips.content)

    num_rows = len(pd.read_parquet(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch)))

    return dg.MaterializeResult(
        metadata={
            'Number of records': dg.MetadataValue.int(num_rows)
        }
    )
```

![График метаданных ассета taxi_trips_file на вкладке Asset Catalog > Plots](/images/dagster-essentials/extra-credit/ui-plots-tab.png)

{% /reading_section %}

## Практика: добавление метаданных в taxi_zones_file {% #6-coding-practice-metadata-taxi-zones-file %}

{% reading_section mode="original" %}

Чтобы закрепить изученное, добавь количество записей в метаданные ассета `taxi_zones_file`.

---

### Проверь свою работу {% #6-coding-practice-metadata-taxi-zones-file-check-answer %}

Созданные метаданные должны выглядеть примерно как код, скрытый под переключателем **View answer**. Нажми на него, чтобы открыть ответ.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg

@dg.asset(
    group_name="raw_files",
)
def taxi_zones_file() -> dg.MaterializeResult:
    """
      The raw CSV file for the taxi zones dataset. Sourced from the NYC Open Data portal.
    """
    raw_taxi_zones = requests.get(
        "https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv"
    )

    with open(constants.TAXI_ZONES_FILE_PATH, "wb") as output_file:
        output_file.write(raw_taxi_zones.content)
    num_rows = len(pd.read_csv(constants.TAXI_ZONES_FILE_PATH))

    return dg.MaterializeResult(
        metadata={
            'Number of records': dg.MetadataValue.int(num_rows)
        }
    )
```

{% /reading_section %}

{% reading_section mode="simple" %}

Повтори приём для taxi_zones_file. После скачивания CSV вычисли количество записей, добавь его в metadata объекта MaterializeResult и измени аннотацию возвращаемого типа. Проверь решение после самостоятельной попытки, материализуй ассет и убедись, что число появилось в интерфейсе.

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/assets/trips.py
import dagster as dg

@dg.asset(
    group_name="raw_files",
)
def taxi_zones_file() -> dg.MaterializeResult:
    """
      The raw CSV file for the taxi zones dataset. Sourced from the NYC Open Data portal.
    """
    raw_taxi_zones = requests.get(
        "https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv"
    )

    with open(constants.TAXI_ZONES_FILE_PATH, "wb") as output_file:
        output_file.write(raw_taxi_zones.content)
    num_rows = len(pd.read_csv(constants.TAXI_ZONES_FILE_PATH))

    return dg.MaterializeResult(
        metadata={
            'Number of records': dg.MetadataValue.int(num_rows)
        }
    )
```

{% /reading_section %}

## Метаданные ассета в формате Markdown {% #7-asset-metadata-as-markdown %}

{% reading_section mode="original" %}

В уроке 9 ты создал ассет `adhoc_request`. При материализации ассет строит столбчатую диаграмму и сохраняет её в хранилище. Такой подход удобен, если нужно обратиться к диаграмме позже. Но что делать, если хочется увидеть результат сразу после материализации? С помощью метаданных диаграмму можно просматривать непосредственно в интерфейсе Dagster!

---

### Добавление метаданных к ассету

1. Открой файл `assets/requests.py`.

2. На данном этапе курса ассет `adhoc_request` должен выглядеть так:

   ```python
   # src/dagster_essentials/defs/assets/requests.py
   import dagster as dg
   from dagster_duckdb import DuckDBResource

   import matplotlib.pyplot as plt

   from dagster_essentials.defs.assets import constants

   class AdhocRequestConfig(dg.Config):
     filename: str
     borough: str
     start_date: str
     end_date: str

   @dg.asset(
       deps=["taxi_zones", "taxi_trips"]
   )
   def adhoc_request(config: AdhocRequestConfig, database: DuckDBResource) -> None:
       """
         The response to an request made in the `requests` directory.
         See `requests/README.md` for more information.
       """

       # strip the file extension from the filename, and use it as the output filename
       file_path = constants.REQUEST_DESTINATION_TEMPLATE_FILE_PATH.format(config.filename.split('.')[0])

       # count the number of trips that picked up in a given borough, aggregated by time of day and hour of day
       query = """
           select
             date_part('hour', pickup_datetime) as hour_of_day,
             date_part('dayofweek', pickup_datetime) as day_of_week_num,
             case date_part('dayofweek', pickup_datetime)
               when 0 then 'Sunday'
               when 1 then 'Monday'
               when 2 then 'Tuesday'
               when 3 then 'Wednesday'
               when 4 then 'Thursday'
               when 5 then 'Friday'
               when 6 then 'Saturday'
             end as day_of_week,
             count(*) as num_trips
           from trips
           left join zones on trips.pickup_zone_id = zones.zone_id
           where pickup_datetime >= ?
           and pickup_datetime < ?
           and pickup_zone_id in (
             select zone_id
             from zones
             where borough = ?
           )
           group by 1, 2
           order by 1, 2 asc
       """

       # pass the config values as query parameters, so they can't change the SQL itself
       with database.get_connection() as conn:
           results = conn.execute(
               query, [config.start_date, config.end_date, config.borough]
           ).fetch_df()

       fig, ax = plt.subplots(figsize=(10, 6))
        
       # Pivot data for stacked bar chart
       results_pivot = results.pivot(index="hour_of_day", columns="day_of_week", values="num_trips")
       results_pivot.plot(kind="bar", stacked=True, ax=ax, colormap="viridis")

       ax.set_title(f"Number of trips by hour of day in {config.borough}, from {config.start_date} to {config.end_date}")
       ax.set_xlabel("Hour of Day")
       ax.set_ylabel("Number of Trips")
       ax.legend(title="Day of Week")

       plt.xticks(rotation=45)
       plt.tight_layout()

       plt.savefig(file_path)
       plt.close(fig)
   ```

3. Добавь импорт `base64` в начало файла:

   ```python
   import base64
   import dagster as dg
   ```

4. После последней строки ассета добавь следующий код:

   ```python
   with open(file_path, 'rb') as file:
       image_data = file.read()
   ```

5. Далее воспользуемся кодированием base64, чтобы встроить диаграмму в Markdown. После строки с `image_data` добавь следующий код:

   ```python
   base64_data = base64.b64encode(image_data).decode('utf-8')
   md_content = f"![Image](data:image/jpeg;base64,{base64_data})"
   ```

6. Наконец, вернём объект `MaterializeResult` с метаданными в качестве параметра:

   ```python
   return dg.MaterializeResult(
       metadata={
           "preview": dg.MetadataValue.md(md_content)
       }
   )
   ```

   Разберём, что происходит:

   1. Создаётся переменная `base64_data`.
   2. Функция `base64.b64encode` кодирует двоичные данные изображения (`image_data`) в формат base64.
   3. Затем закодированные данные изображения преобразуются в строку UTF-8 с помощью функции `decode`.
   4. Создаётся переменная `md_content`. Её значение — строка в формате Markdown со встроенным JPEG-изображением, представленным в base64.
   5. Чтобы добавить метаданные к ассету, возвращаем экземпляр `MaterializeResult`, передавая изображение в метаданных. В интерфейсе Dagster метаданные будут иметь метку `preview`.
   6. С помощью `MetadataValue.md` для `md_content` указывается тип Markdown. Это обеспечивает корректное отображение диаграммы в Dagster.

На этом этапе код ассета `adhoc_request` должен выглядеть так:

```python
# src/dagster_essentials/defs/assets/requests.py
import dagster as dg
from dagster_duckdb import DuckDBResource

import matplotlib.pyplot as plt
import base64

from dagster_essentials.defs.assets import constants

class AdhocRequestConfig(dg.Config):
    filename: str
    borough: str
    start_date: str
    end_date: str

@dg.asset(
    deps=["taxi_zones", "taxi_trips"]
)
def adhoc_request(config: AdhocRequestConfig, database: DuckDBResource) -> dg.MaterializeResult:
    """
      The response to an request made in the `requests` directory.
      See `requests/README.md` for more information.
    """

    # strip the file extension from the filename, and use it as the output filename
    file_path = constants.REQUEST_DESTINATION_TEMPLATE_FILE_PATH.format(config.filename.split('.')[0])

    # count the number of trips that picked up in a given borough, aggregated by time of day and hour of day
    query = """
        select
          date_part('hour', pickup_datetime) as hour_of_day,
          date_part('dayofweek', pickup_datetime) as day_of_week_num,
          case date_part('dayofweek', pickup_datetime)
            when 0 then 'Sunday'
            when 1 then 'Monday'
            when 2 then 'Tuesday'
            when 3 then 'Wednesday'
            when 4 then 'Thursday'
            when 5 then 'Friday'
            when 6 then 'Saturday'
          end as day_of_week,
          count(*) as num_trips
        from trips
        left join zones on trips.pickup_zone_id = zones.zone_id
        where pickup_datetime >= ?
        and pickup_datetime < ?
        and pickup_zone_id in (
          select zone_id
          from zones
          where borough = ?
        )
        group by 1, 2
        order by 1, 2 asc
    """

    # pass the config values as query parameters, so they can't change the SQL itself
    with database.get_connection() as conn:
        results = conn.execute(
            query, [config.start_date, config.end_date, config.borough]
        ).fetch_df()

    fig, ax = plt.subplots(figsize=(10, 6))
    
    # Pivot data for stacked bar chart
    results_pivot = results.pivot(index="hour_of_day", columns="day_of_week", values="num_trips")
    results_pivot.plot(kind="bar", stacked=True, ax=ax, colormap="viridis")
    
    ax.set_title(f"Number of trips by hour of day in {config.borough}, from {config.start_date} to {config.end_date}")
    ax.set_xlabel("Hour of Day")
    ax.set_ylabel("Number of Trips")
    ax.legend(title="Day of Week")
    
    plt.xticks(rotation=45)
    plt.tight_layout()
    
    plt.savefig(file_path)
    plt.close(fig)

    with open(file_path, "rb") as file:
        image_data = file.read()

    base64_data = base64.b64encode(image_data).decode('utf-8')
    md_content = f"![Image](data:image/jpeg;base64,{base64_data})"

    return dg.MaterializeResult(
        metadata={
            "preview": dg.MetadataValue.md(md_content)
        }
    )
```

---

### Просмотр метаданных в интерфейсе Dagster

После всей проделанной работы посмотрим, как это выглядит в интерфейсе!

1. Перейди на страницу **Global Asset Lineage**.
2. Нажми **Reload definitions**.
3. После обновления кода метаданных смоделируй тик сенсора.

<!-- TODO: Add link to Thinkific sensors lesson here? -->

В правой части экрана ты увидишь `preview` — метку, заданную для диаграммы в формате Markdown:

![Страница Global Asset Lineage с выбранным ассетом adhoc_request](/images/dagster-essentials/extra-credit/ui-selected-adhoc-request-asset.png)

Чтобы отобразить диаграмму, нажми **\[Show Markdown]**:

![Диаграмма, отображаемая в результате материализации ассета adhoc_request](/images/dagster-essentials/extra-credit/ui-markdown-chart.png)

Также можно нажать **View in Asset Catalog**, чтобы просмотреть диаграмму.

---

{% /reading_section %}

{% reading_section mode="simple" %}

Сейчас результат adhoc_request — изображение на диске. Было бы удобно открыть его прямо в Dagster. В requests.py добавь import base64. После сохранения диаграммы прочитай её байты, закодируй base64 и сформируй Markdown со встроенным изображением, как в примере.

Верни MaterializeResult с ключом preview и значением MetadataValue.md. Укажи соответствующий тип результата в сигнатуре. Обнови Definitions, создай новый запрос через сенсор и открой сведения о материализации. Там должна появиться диаграмма. Base64 не сжимает данные и увеличивает их размер, поэтому для больших изображений лучше хранить файл отдельно и передавать ссылку.

**Практические материалы**

```python
# src/dagster_essentials/defs/assets/requests.py
import dagster as dg
from dagster_duckdb import DuckDBResource

import matplotlib.pyplot as plt

from dagster_essentials.defs.assets import constants

class AdhocRequestConfig(dg.Config):
  filename: str
  borough: str
  start_date: str
  end_date: str

@dg.asset(
    deps=["taxi_zones", "taxi_trips"]
)
def adhoc_request(config: AdhocRequestConfig, database: DuckDBResource) -> None:
    """
      The response to an request made in the `requests` directory.
      See `requests/README.md` for more information.
    """

    # strip the file extension from the filename, and use it as the output filename
    file_path = constants.REQUEST_DESTINATION_TEMPLATE_FILE_PATH.format(config.filename.split('.')[0])

    # count the number of trips that picked up in a given borough, aggregated by time of day and hour of day
    query = """
        select
          date_part('hour', pickup_datetime) as hour_of_day,
          date_part('dayofweek', pickup_datetime) as day_of_week_num,
          case date_part('dayofweek', pickup_datetime)
            when 0 then 'Sunday'
            when 1 then 'Monday'
            when 2 then 'Tuesday'
            when 3 then 'Wednesday'
            when 4 then 'Thursday'
            when 5 then 'Friday'
            when 6 then 'Saturday'
          end as day_of_week,
          count(*) as num_trips
        from trips
        left join zones on trips.pickup_zone_id = zones.zone_id
        where pickup_datetime >= ?
        and pickup_datetime < ?
        and pickup_zone_id in (
          select zone_id
          from zones
          where borough = ?
        )
        group by 1, 2
        order by 1, 2 asc
    """

    # pass the config values as query parameters, so they can't change the SQL itself
    with database.get_connection() as conn:
        results = conn.execute(
            query, [config.start_date, config.end_date, config.borough]
        ).fetch_df()

    fig, ax = plt.subplots(figsize=(10, 6))

    # Pivot data for stacked bar chart
    results_pivot = results.pivot(index="hour_of_day", columns="day_of_week", values="num_trips")
    results_pivot.plot(kind="bar", stacked=True, ax=ax, colormap="viridis")

    ax.set_title(f"Number of trips by hour of day in {config.borough}, from {config.start_date} to {config.end_date}")
    ax.set_xlabel("Hour of Day")
    ax.set_ylabel("Number of Trips")
    ax.legend(title="Day of Week")

    plt.xticks(rotation=45)
    plt.tight_layout()

    plt.savefig(file_path)
    plt.close(fig)
```

```python
import base64
import dagster as dg
```

```python
with open(file_path, 'rb') as file:
    image_data = file.read()
```

```python
base64_data = base64.b64encode(image_data).decode('utf-8')
md_content = f"![Image](data:image/jpeg;base64,{base64_data})"
```

```python
return dg.MaterializeResult(
    metadata={
        "preview": dg.MetadataValue.md(md_content)
    }
)
```

```python
# src/dagster_essentials/defs/assets/requests.py
import dagster as dg
from dagster_duckdb import DuckDBResource

import matplotlib.pyplot as plt
import base64

from dagster_essentials.defs.assets import constants

class AdhocRequestConfig(dg.Config):
    filename: str
    borough: str
    start_date: str
    end_date: str

@dg.asset(
    deps=["taxi_zones", "taxi_trips"]
)
def adhoc_request(config: AdhocRequestConfig, database: DuckDBResource) -> dg.MaterializeResult:
    """
      The response to an request made in the `requests` directory.
      See `requests/README.md` for more information.
    """

    # strip the file extension from the filename, and use it as the output filename
    file_path = constants.REQUEST_DESTINATION_TEMPLATE_FILE_PATH.format(config.filename.split('.')[0])

    # count the number of trips that picked up in a given borough, aggregated by time of day and hour of day
    query = """
        select
          date_part('hour', pickup_datetime) as hour_of_day,
          date_part('dayofweek', pickup_datetime) as day_of_week_num,
          case date_part('dayofweek', pickup_datetime)
            when 0 then 'Sunday'
            when 1 then 'Monday'
            when 2 then 'Tuesday'
            when 3 then 'Wednesday'
            when 4 then 'Thursday'
            when 5 then 'Friday'
            when 6 then 'Saturday'
          end as day_of_week,
          count(*) as num_trips
        from trips
        left join zones on trips.pickup_zone_id = zones.zone_id
        where pickup_datetime >= ?
        and pickup_datetime < ?
        and pickup_zone_id in (
          select zone_id
          from zones
          where borough = ?
        )
        group by 1, 2
        order by 1, 2 asc
    """

    # pass the config values as query parameters, so they can't change the SQL itself
    with database.get_connection() as conn:
        results = conn.execute(
            query, [config.start_date, config.end_date, config.borough]
        ).fetch_df()

    fig, ax = plt.subplots(figsize=(10, 6))

    # Pivot data for stacked bar chart
    results_pivot = results.pivot(index="hour_of_day", columns="day_of_week", values="num_trips")
    results_pivot.plot(kind="bar", stacked=True, ax=ax, colormap="viridis")

    ax.set_title(f"Number of trips by hour of day in {config.borough}, from {config.start_date} to {config.end_date}")
    ax.set_xlabel("Hour of Day")
    ax.set_ylabel("Number of Trips")
    ax.legend(title="Day of Week")

    plt.xticks(rotation=45)
    plt.tight_layout()

    plt.savefig(file_path)
    plt.close(fig)

    with open(file_path, "rb") as file:
        image_data = file.read()

    base64_data = base64.b64encode(image_data).decode('utf-8')
    md_content = f"![Image](data:image/jpeg;base64,{base64_data})"

    return dg.MaterializeResult(
        metadata={
            "preview": dg.MetadataValue.md(md_content)
        }
    )
```

![Страница Global Asset Lineage с выбранным ассетом adhoc_request](/images/dagster-essentials/extra-credit/ui-selected-adhoc-request-asset.png)

![Диаграмма, отображаемая в результате материализации ассета adhoc_request](/images/dagster-essentials/extra-credit/ui-markdown-chart.png)

{% /reading_section %}

[← Итоговый проект](/dagster-essentials/capstone) · [К оглавлению курса](/dagster-essentials)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
