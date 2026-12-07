---
title: "Урок 3: Загрузка статических данных"
module: dagster_etl
lesson: "3"
readingMode: true
---

# Урок 3: Загрузка статических данных

[К оглавлению курса](/dagster-etl)

## Содержание

- [Обзор](#0-overview)
- [Импорт файлов](#1-file-import)
- [Целостность данных](#2-data-integrity)
- [Партиции](#3-partitions)
- [Сложные партиции](#4-complex-partitions)
- [Запуск партиций](#5-triggering-partitions)
- [Облачное хранилище](#6-cloud-storage)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

Начнём с загрузки данных из внешней системы в хранилище данных. В рабочем окружении источником может быть S3 или Azure Blob Storage, но пока для простоты воспользуемся локальной файловой системой.

Это один из наиболее распространённых сценариев ETL, который многие хранилища данных поддерживают напрямую. Например, загрузку данных из S3 часто можно выполнить SQL-командой непосредственно в хранилище. Однако бывают ситуации, когда перед загрузкой требуется дополнительная обработка данных.

В любом случае это хорошая отправная точка для изучения разных способов реализации ETL в Dagster.

![ETL из CSV](/images/dagster-etl/lesson-3/csv-etl.png)

{% /reading_section %}

{% reading_section mode="simple" %}

Начнём с самого простого источника — уже готового файла. Затем научимся обновлять данные частями и переносить файлы в облако.

**Примеры и практические шаги**

В любом случае это хорошая отправная точка для изучения разных способов реализации ETL в Dagster.

![ETL из CSV](/images/dagster-etl/lesson-3/csv-etl.png)

{% /reading_section %}

## Импорт файлов {% #1-file-import %}

{% reading_section mode="original" %}

Как уже говорилось, начнём с загрузки файла в хранилище данных. Для простоты используем локальный файл и локальный экземпляр DuckDB, но те же принципы применимы независимо от источника и назначения. Этот пайплайн легко адаптировать для получения данных из другого хранилища и загрузки их в другое хранилище данных.

### Конфигурация (Config)

Рассмотрим первый необходимый ассет. Как мы обсуждали, логичный подход к проектированию ETL-пайплайнов — начинать с крайней левой части схемы и прослеживать движение данных по системе.

Если мы создаём пайплайн загрузки файлов в хранилище данных, следует начать с файлов, которые хотим импортировать. Скорее всего, потребуется загружать несколько файлов, а со временем будут поступать новые. Поэтому не стоит жёстко привязывать пайплайн к одному файлу.

Вместо этого можно параметризовать процесс с помощью [конфигурации запуска](https://docs.dagster.io/guides/operate/configuration/run-configuration). Она позволяет динамически указывать файл для загрузки при каждом выполнении пайплайна.

Сначала определим конфигурацию запуска, в которой можно задать путь к файлу. Добавь следующий код в файл `src/dagster_and_etl/defs/assets.py`:

```python
# src/dagster_and_etl/defs/assets.py
import dagster as dg
from pathlib import Path

class IngestionFileConfig(dg.Config):
    path: str
```

Конфигурации запуска наследуются от класса Dagster `Config` и позволяют определять схемы, используемые в ассетах Dagster.

Затем напишем ассет, использующий эту конфигурацию. Для удобства ассет будет искать файл в определённом каталоге относительно собственного расположения. Тогда при задании конфигурации достаточно указать имя файла, а не полный путь:

```python
@dg.asset()
def import_file(context: dg.AssetExecutionContext, config: IngestionFileConfig) -> str:
    file_path = (
        Path(__file__).absolute().parent / f"../../../data/source/{config.path}"
    )
    return str(file_path.resolve())
```

Этот ассет принимает конфигурацию запуска и возвращает строку с полным путём к файлу в каталоге `dagster_and_etl/data/source`.

### Загрузка данных

Теперь, когда мы определили загружаемый файл, можно определить место назначения. В данном случае используем [DuckDB](https://duckdb.org/). DuckDB — встраиваемая аналитическая база данных (OLAP), похожая на Redshift и Snowflake, но предназначенная для локального запуска с минимальной настройкой.

Для использования DuckDB необходимо установить соединение с базой данных. В Dagster это можно сделать с помощью ресурсов. Добавь в файл `resources.py` следующий код:

```python
# src/dagster_and_etl/defs/resources.py
import dagster as dg
from dagster_duckdb import DuckDBResource

@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "database": DuckDBResource(
                database="data/staging/data.duckdb",
            ),
        }
    )
```

Приведённый код:

1. Сопоставляет ресурс `DuckDBResource` с объектом `Definitions`.
2. Инициализирует `DuckDBResource`, используя локальный файл `data/staging/data.duckdb` как хранилище.

Определив ресурс здесь, мы можем использовать его во всём проекте Dagster.

### Ассет DuckDB

Как и большинство баз данных, DuckDB предлагает несколько способов загрузки данных. При работе с файлами распространённый способ — оператор DuckDB [`COPY`](https://duckdb.org/docs/stable/sql/statements/copy.html). Типичная команда COPY выглядит так:

```sql
COPY {table name} FROM {source}
```

Можно указать дополнительные параметры, например тип и формат файла, но DuckDB часто правильно определяет их автоматически, поэтому здесь не будем их рассматривать.

Помимо загрузки данных в DuckDB, нужно определить целевую таблицу. Можно создать ассет, который создаёт таблицу по схеме файла и загружает этот файл:

```python
# src/dagster_and_etl/defs/assets.py
from dagster_duckdb import DuckDBResource

@dg.asset(
    kinds={"duckdb"},
)
def duckdb_table(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    import_file,
):
    table_name = "raw_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                date date,
                share_price float,
                amount float,
                spend float,
                shift float,
                spread float
            ) 
        """
        conn.execute(table_query)
        conn.execute(f"copy {table_name} from ?;", [import_file])
```

Приведённый код:

1. Подключается к DuckDB с помощью ресурса Dagster `DuckDBResource`.
2. Использует подключение DuckDB для создания таблицы `raw_data`, если она ещё не существует. Схему таблицы определяем сами, зная структуру данных.
3. Выполняет `COPY` для загрузки файла, путь к которому получен из ассета `import_file`, в таблицу `raw_data`. `COPY` добавляет записи, поэтому при повторном выполнении команды данные загрузятся ещё раз. Путь к файлу передаётся вместо заполнителя `?` как параметр запроса, а не подставляется в строку SQL, поэтому путь из конфигурации запуска не может изменить структуру запроса.

### Выполнение ассетов

Для загрузки данных достаточно этих двух ассетов. В Dagster их можно выполнить несколькими способами.

#### Командная строка (`dg launch`)

```bash
dg launch --assets import_file,duckdb_table --config-json '{"resources": {"database": {"config": {"database": "data/staging/data.duckdb"}}}, "ops": {"import_file": {"config": {"path": "2018-01-22.csv"}}}}'
```

#### Веб-интерфейс (`dg dev`)

```bash
dg dev
```

В интерфейсе материализуй ассеты, указав следующую конфигурацию запуска:

```yaml
resources:
  database:
    config:
      database: data/staging/data.duckdb
ops:
  import_file:
    config:
      path: 2018-01-22.csv
```

В обоих случаях (через CLI или интерфейс) помни, что для выполнения ассетов нужно передать путь к файлу в конфигурации запуска.

### Проверка данных

Чтобы убедиться, что всё загрузилось правильно, подключись к базе данных DuckDB с помощью [DuckDB CLI](https://duckdb.org/docs/stable/clients/cli/overview.html) и выполни запрос к только что созданной таблице.

```bash
> duckdb data/staging/data.duckdb
D SELECT * FROM raw_data;
┌────────────┬─────────────┬────────────┬────────┬──────────┬──────────┐
│    date    │ share_price │   amount   │ spend  │  shift   │  spread  │
│    date    │    float    │   float    │ float  │  float   │  float   │
├────────────┼─────────────┼────────────┼────────┼──────────┼──────────┤
│ 2018-09-28 │      264.77 │ 33597288.0 │ 270.26 │    278.0 │  260.555 │
│ 2018-09-27 │      307.52 │  7337760.0 │  312.9 │   314.96 │   306.91 │
│ 2018-09-26 │      309.58 │  7835863.0 │ 301.91 │   313.89 │ 301.1093 │
│ 2018-09-25 │      300.99 │  4472287.0 │  300.0 │    304.6 │    296.5 │
│ 2018-09-24 │      299.68 │  4834384.0 │ 298.48 │ 302.9993 │   293.58 │
│ 2018-09-21 │       299.1 │  5038497.0 │  297.7 │   300.58 │   295.37 │
│ 2018-09-20 │      298.33 │  7332477.0 │ 303.56 │   305.98 │   293.33 │
│ 2018-09-19 │      299.02 │  8264353.0 │ 280.51 │    300.0 │    280.5 │
└────────────┴─────────────┴────────────┴────────┴──────────┴──────────┘
```

{% /reading_section %}

{% reading_section mode="simple" %}

Файл нужно прочитать, преобразовать в нужный формат и записать в целевое хранилище. Завернём эту операцию в ассет, чтобы видеть результат и историю загрузок.

**Примеры и практические шаги**

### Конфигурация (Config)

Если мы создаём пайплайн загрузки файлов в хранилище данных, следует начать с файлов, которые хотим импортировать. Скорее всего, потребуется загружать несколько файлов, а со временем будут поступать новые. Поэтому не стоит жёстко привязывать пайплайн к одному файлу.

Вместо этого можно параметризовать процесс с помощью [конфигурации запуска](https://docs.dagster.io/guides/operate/configuration/run-configuration). Она позволяет динамически указывать файл для загрузки при каждом выполнении пайплайна.

Сначала определим конфигурацию запуска, в которой можно задать путь к файлу. Добавь следующий код в файл `src/dagster_and_etl/defs/assets.py`:

```python
# src/dagster_and_etl/defs/assets.py
import dagster as dg
from pathlib import Path

class IngestionFileConfig(dg.Config):
    path: str
```

Затем напишем ассет, использующий эту конфигурацию. Для удобства ассет будет искать файл в определённом каталоге относительно собственного расположения. Тогда при задании конфигурации достаточно указать имя файла, а не полный путь:

```python
@dg.asset()
def import_file(context: dg.AssetExecutionContext, config: IngestionFileConfig) -> str:
    file_path = (
        Path(__file__).absolute().parent / f"../../../data/source/{config.path}"
    )
    return str(file_path.resolve())
```

Этот ассет принимает конфигурацию запуска и возвращает строку с полным путём к файлу в каталоге `dagster_and_etl/data/source`.

### Загрузка данных

Теперь, когда мы определили загружаемый файл, можно определить место назначения. В данном случае используем [DuckDB](https://duckdb.org/). DuckDB — встраиваемая аналитическая база данных (OLAP), похожая на Redshift и Snowflake, но предназначенная для локального запуска с минимальной настройкой.

Для использования DuckDB необходимо установить соединение с базой данных. В Dagster это можно сделать с помощью ресурсов. Добавь в файл `resources.py` следующий код:

```python
# src/dagster_and_etl/defs/resources.py
import dagster as dg
from dagster_duckdb import DuckDBResource

@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "database": DuckDBResource(
                database="data/staging/data.duckdb",
            ),
        }
    )
```

Приведённый код:

1. Сопоставляет ресурс `DuckDBResource` с объектом `Definitions`.
2. Инициализирует `DuckDBResource`, используя локальный файл `data/staging/data.duckdb` как хранилище.

### Ассет DuckDB

Как и большинство баз данных, DuckDB предлагает несколько способов загрузки данных. При работе с файлами распространённый способ — оператор DuckDB [`COPY`](https://duckdb.org/docs/stable/sql/statements/copy.html). Типичная команда COPY выглядит так:

```sql
COPY {table name} FROM {source}
```

Помимо загрузки данных в DuckDB, нужно определить целевую таблицу. Можно создать ассет, который создаёт таблицу по схеме файла и загружает этот файл:

```python
# src/dagster_and_etl/defs/assets.py
from dagster_duckdb import DuckDBResource

@dg.asset(
    kinds={"duckdb"},
)
def duckdb_table(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    import_file,
):
    table_name = "raw_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                date date,
                share_price float,
                amount float,
                spend float,
                shift float,
                spread float
            ) 
        """
        conn.execute(table_query)
        conn.execute(f"copy {table_name} from ?;", [import_file])
```

Приведённый код:

1. Подключается к DuckDB с помощью ресурса Dagster `DuckDBResource`.
2. Использует подключение DuckDB для создания таблицы `raw_data`, если она ещё не существует. Схему таблицы определяем сами, зная структуру данных.
3. Выполняет `COPY` для загрузки файла, путь к которому получен из ассета `import_file`, в таблицу `raw_data`. `COPY` добавляет записи, поэтому при повторном выполнении команды данные загрузятся ещё раз. Путь к файлу передаётся вместо заполнителя `?` как параметр запроса, а не подставляется в строку SQL, поэтому путь из конфигурации запуска не может изменить структуру запроса.

#### Командная строка (`dg launch`)

```bash
dg launch --assets import_file,duckdb_table --config-json '{"resources": {"database": {"config": {"database": "data/staging/data.duckdb"}}}, "ops": {"import_file": {"config": {"path": "2018-01-22.csv"}}}}'
```

#### Веб-интерфейс (`dg dev`)

```bash
dg dev
```

В интерфейсе материализуй ассеты, указав следующую конфигурацию запуска:

```yaml
resources:
  database:
    config:
      database: data/staging/data.duckdb
ops:
  import_file:
    config:
      path: 2018-01-22.csv
```

### Проверка данных

Чтобы убедиться, что всё загрузилось правильно, подключись к базе данных DuckDB с помощью [DuckDB CLI](https://duckdb.org/docs/stable/clients/cli/overview.html) и выполни запрос к только что созданной таблице.

```bash
> duckdb data/staging/data.duckdb
D SELECT * FROM raw_data;
┌────────────┬─────────────┬────────────┬────────┬──────────┬──────────┐
│    date    │ share_price │   amount   │ spend  │  shift   │  spread  │
│    date    │    float    │   float    │ float  │  float   │  float   │
├────────────┼─────────────┼────────────┼────────┼──────────┼──────────┤
│ 2018-09-28 │      264.77 │ 33597288.0 │ 270.26 │    278.0 │  260.555 │
│ 2018-09-27 │      307.52 │  7337760.0 │  312.9 │   314.96 │   306.91 │
│ 2018-09-26 │      309.58 │  7835863.0 │ 301.91 │   313.89 │ 301.1093 │
│ 2018-09-25 │      300.99 │  4472287.0 │  300.0 │    304.6 │    296.5 │
│ 2018-09-24 │      299.68 │  4834384.0 │ 298.48 │ 302.9993 │   293.58 │
│ 2018-09-21 │       299.1 │  5038497.0 │  297.7 │   300.58 │   295.37 │
│ 2018-09-20 │      298.33 │  7332477.0 │ 303.56 │   305.98 │   293.33 │
│ 2018-09-19 │      299.02 │  8264353.0 │ 280.51 │    300.0 │    280.5 │
└────────────┴─────────────┴────────────┴────────┴──────────┴──────────┘
```

{% /reading_section %}

## Целостность данных {% #2-data-integrity %}

{% reading_section mode="original" %}

Наш ETL-пайплайн уже успешно выполняется. Мы передаём файл, и он загружается в DuckDB. Отсутствие ошибок при загрузке радует, но есть кое-что хуже неработающего пайплайна — пайплайн, загружающий некорректные данные.

Некачественные данные могут причинить больше вреда рабочему процессу ETL, чем просто завершившееся ошибкой задание. После загрузки некорректных данных возможен каскадный эффект, затрагивающий всех нижестоящих потребителей и приложения. При исправлении ошибки нужно не только устранить исходную причину, но и восстановить каждый зависящий от неё процесс.

Во многих случаях загружаемые данные поступают из систем, которые мы не контролируем. Часто мы считаем такие системы самостоятельными источниками истины и предполагаем, что в них действуют правила валидации. Однако если известны конкретные свойства данных, способные нарушить работу пайплайна или его результатов, критически важно включить проверки в процесс загрузки.

### Проверки ассетов (Asset checks)

В Dagster одним из способов валидации данных являются проверки ассетов. Они позволяют определить логику проверки соответствия заданным стандартам качества. Например, можно добавить проверку к ассету `import_file`, чтобы убедиться, что структура и содержимое файла соответствуют ожиданиям.

Начнём с написания проверки, гарантирующей, что столбец "share_price" содержит только допустимые ненулевые значения. Прежде чем перейти к проверке ассета, посмотрим, как могла бы выглядеть логика обычного чтения файла:

```python {% obfuscated="true" %}
import csv

with open("my_file.csv", mode="r", encoding="utf-8") as file:
    reader = csv.DictReader(file)
    data = (row for row in reader)

    for row in data:
        if float(row["share_price"]) <= 0:
            raise ValueError("Share price is invalid")
```

Нужно прочитать файл, перебрать строки и выбросить исключение, если обнаружится строка, не удовлетворяющая критериям.

Вот аналогичная логика внутри проверки ассета:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
import csv

@dg.asset_check(
    asset=import_file,
    blocking=True,
    description="Ensure file contains no zero value shares",
)
def not_empty(
    context: dg.AssetCheckExecutionContext,
    import_file,
) -> dg.AssetCheckResult:
    with open(import_file, mode="r", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        data = (row for row in reader)

        for row in data:
            if float(row["share_price"]) <= 0:
                return dg.AssetCheckResult(
                    passed=False,
                    metadata={"'share' is below 0": row},
                )

    return dg.AssetCheckResult(
        passed=True,
    )
```

Приведённый код:

1. Использует декоратор `@dg.asset_check` для определения проверки ассета. Он ссылается на ассет `import_file` и задаёт `blocking=True`, что предотвращает выполнение нижестоящих ассетов при провале проверки.
2. Получает путь к файлу, возвращённый ассетом `import_file`, и разбирает его как CSV.
3. Перебирает строки и проверяет, меньше или равно нулю значение "share_price".
4. Если строка не проходит валидацию, `AssetCheckResult` сообщает о провале; иначе проверка проходит успешно.

При запуске `dg dev` для просмотра ассетов пайплайна дополнительный узел на графе не появится, поскольку проверка визуально привязана к ассету import_file.

Теперь при повторном выполнении пайплайна на узле `import_file` появится зелёная точка, если проверка пройдена. Она обозначает успешную материализацию и валидацию.

Если проверка провалится, точка станет красной, а нижестоящий ассет не выполнится. Это помогает обнаруживать проблемы с данными на ранних этапах.

{% /reading_section %}

{% reading_section mode="simple" %}

Успешный запуск ещё не гарантирует хорошие данные. Проверяй схему, количество записей и ожидаемые значения: пустой или испорченный файл не должен незаметно превратиться в корректный ассет.

**Примеры и практические шаги**

### Проверки ассетов (Asset checks)

Начнём с написания проверки, гарантирующей, что столбец "share_price" содержит только допустимые ненулевые значения. Прежде чем перейти к проверке ассета, посмотрим, как могла бы выглядеть логика обычного чтения файла:

```python {% obfuscated="true" %}
import csv

with open("my_file.csv", mode="r", encoding="utf-8") as file:
    reader = csv.DictReader(file)
    data = (row for row in reader)

    for row in data:
        if float(row["share_price"]) <= 0:
            raise ValueError("Share price is invalid")
```

Вот аналогичная логика внутри проверки ассета:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
import csv

@dg.asset_check(
    asset=import_file,
    blocking=True,
    description="Ensure file contains no zero value shares",
)
def not_empty(
    context: dg.AssetCheckExecutionContext,
    import_file,
) -> dg.AssetCheckResult:
    with open(import_file, mode="r", encoding="utf-8") as file:
        reader = csv.DictReader(file)
        data = (row for row in reader)

        for row in data:
            if float(row["share_price"]) <= 0:
                return dg.AssetCheckResult(
                    passed=False,
                    metadata={"'share' is below 0": row},
                )

    return dg.AssetCheckResult(
        passed=True,
    )
```

Приведённый код:

1. Использует декоратор `@dg.asset_check` для определения проверки ассета. Он ссылается на ассет `import_file` и задаёт `blocking=True`, что предотвращает выполнение нижестоящих ассетов при провале проверки.
2. Получает путь к файлу, возвращённый ассетом `import_file`, и разбирает его как CSV.
3. Перебирает строки и проверяет, меньше или равно нулю значение "share_price".
4. Если строка не проходит валидацию, `AssetCheckResult` сообщает о провале; иначе проверка проходит успешно.

{% /reading_section %}

## Партиции {% #3-partitions %}

{% reading_section mode="original" %}

При выполнении ETL-пайплайнов в рабочем окружении важно надёжно отслеживать, какие данные загружены, особенно когда пайплайн работает уже давно и имеет большую историю запусков.

Без структурированного подхода становится сложно управлять обработанными данными. Как узнать, какие файлы ещё нужно обработать? Dagster решает эту задачу с помощью партиций. Партиции позволяют разбить данные на более мелкие логические сегменты: например, по дате, региону или категории. Каждый сегмент можно рассматривать и отслеживать как отдельную единицу, связанную с конкретным выполнением.

Партиции можно привязывать к ассетам. Настройка ассета с партициями позволяет:

- Материализовывать и обновлять только определённые партиции, избегая повторной обработки неизменившихся данных.
- Запускать целевые backfill для повторной обработки исторических данных или восстановления после сбоев без повторного запуска всего пайплайна.
- Независимо отслеживать состояние и происхождение данных каждой партиции, улучшая прозрачность и контроль рабочих процессов.

### Создание партиций

Вернёмся к ассету `import_file`. Как логично разделить данные, если у нас три файла со следующими именами?

- 2018-01-22.csv
- 2018-01-23.csv
- 2018-01-24.csv

Судя по именам, каждый файл соответствует определённому дню. Это подходящий случай для дневных партиций, которые можно настроить в Dagster следующим образом:

```python
partitions_def = dg.DailyPartitionsDefinition(
    start_date="2018-01-21",
    end_date="2018-01-24",
)
```

Это определение создаёт партиции для заданного диапазона дат января 2018 года. Если убрать верхнюю границу (`end_date`), оно будет охватывать дни начиная с 2018-01-22 до настоящего времени. Это полезно при поступлении новых файлов, но в данном примере ограничимся днями, соответствующими локальным файлам.

### Партиционированные ассеты

Теперь, когда определение партиций готово, используем его в новом ассете `import_partition_file`. Этот ассет будет использовать ключ партиции вместо конфигурации запуска `FilePath`, чтобы определить обрабатываемый файл.

Основная логика ассета остаётся прежней, но теперь можно запускать пайплайн для каждого дня заданного диапазона, причём каждой партиции соответствует файл за эту дату. Это позволяет масштабировать выполнение, отслеживать прогресс по партициям и при необходимости повторно обрабатывать отдельные дни:

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    partitions_def=partitions_def,
)
def import_partition_file(context: dg.AssetExecutionContext) -> str:
    file_path = (
        Path(__file__).absolute().parent
        / f"../../../data/source/{context.partition_key}.csv"
    )
    return str(file_path.resolve())
```

Наконец, создадим новый нижестоящий ассет, зависящий от партиционированных данных:

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    kinds={"duckdb"},
    partitions_def=partitions_def,
)
def duckdb_partition_table(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    import_partition_file,
):
    table_name = "raw_partition_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                date date,
                share_price float,
                amount float,
                spend float,
                shift float,
                spread float
            ) 
        """
        conn.execute(table_query)
        conn.execute(
            f"delete from {table_name} where date = ?;", [context.partition_key]
        )
        conn.execute(f"copy {table_name} from ?;", [import_partition_file])
```

Это очень похоже на исходную логику, за исключением двух ключевых отличий:

1. Теперь в декораторе `@dg.asset decorator` указывается определение партиций (`partitions_def`).
2. Добавлен SQL-оператор `delete from...`, удаляющий из таблицы записи для конкретной даты партиции. Это обеспечивает идемпотентность повторной загрузки и позволяет выполнять backfill без дублирования данных.

Удаление данных из таблицы перед загрузкой новых — один из способов достижения идемпотентности. Другой подход заключается в импорте поступающих данных в промежуточное хранилище с последующим выполнением upsert в итоговую таблицу. Его преимущество — сохранение существующих данных в итоговой таблице при ошибке копирования. Хотя промежуточное хранилище обычно обеспечивает большую устойчивость, в этом курсе мы используем более простой метод `delete from...`.

### Выполнение партиций

Как и при импорте файлов, можно инициировать выполнение конкретных партиций. Чтобы загрузить те же данные, что и ранее, достаточно выбрать партицию "2018-01-22".

{% /reading_section %}

{% reading_section mode="simple" %}

Если файл приходит каждый месяц, не стоит перечитывать все месяцы при каждом запуске. Сделаем отдельную партицию на период: Dagster сможет обновить только выбранную часть.

**Примеры и практические шаги**

Партиции можно привязывать к ассетам. Настройка ассета с партициями позволяет:

- Материализовывать и обновлять только определённые партиции, избегая повторной обработки неизменившихся данных.
- Запускать целевые backfill для повторной обработки исторических данных или восстановления после сбоев без повторного запуска всего пайплайна.
- Независимо отслеживать состояние и происхождение данных каждой партиции, улучшая прозрачность и контроль рабочих процессов.

### Создание партиций

Вернёмся к ассету `import_file`. Как логично разделить данные, если у нас три файла со следующими именами?

- 2018-01-22.csv
- 2018-01-23.csv
- 2018-01-24.csv

Судя по именам, каждый файл соответствует определённому дню. Это подходящий случай для дневных партиций, которые можно настроить в Dagster следующим образом:

```python
partitions_def = dg.DailyPartitionsDefinition(
    start_date="2018-01-21",
    end_date="2018-01-24",
)
```

Это определение создаёт партиции для заданного диапазона дат января 2018 года. Если убрать верхнюю границу (`end_date`), оно будет охватывать дни начиная с 2018-01-22 до настоящего времени. Это полезно при поступлении новых файлов, но в данном примере ограничимся днями, соответствующими локальным файлам.

### Партиционированные ассеты

Основная логика ассета остаётся прежней, но теперь можно запускать пайплайн для каждого дня заданного диапазона, причём каждой партиции соответствует файл за эту дату. Это позволяет масштабировать выполнение, отслеживать прогресс по партициям и при необходимости повторно обрабатывать отдельные дни:

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    partitions_def=partitions_def,
)
def import_partition_file(context: dg.AssetExecutionContext) -> str:
    file_path = (
        Path(__file__).absolute().parent
        / f"../../../data/source/{context.partition_key}.csv"
    )
    return str(file_path.resolve())
```

Наконец, создадим новый нижестоящий ассет, зависящий от партиционированных данных:

```python
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    kinds={"duckdb"},
    partitions_def=partitions_def,
)
def duckdb_partition_table(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    import_partition_file,
):
    table_name = "raw_partition_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                date date,
                share_price float,
                amount float,
                spend float,
                shift float,
                spread float
            ) 
        """
        conn.execute(table_query)
        conn.execute(
            f"delete from {table_name} where date = ?;", [context.partition_key]
        )
        conn.execute(f"copy {table_name} from ?;", [import_partition_file])
```

Это очень похоже на исходную логику, за исключением двух ключевых отличий:

1. Теперь в декораторе `@dg.asset decorator` указывается определение партиций (`partitions_def`).
2. Добавлен SQL-оператор `delete from...`, удаляющий из таблицы записи для конкретной даты партиции. Это обеспечивает идемпотентность повторной загрузки и позволяет выполнять backfill без дублирования данных.

{% /reading_section %}

## Сложные партиции {% #4-complex-partitions %}

{% reading_section mode="original" %}

Партиции по времени обычно легко реализовать. Они следуют регулярным закономерностям (день, неделя, месяц) и имеют предсказуемые границы.

Но что делать, если поступающие данные не следуют фиксированному шаблону? Например, если данные сгруппированы по имени клиента? В таком случае набор партиций может меняться со временем по мере появления новых клиентов.

Как организовать партиции, чтобы отслеживать входные данные даже при нерегулярном поступлении?

### Динамические партиции

Помимо партиций по времени Dagster поддерживает динамические партиции. Они обеспечивают большую гибкость. В отличие от временных партиций, динамические позволяют точно управлять включаемыми значениями и расширять набор партиций по мере появления новых категорий данных (например, имён клиентов).

Создать динамическое определение партиций просто. Нужно только имя:

```python
dynamic_partitions_def = dg.DynamicPartitionsDefinition(name="dynamic_partition")
```

Так определяется набор динамических партиций с именем "dynamic_partition", в который можно добавить любые необходимые партиции.

### Ассеты с динамическими партициями

По аналогии с временными партициями создадим новый набор ассетов. Логика ассета вновь остаётся прежней, но используется динамическое определение партиций:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    partitions_def=dynamic_partitions_def,
)
def import_dynamic_partition_file(context: dg.AssetExecutionContext) -> str:
    file_path = (
        Path(__file__).absolute().parent
        / f"../../../data/source/{context.partition_key}.csv"
    )
    return str(file_path.resolve())
```

Если теперь попробовать выполнить этот ассет в Dagster, окажется, что его нельзя материализовать. Причина в том, что в `dynamic_partitions_def` ещё не добавлены партиции. Это ожидаемо: по умолчанию динамические партиции пусты и не имеют встроенной логики определения допустимых ключей. Мы сами регистрируем значения партиций, которые хотим выполнить.

Перед запуском пайплайна определим нижестоящий ассет, загружающий данные в DuckDB с использованием значений динамических партиций:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    kinds={"duckdb"},
    partitions_def=dynamic_partitions_def,
)
def duckdb_dynamic_partition_table(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    import_dynamic_partition_file,
):
    table_name = "raw_dynamic_partition_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                date date,
                share_price float,
                amount float,
                spend float,
                shift float,
                spread float
            ) 
        """
        conn.execute(table_query)
        conn.execute(
            f"delete from {table_name} where date = ?;", [context.partition_key]
        )
        conn.execute(f"copy {table_name} from ?;", [import_dynamic_partition_file])
```

Эта настройка очень похожа на ранее созданные дневные партиции. Но как это работает на практике? Для понимания различий рассмотрим способы запуска партиционированных пайплайнов. Каждый тип требует своего подхода к расписаниям и оркестрации в зависимости от того, как и когда появляются новые данные.

{% /reading_section %}

{% reading_section mode="simple" %}

Иногда даты недостаточно: у данных может быть ещё регион или категория. Многомерная партиция — адрес отдельного куска данных по нескольким координатам.

**Примеры и практические шаги**

### Динамические партиции

Создать динамическое определение партиций просто. Нужно только имя:

```python
dynamic_partitions_def = dg.DynamicPartitionsDefinition(name="dynamic_partition")
```

### Ассеты с динамическими партициями

По аналогии с временными партициями создадим новый набор ассетов. Логика ассета вновь остаётся прежней, но используется динамическое определение партиций:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    partitions_def=dynamic_partitions_def,
)
def import_dynamic_partition_file(context: dg.AssetExecutionContext) -> str:
    file_path = (
        Path(__file__).absolute().parent
        / f"../../../data/source/{context.partition_key}.csv"
    )
    return str(file_path.resolve())
```

Перед запуском пайплайна определим нижестоящий ассет, загружающий данные в DuckDB с использованием значений динамических партиций:

```python {% obfuscated="true" %}
# src/dagster_and_etl/defs/assets.py
@dg.asset(
    kinds={"duckdb"},
    partitions_def=dynamic_partitions_def,
)
def duckdb_dynamic_partition_table(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    import_dynamic_partition_file,
):
    table_name = "raw_dynamic_partition_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                date date,
                share_price float,
                amount float,
                spend float,
                shift float,
                spread float
            ) 
        """
        conn.execute(table_query)
        conn.execute(
            f"delete from {table_name} where date = ?;", [context.partition_key]
        )
        conn.execute(f"copy {table_name} from ?;", [import_dynamic_partition_file])
```

Эта настройка очень похожа на ранее созданные дневные партиции. Но как это работает на практике? Для понимания различий рассмотрим способы запуска партиционированных пайплайнов. Каждый тип требует своего подхода к расписаниям и оркестрации в зависимости от того, как и когда появляются новые данные.

{% /reading_section %}

## Запуск партиций {% #5-triggering-partitions %}

{% reading_section mode="original" %}

Выбор способа автоматизации пайплайнов во многом зависит от того, как поступают данные. На высоком уровне существуют две основные стратегии: выполнение по расписанию и выполнение по событиям.

### ETL по расписанию

ETL-пайплайны по расписанию выполняются через фиксированные интервалы. Это хорошо подходит для данных, поступающих регулярно. Например, если файл загружается каждое утро в 5:00, можно запланировать ETL-процесс на 5:15, оставив небольшой запас времени.

Выполнение по расписанию — простой и распространённый подход к ETL. Он легко настраивается, надёжен и хорошо интегрируется с большинством оркестраторов. Однако ему не хватает гибкости. Что произойдёт, если файл поступит с опозданием, например в 5:45? Без надлежащих уведомлений сбой пайплайна может остаться незамеченным. Даже при наличии уведомлений придётся вручную проверить поступление файла и инициировать разовый запуск для его обработки.

### Событийный ETL

Событийные пайплайны запускаются при изменении состояния, например при появлении нового файла. В этой модели неважно, когда поступил файл (в 5:00, 5:45 или 8:00). Именно обнаружение нового файла запускает пайплайн.

Этот подход гибче и быстрее реагирует на изменения, но требует дополнительной сложности. Нужен способ отслеживания состояния, чтобы система знала, какие файлы уже обработаны, а какие являются новыми. Иначе возможны повторная обработка или пропуск данных.

### Автоматизация в Dagster

Наши два партиционированных пайплайна демонстрируют различия между стратегиями. Ассеты с партициями по времени подходят для расписания, а ассеты с динамическими партициями будут использовать сенсор — механизм Dagster для событийных архитектур.

### Реализация расписаний

Для пайплайна по расписанию используем ассеты, связанные с определением партиций `DailyPartitionsDefinition`. Напомним: для выполнения ассета такое определение требует конкретной даты (например, "2018-01-22").

Поскольку встроенный класс Dagster `DailyPartitionsDefinition` генерирует регулярный набор дневных партиций, Dagster может автоматически создать соответствующее расписание. Достаточно передать задание, которое нужно выполнять, и определить периодичность. Dagster сам сформирует подходящий ключ партиции для каждого запуска:

```python
import dagster as dg

import dagster_and_etl.defs.jobs as jobs

asset_partitioned_schedule = dg.build_schedule_from_partitioned_job(
    jobs.import_partition_job,
)
```

Это упрощает настройку надёжного автоматического ETL для любых сценариев регулярного поступления данных.

### Реализация событийного выполнения

Как уже упоминалось, событийные пайплайны немного сложнее, поскольку требуют хранения состояния: необходимо знать, какие данные уже обработаны, а какие являются новыми. Хорошая новость в том, что Dagster берёт на себя большую часть сложностей управления состоянием благодаря абстракции сенсоров.

Сенсоры Dagster позволяют отслеживать внешние системы, например облачное хранилище, и инициировать запуски пайплайна при обнаружении новых данных. Они особенно полезны при работе с динамическими партициями, для которых набор допустимых ключей не всегда известен заранее.

Вот пример сенсора для ассета с динамическими партициями. Сначала определим задание:

```python
# src/dagster_and_etl/defs/jobs.py
import dagster as dg

import dagster_and_etl.defs.assets as assets

import_dynamic_partition_job = dg.define_asset_job(
    name="import_dynamic_partition_job",
    selection=[
        assets.import_dynamic_partition_file,
        assets.duckdb_dynamic_partition_table,
    ],
)
```

Затем определим сенсор:

```python
# src/dagster_and_etl/defs/sensors.py
import json
import os
from pathlib import Path

import dagster as dg

import dagster_and_etl.defs.jobs as jobs
from dagster_and_etl.defs.assets import dynamic_partitions_def

@dg.sensor(target=jobs.import_dynamic_partition_job)
def dynamic_sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    file_path = Path(__file__).absolute().parent / "../../../data/source/"

    previous_state = json.loads(context.cursor) if context.cursor else {}
    current_state = {}
    runs_to_request = []
    dynamic_partitions_requests = []

    for filename in os.listdir(file_path):
        if filename not in previous_state:
            partition_key = filename.split(".")[0]
            last_modified = os.path.getmtime(file_path)
            current_state[filename] = last_modified

            dynamic_partitions_requests.append(partition_key)
            runs_to_request.append(
                dg.RunRequest(
                    run_key=filename,
                    partition_key=partition_key,
                )
            )

    return dg.SensorResult(
        run_requests=runs_to_request,
        cursor=json.dumps(current_state),
        dynamic_partitions_requests=[
            dynamic_partitions_def.build_add_request(dynamic_partitions_requests)
        ],
    )
```

Приведённый код:

1. Определяет сенсор с помощью декоратора `dg.sensor` для задания `import_dynamic_partition_job`.
2. Получает текущее состояние из `context` сенсора. Оно отражает историю уже обработанных сенсором данных.
3. Перебирает файлы в каталоге `data/sources` и определяет, появились ли новые файлы с момента последнего выполнения сенсора.
4. Инициирует выполнение `import_dynamic_partition_job` для всех добавленных файлов.

Если теперь включить сенсор, он инициирует выполнение для всех трёх файлов каталога `data/sources`.

Такие событийные пайплайны могут быть устойчивее и быстрее реагировать на изменения, но важно учитывать несколько обстоятельств.

Во-первых, нужен доступ к системе, состояние которой проверяется. В нашем примере проблем нет, поскольку наблюдение ведётся за локальной файловой системой. Но если файлы находятся в удалённой системе, к которой нет полного доступа на чтение, возможности надёжного обнаружения изменений могут быть ограничены.

Также необходимо обеспечить эффективность логики сенсора. Например, при чтении бакета S3 с тысячами файлов сенсору пришлось бы опрашивать весь бакет при каждом выполнении. Чтобы избежать этого, часто лучше фильтровать файлы по конкретному префиксу или пути каталога, уменьшая область каждого сканирования.

Наконец, подумай о том, что произойдёт при первом включении сенсора. Поскольку сенсоры обычно обнаруживают всё, что ещё не обработано, первое выполнение может инициировать множество событий, пытаясь обработать всё сразу.

{% /reading_section %}

{% reading_section mode="simple" %}

После объявления партиций надо решить, кто их запускает. Можно выбрать ключ вручную или автоматизировать запуск нужной части, не пересчитывая остальные.

**Примеры и практические шаги**

### Реализация расписаний

Поскольку встроенный класс Dagster `DailyPartitionsDefinition` генерирует регулярный набор дневных партиций, Dagster может автоматически создать соответствующее расписание. Достаточно передать задание, которое нужно выполнять, и определить периодичность. Dagster сам сформирует подходящий ключ партиции для каждого запуска:

```python
import dagster as dg

import dagster_and_etl.defs.jobs as jobs

asset_partitioned_schedule = dg.build_schedule_from_partitioned_job(
    jobs.import_partition_job,
)
```

Это упрощает настройку надёжного автоматического ETL для любых сценариев регулярного поступления данных.

### Реализация событийного выполнения

Вот пример сенсора для ассета с динамическими партициями. Сначала определим задание:

```python
# src/dagster_and_etl/defs/jobs.py
import dagster as dg

import dagster_and_etl.defs.assets as assets

import_dynamic_partition_job = dg.define_asset_job(
    name="import_dynamic_partition_job",
    selection=[
        assets.import_dynamic_partition_file,
        assets.duckdb_dynamic_partition_table,
    ],
)
```

Затем определим сенсор:

```python
# src/dagster_and_etl/defs/sensors.py
import json
import os
from pathlib import Path

import dagster as dg

import dagster_and_etl.defs.jobs as jobs
from dagster_and_etl.defs.assets import dynamic_partitions_def

@dg.sensor(target=jobs.import_dynamic_partition_job)
def dynamic_sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    file_path = Path(__file__).absolute().parent / "../../../data/source/"

    previous_state = json.loads(context.cursor) if context.cursor else {}
    current_state = {}
    runs_to_request = []
    dynamic_partitions_requests = []

    for filename in os.listdir(file_path):
        if filename not in previous_state:
            partition_key = filename.split(".")[0]
            last_modified = os.path.getmtime(file_path)
            current_state[filename] = last_modified

            dynamic_partitions_requests.append(partition_key)
            runs_to_request.append(
                dg.RunRequest(
                    run_key=filename,
                    partition_key=partition_key,
                )
            )

    return dg.SensorResult(
        run_requests=runs_to_request,
        cursor=json.dumps(current_state),
        dynamic_partitions_requests=[
            dynamic_partitions_def.build_add_request(dynamic_partitions_requests)
        ],
    )
```

Приведённый код:

1. Определяет сенсор с помощью декоратора `dg.sensor` для задания `import_dynamic_partition_job`.
2. Получает текущее состояние из `context` сенсора. Оно отражает историю уже обработанных сенсором данных.
3. Перебирает файлы в каталоге `data/sources` и определяет, появились ли новые файлы с момента последнего выполнения сенсора.
4. Инициирует выполнение `import_dynamic_partition_job` для всех добавленных файлов.

{% /reading_section %}

## Облачное хранилище {% #6-cloud-storage %}

{% reading_section mode="original" %}

Что, если нужно изменить источник ETL-пайплайна с локальных файлов на облачное хранилище? В большинстве реальных сценариев данные хранятся не локально, а в управляемом хранилище вроде Amazon S3. Рассмотрим, как изменить ассеты Dagster для поддержки S3 в качестве источника пайплайна загрузки.

**Примечание:** мы не будем запускать этот код, поскольку не настраиваем настоящий бакет S3 для тестирования. Вместо этого сосредоточимся на изменениях структуры и архитектуры, необходимых для интеграции.

### Переопределение конфигурации запуска

Если ты впервые сталкиваешься с AWS Simple Storage Service (S3): S3 — облачный сервис объектного хранения, позволяющий загружать и получать данные с помощью бакетов и путей (которые в действительности являются префиксами ключей).

```bash
s3://<bucket-name>/<optional-folder-path>/<object-name>
```

Для динамической загрузки из S3 определим новую схему конфигурации IngestionFileS3Config. Она будет содержать два поля:

| Свойство | Тип | Описание |
| --- | --- | --- |
| `bucket` | string | Имя бакета S3 |
| `path` | string | Путь к объекту внутри бакета S3 |

Как будет выглядеть конфигурация запуска `IngestionFileS3Config`?

```python {% obfuscated="true" %}
class IngestionFileS3Config(dg.Config):
    bucket: str
    path: str
```

Её можно представить одной строкой (например, полным S3 URI), но разделять бакет и путь часто практичнее, особенно если пайплайны повторно используют один бакет для разных наборов данных.

### Ассеты S3

Обновим ассеты import_file и duckdb_table для поддержки загрузки из S3. Важно знать, что DuckDB может загружать данные непосредственно из S3 с помощью оператора COPY:

```sql
COPY my_table FROM 's3://my-bucket/my-file.csv' (FORMAT CSV, HEADER);
```

Без настройки учётных данных этот подход работает, только если бакет S3 публичный. Большинство реальных бакетов приватные, но в этом примере предположим, что бакет общедоступен и не требует аутентификации.

С учётом этого обновим код ассетов:

```python {% obfuscated="true" %}
@dg.asset(
    kinds={"s3"},
)
def import_file_s3(
    context: dg.AssetExecutionContext,
    config: IngestionFileS3Config,
) -> str:
    s3_path = f"s3://{config.bucket}/{config.path}"
    return s3_path


@dg.asset(
    kinds={"duckdb"},
)
def duckdb_table_s3(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    import_file_s3: str,
):
    table_name = "raw_s3_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                date date,
                share_price float,
                amount float,
                spend float,
                shift float,
                spread float
            ) 
        """
        conn.execute(table_query)
        conn.execute(
            f"copy {table_name} from ? (format csv, header);", [import_file_s3]
        )
```

При переходе от локальных файлов к облачному хранилищу требуется не так много изменений. Главное: загрузка статических файлов из S3 во многом аналогична загрузке из локальной файловой системы. Все уже рассмотренные шаблоны и инструменты (партиции, расписания, сенсоры) остаются применимыми. Независимо от расположения файла логика определения и оркестрации ассетов данных по большей части не меняется.

{% /reading_section %}

{% reading_section mode="simple" %}

Локальный файл виден только тому компьютеру, где лежит. Объектное хранилище даёт общий адрес для файлов; доступ к нему лучше вынести в ресурс.

**Примеры и практические шаги**

### Переопределение конфигурации запуска

Если ты впервые сталкиваешься с AWS Simple Storage Service (S3): S3 — облачный сервис объектного хранения, позволяющий загружать и получать данные с помощью бакетов и путей (которые в действительности являются префиксами ключей).

```bash
s3://<bucket-name>/<optional-folder-path>/<object-name>
```

Для динамической загрузки из S3 определим новую схему конфигурации IngestionFileS3Config. Она будет содержать два поля:

| Свойство | Тип | Описание |
| --- | --- | --- |
| `bucket` | string | Имя бакета S3 |
| `path` | string | Путь к объекту внутри бакета S3 |

Как будет выглядеть конфигурация запуска `IngestionFileS3Config`?

```python {% obfuscated="true" %}
class IngestionFileS3Config(dg.Config):
    bucket: str
    path: str
```

### Ассеты S3

Обновим ассеты import_file и duckdb_table для поддержки загрузки из S3. Важно знать, что DuckDB может загружать данные непосредственно из S3 с помощью оператора COPY:

```sql
COPY my_table FROM 's3://my-bucket/my-file.csv' (FORMAT CSV, HEADER);
```

С учётом этого обновим код ассетов:

```python {% obfuscated="true" %}
@dg.asset(
    kinds={"s3"},
)
def import_file_s3(
    context: dg.AssetExecutionContext,
    config: IngestionFileS3Config,
) -> str:
    s3_path = f"s3://{config.bucket}/{config.path}"
    return s3_path


@dg.asset(
    kinds={"duckdb"},
)
def duckdb_table_s3(
    context: dg.AssetExecutionContext,
    database: DuckDBResource,
    import_file_s3: str,
):
    table_name = "raw_s3_data"
    with database.get_connection() as conn:
        table_query = f"""
            create table if not exists {table_name} (
                date date,
                share_price float,
                amount float,
                spend float,
                shift float,
                spread float
            ) 
        """
        conn.execute(table_query)
        conn.execute(
            f"copy {table_name} from ? (format csv, header);", [import_file_s3]
        )
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
