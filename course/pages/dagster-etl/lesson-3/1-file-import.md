---
title: 'Урок 3: Импорт файлов'
module: 'dagster_etl'
lesson: '3'
readingMode: true
---

# Импорт файлов

{% reading_section mode="original" %}

Как уже говорилось, начнём с загрузки файла в хранилище данных. Для простоты используем локальный файл и локальный экземпляр DuckDB, но те же принципы применимы независимо от источника и назначения. Этот пайплайн легко адаптировать для получения данных из другого хранилища и загрузки их в другое хранилище данных.

## Конфигурация (Config)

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

## Загрузка данных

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

## Ассет DuckDB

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

## Выполнение ассетов

Для загрузки данных достаточно этих двух ассетов. В Dagster их можно выполнить несколькими способами.

### Командная строка (`dg launch`)

```bash
dg launch --assets import_file,duckdb_table --config-json '{"resources": {"database": {"config": {"database": "data/staging/data.duckdb"}}}, "ops": {"import_file": {"config": {"path": "2018-01-22.csv"}}}}'
```

### Веб-интерфейс (`dg dev`)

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

## Проверка данных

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

## Конфигурация (Config)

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

## Загрузка данных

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

## Ассет DuckDB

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

### Командная строка (`dg launch`)

```bash
dg launch --assets import_file,duckdb_table --config-json '{"resources": {"database": {"config": {"database": "data/staging/data.duckdb"}}}, "ops": {"import_file": {"config": {"path": "2018-01-22.csv"}}}}'
```

### Веб-интерфейс (`dg dev`)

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

## Проверка данных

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

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
