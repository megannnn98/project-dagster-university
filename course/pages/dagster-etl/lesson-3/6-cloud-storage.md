---
title: 'Урок 3: Облачное хранилище'
module: 'dagster_etl'
lesson: '3'
readingMode: true
---

# Облачное хранилище

{% reading_section mode="original" %}

Что, если нужно изменить источник ETL-пайплайна с локальных файлов на облачное хранилище? В большинстве реальных сценариев данные хранятся не локально, а в управляемом хранилище вроде Amazon S3. Рассмотрим, как изменить ассеты Dagster для поддержки S3 в качестве источника пайплайна загрузки.

**Примечание:** мы не будем запускать этот код, поскольку не настраиваем настоящий бакет S3 для тестирования. Вместо этого сосредоточимся на изменениях структуры и архитектуры, необходимых для интеграции.

## Переопределение конфигурации запуска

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

## Ассеты S3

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

## Переопределение конфигурации запуска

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

## Ассеты S3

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
