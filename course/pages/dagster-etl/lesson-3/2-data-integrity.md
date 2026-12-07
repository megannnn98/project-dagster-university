---
title: 'Урок 3: Целостность данных'
module: 'dagster_etl'
lesson: '3'
readingMode: true
---

# Целостность данных

{% reading_section mode="original" %}

Наш ETL-пайплайн уже успешно выполняется. Мы передаём файл, и он загружается в DuckDB. Отсутствие ошибок при загрузке радует, но есть кое-что хуже неработающего пайплайна — пайплайн, загружающий некорректные данные.

Некачественные данные могут причинить больше вреда рабочему процессу ETL, чем просто завершившееся ошибкой задание. После загрузки некорректных данных возможен каскадный эффект, затрагивающий всех нижестоящих потребителей и приложения. При исправлении ошибки нужно не только устранить исходную причину, но и восстановить каждый зависящий от неё процесс.

Во многих случаях загружаемые данные поступают из систем, которые мы не контролируем. Часто мы считаем такие системы самостоятельными источниками истины и предполагаем, что в них действуют правила валидации. Однако если известны конкретные свойства данных, способные нарушить работу пайплайна или его результатов, критически важно включить проверки в процесс загрузки.

## Проверки ассетов (Asset checks)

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

## Проверки ассетов (Asset checks)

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

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
