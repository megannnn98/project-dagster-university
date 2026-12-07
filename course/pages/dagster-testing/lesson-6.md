---
title: "Урок 6: Лучшие практики Dagster"
module: dagster_testing
lesson: "6"
readingMode: true
---

# Урок 6: Лучшие практики Dagster

[К оглавлению курса](/dagster-testing)

## Содержание

- [Обзор](#0-overview)
- [Проверки ассетов](#1-asset-checks)
- [Definitions](#2-definitions)
- [Тестирование других объектов Dagster](#3-dagster-objects)
- [Code locations](#4-code-locations)
- [Антипаттерны, которых следует избегать](#5-anti-patterns)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

Всё, что мы изучили до сих пор, относится к общим лучшим практикам тестирования на Python. Мы научились применять модульное тестирование, mock-объекты и интеграционное тестирование в контексте Dagster, но эти подходы универсальны и применимы практически к любому коду.

В этом заключительном уроке мы обсудим специфичные для Dagster аспекты тестирования. Рассмотрим возможности Dagster, помогающие эксплуатировать платформу в production, и тесты, которые стоит добавить в проект, чтобы уверенно развивать его.

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь проверим вещи, которые специфичны для Dagster: качество данных, сборку Definitions и запуск отдельных объектов.

{% /reading_section %}

## Проверки ассетов {% #1-asset-checks %}

{% reading_section mode="original" %}

Один из ключевых аспектов тестирования данных — валидация и контроль качества. Такие проверки отличаются от модульных и интеграционных тестов. Вместо выполнения вне основного приложения до развёртывания кода проверки данных существуют в рабочем окружении вместе с ассетами.

При проектировании этапов валидации данных лучше отделять их код от основной логики ассетов. Это даёт больше гибкости при обработке проблем валидации и помогает переиспользовать отдельные элементы.

Для решения задачи контроля качества данных Dagster предоставляет проверки ассетов (asset checks), которые позволяют проверять ассеты при выполнении. Проверки являются частью проекта Dagster и регистрируются в Definitions, как и другие объекты Dagster. На графе ассетов они не отображаются отдельными узлами, а связаны с соответствующим ассетом.

## Определение проверок ассетов

Для определения проверки сначала нужен ассет. `total_population` — немного изменённая версия ассета, который мы использовали на протяжении курса. Теперь он принимает результаты нескольких ассетов и суммирует население.

```python
# src/dagster_testing/defs/assets/lesson_6.py
@dg.asset
def total_population(
    state_population_file_config: list[dict],
    state_population_api_resource: list[dict],
) -> int:
    all_assets = state_population_file_config + state_population_api_resource
    return sum([int(x["Population"]) for x in all_assets])
```

Допустим, мы хотим проверить, что число, возвращаемое `total_population`, всегда положительное. Определим проверку ассета с помощью декоратора `dg.asset_check`. В декораторе свяжем её с `total_population`.

```python
@dg.asset_check(asset=total_population)
```

Теперь `total_population` можно использовать как входной параметр самой функции. Вот как может выглядеть проверка ассета. Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# src/dagster_testing/defs/assets/lesson_6.py
@dg.asset_check(asset=total_population)
def non_negative(total_population):
    return dg.AssetCheckResult(
        passed=bool(total_population > 0),
    )
```

Функция проверяет, что результат `total_population` больше нуля, и передаёт результат проверки в `AssetCheckResult`, который будет зарегистрирован в истории метаданных Dagster.

## Тестирование проверок ассетов

Для кода проверок ассетов также можно писать модульные тесты. В зависимости от сложности проверок полезно иметь тесты, подтверждающие корректность валидации ассетов.

Написание теста для проверки ассета похоже на написание теста для самого ассета. В качестве входного параметра передаём проверяемое значение, а затем определяем, прошёл ли ассет валидацию.

```python
# tests/test_lesson_6.py
def test_non_negative():
    asset_check_pass = lesson_6.non_negative(10)
    assert asset_check_pass.passed
    asset_check_fail = lesson_6.non_negative(-10)
    assert not asset_check_fail.passed
```

```bash
> pytest tests/test_lesson_6.py::test_non_negative
...
tests/test_lesson_6.py .                                                          [100%]
```

## Блокирующие проверки ассетов

По умолчанию проверки выполняются вместе с материализацией ассетов и сообщают свои результаты. Однако можно использовать `blocking=True`, чтобы предотвратить материализацию нижестоящих ассетов при провале блокирующей проверки с уровнем серьёзности ERROR. Это полезно для критических проверок качества данных.

```python
@dg.asset_check(asset=raw_data, blocking=True)
def validate_schema(raw_data: list[dict]) -> dg.AssetCheckResult:
    """Block downstream processing if schema is invalid."""
    required_columns = {"id", "name", "email"}
    actual_columns = set(raw_data[0].keys()) if raw_data else set()

    passed = required_columns.issubset(actual_columns)

    return dg.AssetCheckResult(
        passed=passed,
        metadata={
            "required_columns": list(required_columns),
            "actual_columns": list(actual_columns),
        },
    )
```

**Когда использовать блокирующие проверки**:
- Валидация схемы перед преобразованием.
- Критические проверки качества данных.
- Проверка предварительных условий дорогостоящих нижестоящих операций.

## Уровень серьёзности проверки ассета

Проверки ассетов могут сообщать разные уровни серьёзности, чтобы указать важность обнаруженной проблемы. Используй `dg.AssetCheckSeverity`, чтобы различать ошибки и предупреждения.

```python
@dg.asset_check(asset=my_data)
def row_count_check(my_data: list) -> dg.AssetCheckResult:
    row_count = len(my_data)
    
    if row_count == 0:
        return dg.AssetCheckResult(
            passed=False,
            severity=dg.AssetCheckSeverity.ERROR,
            metadata={"row_count": 0},
        )
    elif row_count < 100:
        return dg.AssetCheckResult(
            passed=True,  # Warning, not failure
            severity=dg.AssetCheckSeverity.WARN,
            metadata={"row_count": row_count, "message": "Low row count"},
        )
    else:
        return dg.AssetCheckResult(
            passed=True,
            metadata={"row_count": row_count},
        )
```

Уровень `WARN` позволяет отмечать потенциальные проблемы как предупреждения, не блокируя нижестоящие ассеты даже при `blocking=True`. Сам результат проверки при этом всё равно может быть отрицательным (`passed=False`). Это полезно для мягких порогов и рекомендательных условий.

## Групповые проверки ассетов

Если несколько проверок работают с одними и теми же данными, эффективнее загрузить ассет один раз и выполнить все проверки вместе. Для этого используй `@dg.multi_asset_check`.

```python
@dg.multi_asset_check(
    specs=[
        dg.AssetCheckSpec(name="unique_ids", asset="customer_data"),
        dg.AssetCheckSpec(name="no_null_emails", asset="customer_data"),
    ]
)
def customer_data_checks(customer_data: list[dict]):
    """Run multiple checks in a single execution."""
    ids = [row["id"] for row in customer_data]
    unique_count = len(set(ids))
    total_count = len(ids)

    yield dg.AssetCheckResult(
        check_name="unique_ids",
        passed=unique_count == total_count,
        metadata={"duplicates": total_count - unique_count},
    )

    null_emails = sum(1 for row in customer_data if row["email"] is None)

    yield dg.AssetCheckResult(
        check_name="no_null_emails",
        passed=null_emails == 0,
        metadata={"null_count": null_emails},
    )
```

**Используй `@multi_asset_check`, когда**:
- Несколько проверок работают с одними и теми же данными.
- Загрузка ассета требует значительных ресурсов.
- Проверки используют общую вычислительную логику.

## Партиционированные проверки ассетов

Если ассеты партиционированы и нужно проверять каждую партицию независимо — обнаруживать проблемы в конкретном диапазоне дат или регионе, не затрагивая остальные партиции, — используй партиционированную проверку ассета.

Добавь `partitions_def` в `@dg.asset_check` с тем же определением `PartitionsDefinition`, что и у ассета:

```python
file_partitions = dg.StaticPartitionsDefinition(["ca.csv", "mn.csv", "ny.csv"])

@dg.asset_check(asset=population_file_partition, partitions_def=file_partitions)
def partition_has_data(population_file_partition: list[dict]) -> dg.AssetCheckResult:
    row_count = len(population_file_partition)
    return dg.AssetCheckResult(
        passed=row_count > 0,
        metadata={"row_count": row_count},
    )
```

Dagster выполняет такую проверку для каждой выбранной партиции. При соответствующем сопоставлении входов функция получает данные этой партиции, поэтому логика остаётся простой — дополнительная фильтрация не требуется.

Тестирование партиционированной проверки следует тому же шаблону, что и тестирование любой другой проверки: вызови функцию напрямую с репрезентативными данными.

```python
def test_partition_has_data(file_output):
    result = lesson_6.partition_has_data(file_output)
    assert result.passed
    assert result.metadata["row_count"].value == 3

def test_partition_has_data_empty():
    result = lesson_6.partition_has_data([])
    assert not result.passed
```

```bash
> pytest tests/test_lesson_6.py::test_partition_has_data tests/test_lesson_6.py::test_partition_has_data_empty
...
tests/test_lesson_6.py ..                                                         [100%]
```

## Фабричный шаблон для проверок ассетов

Если нужно применить одинаковую логику проверки к нескольким ассетам или столбцам, используй фабричную функцию для программной генерации проверок.

```python
def create_not_null_check(asset_name: str, column: str):
    """Factory to create not-null checks for any column."""
    @dg.asset_check(asset=asset_name, name=f"{column}_not_null")
    def check_fn(asset_value: list[dict]) -> dg.AssetCheckResult:
        null_count = sum(1 for row in asset_value if row.get(column) is None)
        return dg.AssetCheckResult(
            passed=null_count == 0,
            metadata={"null_count": null_count, "column": column},
        )
    return check_fn

# Generate checks
email_check = create_not_null_check("customer_data", "email")
name_check = create_not_null_check("customer_data", "name")
```

Этот шаблон сокращает дублирование кода и упрощает поддержание согласованных правил валидации во всём проекте.

{% /reading_section %}

{% reading_section mode="simple" %}

Тесты проверяют код до запуска, а asset checks — реальные данные после материализации. Например, не должно быть пустых ключей или отрицательных значений.

**Примеры и практические шаги**

## Определение проверок ассетов

Для определения проверки сначала нужен ассет. `total_population` — немного изменённая версия ассета, который мы использовали на протяжении курса. Теперь он принимает результаты нескольких ассетов и суммирует население.

```python
# src/dagster_testing/defs/assets/lesson_6.py
@dg.asset
def total_population(
    state_population_file_config: list[dict],
    state_population_api_resource: list[dict],
) -> int:
    all_assets = state_population_file_config + state_population_api_resource
    return sum([int(x["Population"]) for x in all_assets])
```

Допустим, мы хотим проверить, что число, возвращаемое `total_population`, всегда положительное. Определим проверку ассета с помощью декоратора `dg.asset_check`. В декораторе свяжем её с `total_population`.

```python
@dg.asset_check(asset=total_population)
```

Теперь `total_population` можно использовать как входной параметр самой функции. Вот как может выглядеть проверка ассета. Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# src/dagster_testing/defs/assets/lesson_6.py
@dg.asset_check(asset=total_population)
def non_negative(total_population):
    return dg.AssetCheckResult(
        passed=bool(total_population > 0),
    )
```

## Тестирование проверок ассетов

Написание теста для проверки ассета похоже на написание теста для самого ассета. В качестве входного параметра передаём проверяемое значение, а затем определяем, прошёл ли ассет валидацию.

```python
# tests/test_lesson_6.py
def test_non_negative():
    asset_check_pass = lesson_6.non_negative(10)
    assert asset_check_pass.passed
    asset_check_fail = lesson_6.non_negative(-10)
    assert not asset_check_fail.passed
```

```bash
> pytest tests/test_lesson_6.py::test_non_negative
...
tests/test_lesson_6.py .                                                          [100%]
```

## Блокирующие проверки ассетов

По умолчанию проверки выполняются вместе с материализацией ассетов и сообщают свои результаты. Однако можно использовать `blocking=True`, чтобы предотвратить материализацию нижестоящих ассетов при провале блокирующей проверки с уровнем серьёзности ERROR. Это полезно для критических проверок качества данных.

```python
@dg.asset_check(asset=raw_data, blocking=True)
def validate_schema(raw_data: list[dict]) -> dg.AssetCheckResult:
    """Block downstream processing if schema is invalid."""
    required_columns = {"id", "name", "email"}
    actual_columns = set(raw_data[0].keys()) if raw_data else set()

    passed = required_columns.issubset(actual_columns)

    return dg.AssetCheckResult(
        passed=passed,
        metadata={
            "required_columns": list(required_columns),
            "actual_columns": list(actual_columns),
        },
    )
```

**Когда использовать блокирующие проверки**:
- Валидация схемы перед преобразованием.
- Критические проверки качества данных.
- Проверка предварительных условий дорогостоящих нижестоящих операций.

## Уровень серьёзности проверки ассета

Проверки ассетов могут сообщать разные уровни серьёзности, чтобы указать важность обнаруженной проблемы. Используй `dg.AssetCheckSeverity`, чтобы различать ошибки и предупреждения.

```python
@dg.asset_check(asset=my_data)
def row_count_check(my_data: list) -> dg.AssetCheckResult:
    row_count = len(my_data)
    
    if row_count == 0:
        return dg.AssetCheckResult(
            passed=False,
            severity=dg.AssetCheckSeverity.ERROR,
            metadata={"row_count": 0},
        )
    elif row_count < 100:
        return dg.AssetCheckResult(
            passed=True,  # Warning, not failure
            severity=dg.AssetCheckSeverity.WARN,
            metadata={"row_count": row_count, "message": "Low row count"},
        )
    else:
        return dg.AssetCheckResult(
            passed=True,
            metadata={"row_count": row_count},
        )
```

## Групповые проверки ассетов

Если несколько проверок работают с одними и теми же данными, эффективнее загрузить ассет один раз и выполнить все проверки вместе. Для этого используй `@dg.multi_asset_check`.

```python
@dg.multi_asset_check(
    specs=[
        dg.AssetCheckSpec(name="unique_ids", asset="customer_data"),
        dg.AssetCheckSpec(name="no_null_emails", asset="customer_data"),
    ]
)
def customer_data_checks(customer_data: list[dict]):
    """Run multiple checks in a single execution."""
    ids = [row["id"] for row in customer_data]
    unique_count = len(set(ids))
    total_count = len(ids)

    yield dg.AssetCheckResult(
        check_name="unique_ids",
        passed=unique_count == total_count,
        metadata={"duplicates": total_count - unique_count},
    )

    null_emails = sum(1 for row in customer_data if row["email"] is None)

    yield dg.AssetCheckResult(
        check_name="no_null_emails",
        passed=null_emails == 0,
        metadata={"null_count": null_emails},
    )
```

**Используй `@multi_asset_check`, когда**:
- Несколько проверок работают с одними и теми же данными.
- Загрузка ассета требует значительных ресурсов.
- Проверки используют общую вычислительную логику.

## Партиционированные проверки ассетов

Добавь `partitions_def` в `@dg.asset_check` с тем же определением `PartitionsDefinition`, что и у ассета:

```python
file_partitions = dg.StaticPartitionsDefinition(["ca.csv", "mn.csv", "ny.csv"])

@dg.asset_check(asset=population_file_partition, partitions_def=file_partitions)
def partition_has_data(population_file_partition: list[dict]) -> dg.AssetCheckResult:
    row_count = len(population_file_partition)
    return dg.AssetCheckResult(
        passed=row_count > 0,
        metadata={"row_count": row_count},
    )
```

Тестирование партиционированной проверки следует тому же шаблону, что и тестирование любой другой проверки: вызови функцию напрямую с репрезентативными данными.

```python
def test_partition_has_data(file_output):
    result = lesson_6.partition_has_data(file_output)
    assert result.passed
    assert result.metadata["row_count"].value == 3

def test_partition_has_data_empty():
    result = lesson_6.partition_has_data([])
    assert not result.passed
```

```bash
> pytest tests/test_lesson_6.py::test_partition_has_data tests/test_lesson_6.py::test_partition_has_data_empty
...
tests/test_lesson_6.py ..                                                         [100%]
```

## Фабричный шаблон для проверок ассетов

Если нужно применить одинаковую логику проверки к нескольким ассетам или столбцам, используй фабричную функцию для программной генерации проверок.

```python
def create_not_null_check(asset_name: str, column: str):
    """Factory to create not-null checks for any column."""
    @dg.asset_check(asset=asset_name, name=f"{column}_not_null")
    def check_fn(asset_value: list[dict]) -> dg.AssetCheckResult:
        null_count = sum(1 for row in asset_value if row.get(column) is None)
        return dg.AssetCheckResult(
            passed=null_count == 0,
            metadata={"null_count": null_count, "column": column},
        )
    return check_fn

# Generate checks
email_check = create_not_null_check("customer_data", "email")
name_check = create_not_null_check("customer_data", "name")
```

Этот шаблон сокращает дублирование кода и упрощает поддержание согласованных правил валидации во всём проекте.

{% /reading_section %}

## Definitions {% #2-definitions %}

{% reading_section mode="original" %}

Один из важнейших объектов проекта Dagster — `Definitions`. Он определяет все объекты, которые будут развёрнуты в твоём code location. Если ты используешь `dg`, возможно, уже привык проверять корректность `Definitions` командой `dg check defs`.

Это хорошая привычка, и можно построить рабочие процессы (например, pre-commit-хуки), которые всегда выполняют эту проверку. Однако полезно также написать отдельный тест, который будет находиться рядом с остальными тестами Dagster.

К счастью, такой тест очень легко написать.

### Загрузка объекта Definitions

Декоратор `@dg.definitions` использует отложенное вычисление. Это означает, что Definitions загружаются только тогда, когда они нужны. Для загрузки можно использовать `dg.components.load_defs`.

Теперь напишем тест, проверяющий, что Definitions успешно загружаются.

```python
# tests/test_lesson_6.py
import dagster_testing.defs

def test_defs():
    assert dg.components.load_defs(dagster_testing.defs)
```

```bash
> pytest tests/test_lesson_6.py::test_def
...
tests/test_lesson_6.py .                                                          [100%]
```

Несмотря на простоту, этот тест обнаружит множество проблем проекта Dagster. Он проверяет, что все объекты могут успешно загружаться и что определённые зависимости между объектами удовлетворены (например, необходимый ассету ресурс присутствует). Если возникнет проблема при загрузке ассетов, проверок ассетов, заданий, ресурсов, расписаний или сенсоров в Definitions, тест её выявит.

Загрузку Definitions можно вынести в фикстуру, если нужно выполнять несколько тестов над Definitions.

```python
# tests/test_lesson_6.py
@pytest.fixture()
def defs():
    return dg.Definitions.merge(dg.components.load_defs(dagster_testing.defs))

def test_defs(defs):
    assert defs
```

{% callout %}

💡 **Модульные тесты:** хотя этот тест обнаруживает множество проблем, всё равно нужны отдельные тесты, проверяющие, что ассеты и другие объекты Dagster __выполняются__ ожидаемым образом. Тест Definitions проверяет только корректность __загрузки__ объектов.

{% /callout %}

### Объекты Definitions

Объект `Definitions` содержит дополнительные методы доступа к различным содержащимся в нём объектам. Например, вместо прямого импорта ассетов можно получить их из Definitions. Получим ассет `squared` и протестируем его через Definitions.

```python
# tests/test_lesson_6.py
def test_square_asset(defs):
    _asset = defs.get_assets_def("squared")
    assert _asset(5) == 25
```

```bash
> pytest tests/test_lesson_6.py::test_square_asset
...
tests/test_lesson_6.py .                                                          [100%]
```

Обрати внимание: доступ к объектам Dagster отличается, когда у них явно задан ключ. Например, рассмотрим ассет `squared_key`.

```python
# src/dagster_testing/defs/assets/lesson_6.py
@dg.asset(key=["target", "main", "square_key"])
def squared_key(number: int):
    return number * number
```

Для доступа к нему нужно задать ключ с помощью `dg.AssetKey`.

```python
# tests/test_lesson_6.py
def test_square_key_asset(defs):
    _asset = defs.get_assets_def(dg.AssetKey(["target", "main", "square_key"]))
    assert _asset(5) == 25
```

### Компоненты

Доступ к объектам Dagster через объект `definitions` особенно полезен при работе с компонентами.

Поскольку компоненты обычно не предоставляют содержащиеся в них объекты Dagster в виде напрямую импортируемого кода, при написании тестов или выполнении операций с ассетами и заданиями, сгенерированными компонентами, следует загружать объект `definitions` и получать нужные объекты из него.

```python
# tests/test_lesson_6.py
def test_materialize_partition(defs, duckdb_resource):
    result = dg.materialize(
        assets=[
            defs.get_assets_def(dg.AssetKey(["target", "main", "stg_customers"])), # asset from dbt component
            defs.get_assets_def(dg.AssetKey(["target", "main", "stg_orders"])), # asset from dbt component
            defs.get_assets_def(dg.AssetKey(["target", "main", "stg_payments"])), # asset from dbt component
            assets.monthly_orders, # user defined component downstream of dbt
        ],
        resources={
            "duckdb": duckdb_resource,
        },
        partition_key="2024-01-01",
    )
    assert result.success
```

{% /reading_section %}

{% reading_section mode="simple" %}

Даже правильные функции могут образовать неправильный граф. Проверяй, что Definitions собираются и все ссылки на ресурсы и ассеты разрешаются.

**Примеры и практические шаги**

### Загрузка объекта Definitions

Теперь напишем тест, проверяющий, что Definitions успешно загружаются.

```python
# tests/test_lesson_6.py
import dagster_testing.defs

def test_defs():
    assert dg.components.load_defs(dagster_testing.defs)
```

```bash
> pytest tests/test_lesson_6.py::test_def
...
tests/test_lesson_6.py .                                                          [100%]
```

Загрузку Definitions можно вынести в фикстуру, если нужно выполнять несколько тестов над Definitions.

```python
# tests/test_lesson_6.py
@pytest.fixture()
def defs():
    return dg.Definitions.merge(dg.components.load_defs(dagster_testing.defs))

def test_defs(defs):
    assert defs
```

{% callout %}

💡 **Модульные тесты:** хотя этот тест обнаруживает множество проблем, всё равно нужны отдельные тесты, проверяющие, что ассеты и другие объекты Dagster __выполняются__ ожидаемым образом. Тест Definitions проверяет только корректность __загрузки__ объектов.

{% /callout %}

### Объекты Definitions

Объект `Definitions` содержит дополнительные методы доступа к различным содержащимся в нём объектам. Например, вместо прямого импорта ассетов можно получить их из Definitions. Получим ассет `squared` и протестируем его через Definitions.

```python
# tests/test_lesson_6.py
def test_square_asset(defs):
    _asset = defs.get_assets_def("squared")
    assert _asset(5) == 25
```

```bash
> pytest tests/test_lesson_6.py::test_square_asset
...
tests/test_lesson_6.py .                                                          [100%]
```

Обрати внимание: доступ к объектам Dagster отличается, когда у них явно задан ключ. Например, рассмотрим ассет `squared_key`.

```python
# src/dagster_testing/defs/assets/lesson_6.py
@dg.asset(key=["target", "main", "square_key"])
def squared_key(number: int):
    return number * number
```

Для доступа к нему нужно задать ключ с помощью `dg.AssetKey`.

```python
# tests/test_lesson_6.py
def test_square_key_asset(defs):
    _asset = defs.get_assets_def(dg.AssetKey(["target", "main", "square_key"]))
    assert _asset(5) == 25
```

### Компоненты

Поскольку компоненты обычно не предоставляют содержащиеся в них объекты Dagster в виде напрямую импортируемого кода, при написании тестов или выполнении операций с ассетами и заданиями, сгенерированными компонентами, следует загружать объект `definitions` и получать нужные объекты из него.

```python
# tests/test_lesson_6.py
def test_materialize_partition(defs, duckdb_resource):
    result = dg.materialize(
        assets=[
            defs.get_assets_def(dg.AssetKey(["target", "main", "stg_customers"])), # asset from dbt component
            defs.get_assets_def(dg.AssetKey(["target", "main", "stg_orders"])), # asset from dbt component
            defs.get_assets_def(dg.AssetKey(["target", "main", "stg_payments"])), # asset from dbt component
            assets.monthly_orders, # user defined component downstream of dbt
        ],
        resources={
            "duckdb": duckdb_resource,
        },
        partition_key="2024-01-01",
    )
    assert result.success
```

{% /reading_section %}

## Тестирование других объектов Dagster {% #3-dagster-objects %}

{% reading_section mode="original" %}

Большинство тестов будет связано с ассетами, поскольку в них сосредоточена основная логика обработки данных организации. Помимо теста Definitions, не стоит уделять столько же внимания тестированию остальных объектов Dagster. Однако вот несколько рекомендаций, если нужно протестировать их более подробно.

### Задания

Задания представляют собой набор ассетов, сгруппированных определённым образом. Обычно они используются для выполнения подмножества графа ассетов заранее заданным способом.

Вот два задания, использующие одно и то же подмножество графа ассетов, хотя `my_job_configured` также передаёт конфигурацию запуска.

```python
# src/dagster_testing/defs/jobs.py
my_job = dg.define_asset_job(
    name="jobs",
    selection=[
        dagster_assets.population_file_config,
        dagster_assets.population_api_resource,
        dagster_assets.population_combined,
    ],
)


my_job_configured = dg.define_asset_job(
    name="jobs_config",
    selection=[
        dagster_assets.population_file_config,
        dagster_assets.population_api_resource,
        dagster_assets.population_combined,
    ],
    config=yaml.safe_load(
        (Path(__file__).absolute().parent / "configs/run_config.yaml").open()
    ),
)
```

Если подумать, какие аспекты задания нужно проверить, большинство из них относятся к заданным нами параметрам, например выборке ассетов или конфигурации. Нет необходимости писать тесты, проверяющие сам механизм выполнения заданий: это ответственность Dagster.

Для тестирования заданий можно писать тесты их конфигураций, обращаясь к элементам объекта. Например, `my_job_configured` настраивается через YAML, и мы можем захотеть убедиться, что ассет всегда использует определённый путь к файлу.

```python
# tests/test_lesson_6.py
def test_job_config():
    assert (
        jobs.my_job_configured.config["ops"]["population_file_config"]["config"]["path"]
        == "tests/data/test.csv"
    )
```

```bash
> pytest tests/test_lesson_6.py::test_job_config
...
tests/test_lesson_6.py .                                                          [100%]
```

Подобные тесты нужны не всегда, но могут быть полезны в проектах Dagster, где необходимо гарантировать корректность всех аспектов конфигурации.

### Расписания

Как и задания, расписания позволяют обращаться к внутренним свойствам объекта. Рассмотрим следующее расписание.

```python
# src/dagster_testing/defs/schedules.py
my_schedule = dg.ScheduleDefinition(
    name="my_schedule",
    job=jobs.my_job,
    cron_schedule="0 0 5 * *",  # every 5th of the month at midnight
    run_config=dg.RunConfig(
        {
            "state_population_file_config": assets.FilepathConfig(
                path="tests/data/test.csv"
            )
        }
    ),
)
```

Можно написать тесты, проверяющие, что расписание срабатывает в нужное время и использует правильное задание. Проверка только значения строки cron подтверждает лишь введённую строку. Если ожидаемое значение скопировано из той же ошибочной конфигурации, такая проверка не обнаружит запуск в неправильный день. Использование `croniter` для вычисления фактического времени срабатывания помогает выявить этот класс ошибок.

```python
# tests/test_lesson_6.py
from croniter import croniter
from datetime import datetime

def test_schedule():
    assert schedules.my_schedule
    assert schedules.my_schedule.job == jobs.my_job

    cron = schedules.my_schedule.cron_schedule
    # From Jan 1, the first trigger should be Jan 5 at midnight
    base = datetime(2024, 1, 1, 0, 0)
    it = croniter(cron, base)
    assert it.get_next(datetime) == datetime(2024, 1, 5, 0, 0)
    # The run after that should be Feb 5 at midnight
    assert it.get_next(datetime) == datetime(2024, 2, 5, 0, 0)
```

```bash
> pytest tests/test_lesson_6.py::test_schedule
...
tests/test_lesson_6.py .                                                          [100%]
```

Если выражение cron случайно записать как `"0 0 6 * *"` (шестое число вместо пятого), `croniter` вычислит время срабатывания `datetime(2024, 1, 6, 0, 0)`, и проверка завершится ошибкой.

### Сенсоры

Пользовательские сенсоры — один из объектов Dagster, для которых может быть полезно написать отдельные тесты. В отличие от заданий и расписаний, сенсоры допускают гораздо больше настроек и пользовательской логики, поэтому может потребоваться убедиться, что они срабатывают ожидаемым образом.

В нашем примере есть простой сенсор, проверяющий наличие новых файлов (для целей урока он делает это на основе `random.random()`) и в зависимости от результата запрашивающий запуск или пропускающий выполнение.

```python
# src/dagster_testing/defs/sensors.py
def check_for_new_files() -> list[str]:
    if random.random() > 0.5:
        return ["file1", "file2"]
    return []


@dg.sensor(
    name="my_sensor",
    job=jobs.my_job_configured,
    minimum_interval_seconds=5,
)
def my_sensor():
    new_files = check_for_new_files()
    # New files, run `my_job`
    if new_files:
        for filename in new_files:
            yield dg.RunRequest(run_key=filename)
    # No new files, skip the run and log the reason
    else:
        yield dg.SkipReason("No new files found")
```

Хороший тест этого сенсора должен проверять, что он действительно срабатывает при появлении нового файла и не запускает задание, если новых файлов нет. Для этого нужно определить основную логику срабатывания. В данном случае это возврат новых файлов функцией `check_for_new_files`.

Чтобы написать надёжный тест сенсора, вернёмся к уроку о mock-объектах. Подменим функцию `check_for_new_files` и зададим её возвращаемое значение, чтобы проверить оба случая — появление и отсутствие новых файлов.

Сначала напишем тест, в котором сенсор пропускает запуск.

```python
# tests/test_lesson_6.py
@patch("dagster_testing.defs.sensors.check_for_new_files", return_value=[])
def test_sensor_skip(mock_check_new_files):
    instance = dg.DagsterInstance.ephemeral()
    context = dg.build_sensor_context(instance=instance)
    assert sensors.my_sensor(context).__next__() == dg.SkipReason("No new files found")
```

```bash
> pytest tests/test_lesson_6.py::test_sensor_skip
...
tests/test_lesson_6.py .                                                          [100%]
```

Приведённый код:

1. Подменяет `check_for_new_files` и задаёт возвращаемое значение в виде пустого списка.
2. Инициализирует временный экземпляр Dagster, необходимый при тестировании аспектов Dagster, использующих демон.
3. Создаёт контекст сенсора с этим экземпляром.
4. Выполняет сенсор. Он возвращает генератор, из которого мы получаем первый элемент через `__next__()` и проверяем его соответствие `SkipReason`.

Как будет выглядеть тест, проверяющий обнаружение сенсором нового файла? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_6.py
@patch(
    "dagster_testing.defs.sensors.check_for_new_files",
    return_value=["test_file"],
)
def test_sensor_run(mock_check_new_files):
    instance = dg.DagsterInstance.ephemeral()
    context = dg.build_sensor_context(instance=instance)
    assert sensors.my_sensor(context).__next__() == dg.RunRequest(run_key="test_file")
```

{% /reading_section %}

{% reading_section mode="simple" %}

Расписания, сенсоры и jobs тоже имеют наблюдаемое поведение. Проверяй, какой запрос на запуск они создают при заданных входных условиях.

**Примеры и практические шаги**

### Задания

Вот два задания, использующие одно и то же подмножество графа ассетов, хотя `my_job_configured` также передаёт конфигурацию запуска.

```python
# src/dagster_testing/defs/jobs.py
my_job = dg.define_asset_job(
    name="jobs",
    selection=[
        dagster_assets.population_file_config,
        dagster_assets.population_api_resource,
        dagster_assets.population_combined,
    ],
)


my_job_configured = dg.define_asset_job(
    name="jobs_config",
    selection=[
        dagster_assets.population_file_config,
        dagster_assets.population_api_resource,
        dagster_assets.population_combined,
    ],
    config=yaml.safe_load(
        (Path(__file__).absolute().parent / "configs/run_config.yaml").open()
    ),
)
```

Для тестирования заданий можно писать тесты их конфигураций, обращаясь к элементам объекта. Например, `my_job_configured` настраивается через YAML, и мы можем захотеть убедиться, что ассет всегда использует определённый путь к файлу.

```python
# tests/test_lesson_6.py
def test_job_config():
    assert (
        jobs.my_job_configured.config["ops"]["population_file_config"]["config"]["path"]
        == "tests/data/test.csv"
    )
```

```bash
> pytest tests/test_lesson_6.py::test_job_config
...
tests/test_lesson_6.py .                                                          [100%]
```

### Расписания

Как и задания, расписания позволяют обращаться к внутренним свойствам объекта. Рассмотрим следующее расписание.

```python
# src/dagster_testing/defs/schedules.py
my_schedule = dg.ScheduleDefinition(
    name="my_schedule",
    job=jobs.my_job,
    cron_schedule="0 0 5 * *",  # every 5th of the month at midnight
    run_config=dg.RunConfig(
        {
            "state_population_file_config": assets.FilepathConfig(
                path="tests/data/test.csv"
            )
        }
    ),
)
```

Можно написать тесты, проверяющие, что расписание срабатывает в нужное время и использует правильное задание. Проверка только значения строки cron подтверждает лишь введённую строку. Если ожидаемое значение скопировано из той же ошибочной конфигурации, такая проверка не обнаружит запуск в неправильный день. Использование `croniter` для вычисления фактического времени срабатывания помогает выявить этот класс ошибок.

```python
# tests/test_lesson_6.py
from croniter import croniter
from datetime import datetime

def test_schedule():
    assert schedules.my_schedule
    assert schedules.my_schedule.job == jobs.my_job

    cron = schedules.my_schedule.cron_schedule
    # From Jan 1, the first trigger should be Jan 5 at midnight
    base = datetime(2024, 1, 1, 0, 0)
    it = croniter(cron, base)
    assert it.get_next(datetime) == datetime(2024, 1, 5, 0, 0)
    # The run after that should be Feb 5 at midnight
    assert it.get_next(datetime) == datetime(2024, 2, 5, 0, 0)
```

```bash
> pytest tests/test_lesson_6.py::test_schedule
...
tests/test_lesson_6.py .                                                          [100%]
```

### Сенсоры

В нашем примере есть простой сенсор, проверяющий наличие новых файлов (для целей урока он делает это на основе `random.random()`) и в зависимости от результата запрашивающий запуск или пропускающий выполнение.

```python
# src/dagster_testing/defs/sensors.py
def check_for_new_files() -> list[str]:
    if random.random() > 0.5:
        return ["file1", "file2"]
    return []


@dg.sensor(
    name="my_sensor",
    job=jobs.my_job_configured,
    minimum_interval_seconds=5,
)
def my_sensor():
    new_files = check_for_new_files()
    # New files, run `my_job`
    if new_files:
        for filename in new_files:
            yield dg.RunRequest(run_key=filename)
    # No new files, skip the run and log the reason
    else:
        yield dg.SkipReason("No new files found")
```

Сначала напишем тест, в котором сенсор пропускает запуск.

```python
# tests/test_lesson_6.py
@patch("dagster_testing.defs.sensors.check_for_new_files", return_value=[])
def test_sensor_skip(mock_check_new_files):
    instance = dg.DagsterInstance.ephemeral()
    context = dg.build_sensor_context(instance=instance)
    assert sensors.my_sensor(context).__next__() == dg.SkipReason("No new files found")
```

```bash
> pytest tests/test_lesson_6.py::test_sensor_skip
...
tests/test_lesson_6.py .                                                          [100%]
```

Приведённый код:

1. Подменяет `check_for_new_files` и задаёт возвращаемое значение в виде пустого списка.
2. Инициализирует временный экземпляр Dagster, необходимый при тестировании аспектов Dagster, использующих демон.
3. Создаёт контекст сенсора с этим экземпляром.
4. Выполняет сенсор. Он возвращает генератор, из которого мы получаем первый элемент через `__next__()` и проверяем его соответствие `SkipReason`.

Как будет выглядеть тест, проверяющий обнаружение сенсором нового файла? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_6.py
@patch(
    "dagster_testing.defs.sensors.check_for_new_files",
    return_value=["test_file"],
)
def test_sensor_run(mock_check_new_files):
    instance = dg.DagsterInstance.ephemeral()
    context = dg.build_sensor_context(instance=instance)
    assert sensors.my_sensor(context).__next__() == dg.RunRequest(run_key="test_file")
```

{% /reading_section %}

## Code locations {% #4-code-locations %}

{% reading_section mode="original" %}

Мы рассмотрели, как тестировать всё, что находится внутри Definitions. Теперь посмотрим на платформу в целом и обсудим тестирование нескольких объектов Definitions, из которых она состоит.

Каждый объект Definitions связан с отдельным code location и имеет собственные зависимости Python. Важно, чтобы тесты соответствовали конкретному code location. Часть зрелого развёртывания Dagster — настройка CI (непрерывной интеграции) для выполнения тестов. Правильная настройка зависит от организации кода: используешь ли ты один репозиторий для всех code locations (монорепозиторий) или отдельный репозиторий для каждого (мультирепозиторий).

### Монорепозиторий

![Монорепозиторий](/images/dagster-testing/lesson-6/monorepo.png)

В монорепозитории различные code locations находятся в разных каталогах основного проекта. Каждый из этих каталогов содержит конфигурацию окружения своего code location и должен тестироваться отдельно.

Система CI должна создавать отдельные окружения Python и выполнять в каждом из них тесты соответствующего каталога.

Если для выполнения тестов используется система сборки вроде GitHub Actions, последовательность шагов может выглядеть следующим образом.

```yaml
name: dagster-example-action

on: [push]

jobs:
  test:
    runs-on: ubuntu-latest

    strategy:
      matrix:
        code-locations-dir:
          - code_location_1
          - code_location_2
          - code_location_3

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install uv and set the python version
        uses: astral-sh/setup-uv@v5

      - name: Sync dependencies
        working-directory: ${{ matrix.code-locations-dir }}
        run: uv sync

      - name: Pytest
        working-directory: ${{ matrix.code-locations-dir }}
        run: uv run pytest -v
```

Приведённый код:

1. Задаёт список всех code locations внутри монорепозитория.
2. Получает код всего репозитория.
3. Настраивает `uv` для использования в GitHub Actions.
4. Для каждого code location устанавливает необходимые зависимости Python через `uv`.
5. Выполняет тесты каждого code location.

### Мультирепозиторий

![Несколько репозиториев](/images/dagster-testing/lesson-6/multi-repo.png)

При использовании отдельных репозиториев в каждом будет одно окружение, поскольку весь репозиторий посвящён одному code location. Обычно это означает одно место определения зависимостей Python и один набор тестов.

Настройка GitHub Actions будет очень похожа на настройку монорепозитория, но все операции нужно выполнять только для одного code location.

```yaml
name: dagster-example-action

on: [push]

jobs:
  test:
    runs-on: ubuntu-latest

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install uv and set the python version
        uses: astral-sh/setup-uv@v5

      - name: Sync dependencies
        run: uv sync

      - name: Pytest
        run: uv run pytest -v
```

Приведённый код:

1. Получает код всего репозитория.
2. Настраивает `uv` для использования в GitHub Actions.
3. Устанавливает необходимые зависимости Python через `uv`.
4. Выполняет тесты code location.

{% /reading_section %}

{% reading_section mode="simple" %}

Code location — отдельная граница загрузки кода. Проверяй каждую location самостоятельно, чтобы ошибка одной команды обнаруживалась до deployment.

**Примеры и практические шаги**

### Монорепозиторий

![Монорепозиторий](/images/dagster-testing/lesson-6/monorepo.png)

Если для выполнения тестов используется система сборки вроде GitHub Actions, последовательность шагов может выглядеть следующим образом.

```yaml
name: dagster-example-action

on: [push]

jobs:
  test:
    runs-on: ubuntu-latest

    strategy:
      matrix:
        code-locations-dir:
          - code_location_1
          - code_location_2
          - code_location_3

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install uv and set the python version
        uses: astral-sh/setup-uv@v5

      - name: Sync dependencies
        working-directory: ${{ matrix.code-locations-dir }}
        run: uv sync

      - name: Pytest
        working-directory: ${{ matrix.code-locations-dir }}
        run: uv run pytest -v
```

Приведённый код:

1. Задаёт список всех code locations внутри монорепозитория.
2. Получает код всего репозитория.
3. Настраивает `uv` для использования в GitHub Actions.
4. Для каждого code location устанавливает необходимые зависимости Python через `uv`.
5. Выполняет тесты каждого code location.

### Мультирепозиторий

![Несколько репозиториев](/images/dagster-testing/lesson-6/multi-repo.png)

Настройка GitHub Actions будет очень похожа на настройку монорепозитория, но все операции нужно выполнять только для одного code location.

```yaml
name: dagster-example-action

on: [push]

jobs:
  test:
    runs-on: ubuntu-latest

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Install uv and set the python version
        uses: astral-sh/setup-uv@v5

      - name: Sync dependencies
        run: uv sync

      - name: Pytest
        run: uv run pytest -v
```

Приведённый код:

1. Получает код всего репозитория.
2. Настраивает `uv` для использования в GitHub Actions.
3. Устанавливает необходимые зависимости Python через `uv`.
4. Выполняет тесты code location.

{% /reading_section %}

## Антипаттерны, которых следует избегать {% #5-anti-patterns %}

{% reading_section mode="original" %}

При создании набора тестов распространённые ошибки могут снижать их эффективность или усложнять сопровождение. Вот несколько антипаттернов, на которые стоит обратить внимание.

| Антипаттерн | Более удачный подход |
| ------------ | --------------- |
| Тестирование в production | Используй staging или подменённые ресурсы |
| Нет проверок кроме `success` | Используй `output_for_node()` для проверки результатов |
| Игнорирование изоляции тестов | Каждый тест должен быть независимым |
| Жёстко заданные пути к тестовым данным | Используй фикстуры и относительные пути |
| Отсутствие тестов проверок ассетов | Тестируй проверки как любые другие функции |

### Тестирование в production

Никогда не выполняй тесты на production-системах, если у тебя нет изолированного подмножества с доступом только для чтения. Тестирование в production создаёт риск повреждения данных и может привести к непредвиденным расходам.

**Вместо этого**: используй подменённые ресурсы для модульных тестов и staging-окружения или Docker для интеграционных тестов.

### Проверка только `success`

Тест, проверяющий только `result.success`, не подтверждает, что ассет вернул правильный результат:

```python
# Anti-pattern: Only checks that it ran
def test_my_asset():
    result = dg.materialize(assets=[my_asset])
    assert result.success  # This doesn't test the actual output!
```

**Вместо этого**: используй `output_for_node()`, чтобы проверить соответствие результата ассета ожиданиям:

```python
# Better: Verify the actual output
def test_my_asset():
    result = dg.materialize(assets=[my_asset])
    assert result.success
    assert result.output_for_node("my_asset") == expected_data
```

### Игнорирование изоляции тестов

Тесты, зависящие от общего состояния или порядка выполнения, ненадёжны и сложны в отладке.

**Вместо этого**: каждый тест должен быть полностью независимым. Используй фикстуры для подготовки тестовых данных и последующей очистки.

### Жёстко заданные пути

Жёстко заданные абсолютные пути приводят к сбоям тестов на других машинах или в окружениях CI:

```python
# Anti-pattern: Hardcoded path
def test_data_loading():
    data = load_data("/Users/john/project/data/test.csv")
```

**Вместо этого**: используй относительные пути или фикстуры:

```python
# Better: Use Path relative to the test file
from pathlib import Path

def test_data_loading():
    test_dir = Path(__file__).parent
    data = load_data(test_dir / "data/test.csv")
```

### Отсутствие тестов проверок ассетов

Проверки ассетов содержат логику валидации, в которой могут быть ошибки, как и в любом другом коде. Не предполагай, что они работают правильно только потому, что выглядят простыми.

**Вместо этого**: тестируй проверки ассетов и с корректными, и с некорректными входными данными:

```python
def test_non_negative_check():
    # Test passing case
    result_pass = non_negative(10)
    assert result_pass.passed
    
    # Test failing case
    result_fail = non_negative(-10)
    assert not result_fail.passed
```

### Итоги

Написание хороших тестов требует не только соблюдения лучших практик, но и избегания плохих. Тесты должны быть целенаправленными, изолированными и тщательными. Если сомневаешься, спроси себя: «Обнаружит ли этот тест реальную ошибку в моём коде?» Если нет, тест, возможно, нужно улучшить.

{% /reading_section %}

{% reading_section mode="simple" %}

Не связывай тесты с внутренними деталями реализации и не полагайся на общий изменяемый state. Хороший тест воспроизводим и объясняет, какое поведение сломалось.

**Примеры и практические шаги**

При создании набора тестов распространённые ошибки могут снижать их эффективность или усложнять сопровождение. Вот несколько антипаттернов, на которые стоит обратить внимание.

| Антипаттерн | Более удачный подход |
| ------------ | --------------- |
| Тестирование в production | Используй staging или подменённые ресурсы |
| Нет проверок кроме `success` | Используй `output_for_node()` для проверки результатов |
| Игнорирование изоляции тестов | Каждый тест должен быть независимым |
| Жёстко заданные пути к тестовым данным | Используй фикстуры и относительные пути |
| Отсутствие тестов проверок ассетов | Тестируй проверки как любые другие функции |

### Проверка только `success`

Тест, проверяющий только `result.success`, не подтверждает, что ассет вернул правильный результат:

```python
# Anti-pattern: Only checks that it ran
def test_my_asset():
    result = dg.materialize(assets=[my_asset])
    assert result.success  # This doesn't test the actual output!
```

**Вместо этого**: используй `output_for_node()`, чтобы проверить соответствие результата ассета ожиданиям:

```python
# Better: Verify the actual output
def test_my_asset():
    result = dg.materialize(assets=[my_asset])
    assert result.success
    assert result.output_for_node("my_asset") == expected_data
```

### Жёстко заданные пути

Жёстко заданные абсолютные пути приводят к сбоям тестов на других машинах или в окружениях CI:

```python
# Anti-pattern: Hardcoded path
def test_data_loading():
    data = load_data("/Users/john/project/data/test.csv")
```

**Вместо этого**: используй относительные пути или фикстуры:

```python
# Better: Use Path relative to the test file
from pathlib import Path

def test_data_loading():
    test_dir = Path(__file__).parent
    data = load_data(test_dir / "data/test.csv")
```

### Отсутствие тестов проверок ассетов

**Вместо этого**: тестируй проверки ассетов и с корректными, и с некорректными входными данными:

```python
def test_non_negative_check():
    # Test passing case
    result_pass = non_negative(10)
    assert result_pass.passed
    
    # Test failing case
    result_fail = non_negative(-10)
    assert not result_fail.passed
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
