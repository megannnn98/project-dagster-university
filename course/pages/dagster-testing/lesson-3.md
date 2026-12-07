---
title: "Урок 3: Основы тестирования"
module: dagster_testing
lesson: "3"
readingMode: true
---

# Урок 3: Основы тестирования

[К оглавлению курса](/dagster-testing)

## Содержание

- [Обзор](#0-overview)
- [Модульные тесты](#1-unit-tests)
- [Тестирование зависимостей](#2-testing-dependencies)
- [Тестирование ассетов с конфигурациями запуска](#3-testing-assets-with-run-configurations)
- [Тестирование типов выходных данных ассетов](#4-testing-asset-output-types)
- [Тестирование ассетов с контекстом выполнения](#5-testing-assets-with-execution-context)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

В предыдущем уроке ты узнал, что существует множество видов тестирования. В этом уроке мы сосредоточимся на модульных тестах и создании базовых тестов для ассетов Dagster. Рассмотрим различные аспекты написания тестов для ассетов, прежде чем перейти к другим концепциям Dagster.

Тестирование в Dagster опирается на обычные инструменты и методологию Python. Общие знания о тестировании Python пригодятся и в Dagster. Специфика Dagster сводится к эффективному использованию встроенных возможностей тестирования и практическому пониманию того, какие тесты применять в конкретных ситуациях. Если ты впервые пишешь тесты на Python, большая часть материала этого урока будет полезна и за пределами Dagster.

### Дерево решений: куда поместить тест?

При написании теста воспользуйся этим деревом решений, чтобы выбрать подходящий способ тестирования:

```
┌─ I need to test...
│
├─ BUSINESS LOGIC in an asset (calculations, transformations)
│  └─> Direct function test (call the asset function directly)
│
├─ ASSET INTERACTIONS (graph execution, dependencies)
│  └─> Asset graph test with dg.materialize() and mocked resources
│
├─ RESOURCE BEHAVIOR (configs, partitions, IO managers)
│  └─> Asset graph test with build_asset_context()
│
└─ REAL SERVICE CONNECTION or CRITICAL E2E WORKFLOW
   └─> Integration test (use sparingly)
```

**По умолчанию**: начни с прямого тестирования функции. Используй `dg.materialize()` только тогда, когда нужно проверить поведение, специфичное для Dagster. Интеграционные тесты применяй для критических сценариев, в которых поведение mock-объектов может отличаться от реального.

В этом уроке мы рассмотрим прямое тестирование функций и тестирование графа ассетов. Интеграционные тесты рассматриваются в уроке 5.

{% /reading_section %}

{% reading_section mode="simple" %}

Начнём с небольших тестов ассетов. Для этого не обязательно запускать весь Dagster или поднимать базу.

**Примеры и практические шаги**

### Дерево решений: куда поместить тест?

При написании теста воспользуйся этим деревом решений, чтобы выбрать подходящий способ тестирования:

```
┌─ I need to test...
│
├─ BUSINESS LOGIC in an asset (calculations, transformations)
│  └─> Direct function test (call the asset function directly)
│
├─ ASSET INTERACTIONS (graph execution, dependencies)
│  └─> Asset graph test with dg.materialize() and mocked resources
│
├─ RESOURCE BEHAVIOR (configs, partitions, IO managers)
│  └─> Asset graph test with build_asset_context()
│
└─ REAL SERVICE CONNECTION or CRITICAL E2E WORKFLOW
   └─> Integration test (use sparingly)
```

{% /reading_section %}

## Модульные тесты {% #1-unit-tests %}

{% reading_section mode="original" %}

Модульные тесты — небольшие изолированные тесты, проверяющие отдельные части кода (обычно функции или методы). Они проверяют по одной единице функциональности за раз, чтобы убедиться в корректной работе каждого компонента в изоляции.

Модульное тестирование помогает:

* Выявлять ошибки на ранних этапах, прежде чем они перерастут в более серьёзные проблемы.
* Писать надёжный код, сохраняющий функциональность при изменениях.
* Безопасно изменять код, зная, что тесты обнаружат регрессии.
* Ускорять разработку и развёртывание с помощью непрерывной интеграции (CI).
* Улучшать документацию: поскольку модульные тесты непосредственно связаны с кодом, они могут служить хорошей формой документации.

Модульные тесты Python обычно проверяют отдельную функцию и убеждаются, что она работает ожидаемым образом:

```python
def my_func():
   return 5


def test_my_func():
   assert my_func() == 5
```

#### Тестирование ассетов

Ассеты Dagster хорошо подходят для модульного тестирования. Поскольку ассет отвечает за один аспект или узел общего графа, модульные тесты конкретного ассета позволяют проверить корректность работы этого узла в изоляции.

Начнём со следующего ассета:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset
def state_population_file() -> list[dict]:
    file_path = Path(__file__).absolute().parent / "../data/ny.csv"
    with open(file_path) as file:
        reader = csv.DictReader(file)
        return [row for row in reader]
```

Приведённый код:

1. Определяет каталог выполняемого скрипта Python и добавляет к пути `../data/ny.csv`.
2. Открывает файл `ny.csv`.
3. Разбирает каждую строку CSV в словарь с помощью `csv.DictReader`.
4. Возвращает содержимое файла как `list[dict]`.

Файл `ny.csv` содержит данные о населении трёх городов штата Нью-Йорк. Как будет выглядеть модульный тест этого ассета? Вспомним приведённую выше тестовую функцию. Тесты должны быть детерминированными: при одинаковых входных данных мы всегда ожидаем одинаковый результат. В данном случае входом всегда будет один и тот же файл, а согласно аннотациям типов результатом будет один и тот же список словарей:

```python
[
   {
      "City": "New York",
      "Population": "8804190",
   },
   {
      "City": "Buffalo",
      "Population": "278349",
   },
   {
      "City": "Yonkers",
      "Population": "211569",
   },
]
```

Как будет выглядеть хороший тест? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_3.py
def test_state_population_file():
    assert lesson_3.state_population_file() == [
        {
            "City": "New York",
            "Population": "8804190",
        },
        {
            "City": "Buffalo",
            "Population": "278349",
        },
        {
            "City": "Yonkers",
            "Population": "211569",
        },
    ]
```

Если ты знаком с тестированием Python, тест ассета будет выглядеть так же, как тест обычной функции Python. Для выполнения этого теста и проверки корректности работы воспользуемся библиотекой `pytest`.

Запусти тест через CLI pytest из виртуального окружения:

```bash
> pytest tests/test_lesson_3.py::test_state_population_file
...
tests/test_lesson_3.py .                                                          [100%]
```

{% /reading_section %}

{% reading_section mode="simple" %}

Ассет с простой функцией можно вызвать напрямую. Подай заранее известные аргументы и сравни результат с ожидаемым через assert.

**Примеры и практические шаги**

Модульное тестирование помогает:

* Выявлять ошибки на ранних этапах, прежде чем они перерастут в более серьёзные проблемы.
* Писать надёжный код, сохраняющий функциональность при изменениях.
* Безопасно изменять код, зная, что тесты обнаружат регрессии.
* Ускорять разработку и развёртывание с помощью непрерывной интеграции (CI).
* Улучшать документацию: поскольку модульные тесты непосредственно связаны с кодом, они могут служить хорошей формой документации.

Модульные тесты Python обычно проверяют отдельную функцию и убеждаются, что она работает ожидаемым образом:

```python
def my_func():
   return 5


def test_my_func():
   assert my_func() == 5
```

#### Тестирование ассетов

Начнём со следующего ассета:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset
def state_population_file() -> list[dict]:
    file_path = Path(__file__).absolute().parent / "../data/ny.csv"
    with open(file_path) as file:
        reader = csv.DictReader(file)
        return [row for row in reader]
```

Приведённый код:

1. Определяет каталог выполняемого скрипта Python и добавляет к пути `../data/ny.csv`.
2. Открывает файл `ny.csv`.
3. Разбирает каждую строку CSV в словарь с помощью `csv.DictReader`.
4. Возвращает содержимое файла как `list[dict]`.

Файл `ny.csv` содержит данные о населении трёх городов штата Нью-Йорк. Как будет выглядеть модульный тест этого ассета? Вспомним приведённую выше тестовую функцию. Тесты должны быть детерминированными: при одинаковых входных данных мы всегда ожидаем одинаковый результат. В данном случае входом всегда будет один и тот же файл, а согласно аннотациям типов результатом будет один и тот же список словарей:

```python
[
   {
      "City": "New York",
      "Population": "8804190",
   },
   {
      "City": "Buffalo",
      "Population": "278349",
   },
   {
      "City": "Yonkers",
      "Population": "211569",
   },
]
```

Как будет выглядеть хороший тест? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_3.py
def test_state_population_file():
    assert lesson_3.state_population_file() == [
        {
            "City": "New York",
            "Population": "8804190",
        },
        {
            "City": "Buffalo",
            "Population": "278349",
        },
        {
            "City": "Yonkers",
            "Population": "211569",
        },
    ]
```

Запусти тест через CLI pytest из виртуального окружения:

```bash
> pytest tests/test_lesson_3.py::test_state_population_file
...
tests/test_lesson_3.py .                                                          [100%]
```

{% /reading_section %}

## Тестирование зависимостей {% #2-testing-dependencies %}

{% reading_section mode="original" %}

Большинство графов ассетов Dagster содержит несколько ассетов, зависящих от результатов других ассетов. Именно связывание ассетов определяет структуру графа. Когда ассеты получают входные данные, которые сами не контролируют, важно по-прежнему создавать детерминированные тесты с предсказуемым результатом.

Добавим нижестоящий ассет для `state_population_file`, принимающий его результат:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset
def total_population(state_population_file: list[dict]) -> int:
    return sum([int(x["Population"]) for x in state_population_file])
```

Приведённый код определяет ассет `total_population`, который:

1. Принимает список словарей, возвращённый ассетом `state_population_file`.
2. Возвращает суммарное население всех городов списка.

Связь между `state_population_file` и `total_population` определяется входным параметром `total_population`. Как будет выглядеть тест этого ассета? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_3.py
def test_total_population():
    state_populations = [
        {
            "City": "New York",
            "Population": "8804190",
        },
        {
            "City": "Buffalo",
            "Population": "278349",
        },
        {
            "City": "Yonkers",
            "Population": "211569",
        },
    ]

    assert lesson_3.total_population(state_populations) == 9294108
```

Поскольку мы сами задаём входной параметр `total_population`, можно заранее определить ожидаемый результат. В данном случае суммарное население трёх городов составляет 9 294 108 человек.

Как и предыдущий тест ассета, этот тест выглядит как обычный код Python. Его также можно запустить с помощью `pytest`:

```bash
> pytest tests/test_lesson_3.py::test_total_population
...
tests/test_lesson_3.py .                                                          [100%]
```

### Тестирование материализаций

По мере усложнения пайплайнов полезно тестировать материализацию ассетов Dagster. Функция `dg.materialize()` выполняет ассеты и возвращает объект `dagster.ExecuteInProcessResult`. Затем можно проверить свойство `success`, чтобы убедиться, что всё материализовалось ожидаемым образом.

Поскольку ассет `total_population` зависит только от результата `state_population_file`, мы можем материализовать оба ассета вместе и убедиться в их корректной работе:

```python
# tests/test_lesson_3.py
def test_assets():
    _assets = [
        lesson_3.state_population_file,
        lesson_3.total_population,
    ]
    result = dg.materialize(_assets)
    assert result.success
```

```bash
> pytest tests/test_lesson_3.py::test_assets
...
tests/test_lesson_3.py .                                                          [100%]
```

Успешная материализация — хорошее начало, но нужно также проверить возвращаемые значения каждого ассета. К счастью, результат `materialize()` позволяет получить выходное значение каждого ассета с помощью метода `output_for_node()`:

```python
# tests/test_lesson_3.py
def test_assets():
    _assets = [
        lesson_3.state_population_file,
        lesson_3.total_population,
    ]
    result = dg.materialize(_assets)
    assert result.success

    state_populations = [
        {
            "City": "New York",
            "Population": "8804190",
        },
        {
            "City": "Buffalo",
            "Population": "278349",
        },
        {
            "City": "Yonkers",
            "Population": "211569",
        },
    ]
    assert result.output_for_node("state_population_file") == state_populations
    assert result.output_for_node("total_population") == 9294108
```

С помощью `output_for_node()` получаем результаты отдельных ассетов и проверяем, что они соответствуют ожиданиям.

### Логирование

Поскольку ассеты выполняются средствами Dagster, при вызове `materialize()` в журнал записываются стандартные события выполнения Dagster. Если повторно запустить `pytest` с флагом `-s`, отключающим перехват вывода, вместе с результатами тестов будут показаны логи Dagster:

```bash
> pytest tests/test_lesson_3.py::test_assets -s
...
tests/test_lesson_3.py 2025-02-14 09:30:11 -0600 - dagster - DEBUG - __ephemeral_asset_job__ - 7924f6b8-72c6-4789-b34a-d25b144f7f66 - 62349 - RUN_START - Started execution of run for "__ephemeral_asset_job__".
2025-02-14 09:30:11 -0600 - dagster - DEBUG - __ephemeral_asset_job__ - 7924f6b8-72c6-4789-b34a-d25b144f7f66 - 62349 - ENGINE_EVENT - Executing steps in process (pid: 62349)
2025-02-14 09:30:11 -0600 - dagster - DEBUG - __ephemeral_asset_job__ - 7924f6b8-72c6-4789-b34a-d25b144f7f66 - 62349 - RESOURCE_INIT_STARTED - Starting initialization of resources [io_manager].
...
```

Логи полезны при отладке упавшего теста и помогают локализовать ошибку.

{% /reading_section %}

{% reading_section mode="simple" %}

Входной ассет не обязательно материализовать ради теста следующего. Передай его результат как обычный аргумент функции — так проверишь именно интересующее вычисление.

**Примеры и практические шаги**

Добавим нижестоящий ассет для `state_population_file`, принимающий его результат:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset
def total_population(state_population_file: list[dict]) -> int:
    return sum([int(x["Population"]) for x in state_population_file])
```

Приведённый код определяет ассет `total_population`, который:

1. Принимает список словарей, возвращённый ассетом `state_population_file`.
2. Возвращает суммарное население всех городов списка.

Связь между `state_population_file` и `total_population` определяется входным параметром `total_population`. Как будет выглядеть тест этого ассета? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_3.py
def test_total_population():
    state_populations = [
        {
            "City": "New York",
            "Population": "8804190",
        },
        {
            "City": "Buffalo",
            "Population": "278349",
        },
        {
            "City": "Yonkers",
            "Population": "211569",
        },
    ]

    assert lesson_3.total_population(state_populations) == 9294108
```

Как и предыдущий тест ассета, этот тест выглядит как обычный код Python. Его также можно запустить с помощью `pytest`:

```bash
> pytest tests/test_lesson_3.py::test_total_population
...
tests/test_lesson_3.py .                                                          [100%]
```

### Тестирование материализаций

Поскольку ассет `total_population` зависит только от результата `state_population_file`, мы можем материализовать оба ассета вместе и убедиться в их корректной работе:

```python
# tests/test_lesson_3.py
def test_assets():
    _assets = [
        lesson_3.state_population_file,
        lesson_3.total_population,
    ]
    result = dg.materialize(_assets)
    assert result.success
```

```bash
> pytest tests/test_lesson_3.py::test_assets
...
tests/test_lesson_3.py .                                                          [100%]
```

Успешная материализация — хорошее начало, но нужно также проверить возвращаемые значения каждого ассета. К счастью, результат `materialize()` позволяет получить выходное значение каждого ассета с помощью метода `output_for_node()`:

```python
# tests/test_lesson_3.py
def test_assets():
    _assets = [
        lesson_3.state_population_file,
        lesson_3.total_population,
    ]
    result = dg.materialize(_assets)
    assert result.success

    state_populations = [
        {
            "City": "New York",
            "Population": "8804190",
        },
        {
            "City": "Buffalo",
            "Population": "278349",
        },
        {
            "City": "Yonkers",
            "Population": "211569",
        },
    ]
    assert result.output_for_node("state_population_file") == state_populations
    assert result.output_for_node("total_population") == 9294108
```

### Логирование

Поскольку ассеты выполняются средствами Dagster, при вызове `materialize()` в журнал записываются стандартные события выполнения Dagster. Если повторно запустить `pytest` с флагом `-s`, отключающим перехват вывода, вместе с результатами тестов будут показаны логи Dagster:

```bash
> pytest tests/test_lesson_3.py::test_assets -s
...
tests/test_lesson_3.py 2025-02-14 09:30:11 -0600 - dagster - DEBUG - __ephemeral_asset_job__ - 7924f6b8-72c6-4789-b34a-d25b144f7f66 - 62349 - RUN_START - Started execution of run for "__ephemeral_asset_job__".
2025-02-14 09:30:11 -0600 - dagster - DEBUG - __ephemeral_asset_job__ - 7924f6b8-72c6-4789-b34a-d25b144f7f66 - 62349 - ENGINE_EVENT - Executing steps in process (pid: 62349)
2025-02-14 09:30:11 -0600 - dagster - DEBUG - __ephemeral_asset_job__ - 7924f6b8-72c6-4789-b34a-d25b144f7f66 - 62349 - RESOURCE_INIT_STARTED - Starting initialization of resources [io_manager].
...
```

{% /reading_section %}

## Тестирование ассетов с конфигурациями запуска {% #3-testing-assets-with-run-configurations %}

{% reading_section mode="original" %}

Некоторые ассеты в пайплайнах Dagster могут принимать параметры, определённые вне выходных данных других ассетов. Обычно это конфигурации запуска, задаваемые во время выполнения.

Сейчас ассет `state_population_file` может разобрать только один файл. Создадим новый ассет `state_population_file_config` с конфигурацией запуска. Он сможет обрабатывать произвольный файл:

```python
# src/dagster_testing/defs/assets/lesson_3.py
class FilepathConfig(dg.Config):
    path: str


@dg.asset
def state_population_file_config(config: FilepathConfig) -> list[dict]:
    with open(config.path) as file:
        reader = csv.DictReader(file)
        return [row for row in reader]
```

Теперь напишем новый тест этого ассета. Поскольку можно передать любой файл, воспользуемся файлом `test.csv` из каталога `tests/data`. Этот файл имеет ту же схему, что и `ny.csv`, но содержит тестовые данные.

```
City,Population
Example 1,4500000
Example 2,3000000
Example 3,1000000
```

Для тестирования ассета с конфигурацией запуска нужно передать требуемую конфигурацию в качестве входного параметра. Вот как будет выглядеть тест. Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_3.py
def test_state_population_file_config():
    file_path = Path(__file__).absolute().parent / "data/test.csv"

    config_file = assets.FilepathConfig(path=file_path.as_posix())
    assert lesson_3.state_population_file_config(config_file) == [
        {
            "City": "Example 1",
            "Population": "4500000",
        },
        {
            "City": "Example 2",
            "Population": "3000000",
        },
        {
            "City": "Example 3",
            "Population": "1000000",
        },
    ]
```

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_config
...
tests/test_lesson_3.py .                                                          [100%]
```

### Фикстуры pytest

При совместном использовании Dagster и `pytest` можно воспользоваться возможностями `pytest`, чтобы упростить повторное использование тестового кода. Если `FilepathConfig` используется несколькими тестами, полезно создать фикстуру `pytest`:

```python
# tests/test_lesson_3.py
@pytest.fixture()
def config_file():
    file_path = Path(__file__).absolute().parent / "data/test.csv"
    return lesson_3.FilepathConfig(path=file_path.as_posix())


def test_state_population_file_config_fixture_1(config_file):
    assert lesson_3.state_population_file_config(config_file) == [
        {
            "City": "Example 1",
            "Population": "4500000",
        },
        {
            "City": "Example 2",
            "Population": "3000000",
        },
        {
            "City": "Example 3",
            "Population": "1000000",
        },
    ]
```

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_config_fixture_1
tests/test_lesson_3.py .                                                          [100%]
```

### Несколько фикстур pytest

Фикстуры упрощают чтение тестового кода и позволяют объединить части, используемые несколькими тестами. Тесты могут использовать несколько фикстур. Например, можно добавить дополнительную фикстуру для ожидаемого результата функции:

```python
# tests/test_lesson_3.py
@pytest.fixture()
def config_file():
    file_path = Path(__file__).absolute().parent / "data/test.csv"
    return lesson_3.FilepathConfig(path=file_path.as_posix())


@pytest.fixture()
def file_example_output():
    return [
        {
            "City": "Example 1",
            "Population": "4500000",
        },
        {
            "City": "Example 2",
            "Population": "3000000",
        },
        {
            "City": "Example 3",
            "Population": "1000000",
        },
    ]


def test_state_population_file_config_fixture_2(config_file, file_example_output):
    assert lesson_3.state_population_file_config(config_file) == file_example_output
```

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_config_fixture_2
...
tests/test_lesson_3.py .                                                          [100%]
```

### Передача конфигурации запуска при материализации

Для передачи конфигурации запуска при материализации необходимо указать дополнительный параметр `run_config` в вызове `materialize()`. Этот параметр принимает объект `RunConfig`, сопоставляющий конкретную конфигурацию запуска с ассетом, которому она необходима:

```python
# tests/test_lesson_3.py
def test_assets_config(config_file, file_example_output):
    _assets = [
        lesson_3.state_population_file_config,
        lesson_3.total_population_config,
    ]
    result = dg.materialize(
        assets=_assets,
        run_config=dg.RunConfig({"state_population_file_config": config_file}),
    )
    assert result.success

    assert result.output_for_node("state_population_file_config") == file_example_output
    assert result.output_for_node("total_population_config") == 8500000
```

```bash
> pytest tests/test_lesson_3.py::test_assets_config
...
tests/test_lesson_3.py .                                                          [100%]
```

Конфигурацию также можно передать с помощью YAML в формате, аналогичном интерфейсу Dagster. Вот та же конфигурация запуска в YAML:

```yaml
ops:
  state_population_file_config:
    config:
      path: "tests/data/test.csv"
```

Затем обновим параметр `run_config`, чтобы использовать этот YAML-файл:

```python {% obfuscated="true" %}
# tests/test_lesson_3.py
def test_assets_config_yaml(file_example_output):
    _assets = [
        lesson_3.state_population_file_config,
        lesson_3.total_population_config,
    ]
    result = dg.materialize(
        assets=_assets,
        run_config=yaml.safe_load(
            (Path(__file__).absolute().parent / "configs/lesson_3.yaml").open()
        ),
    )
    assert result.success

    assert result.output_for_node("state_population_file_config") == file_example_output
    assert result.output_for_node("total_population_config") == 8500000
```

```bash
> pytest tests/test_lesson_3.py::test_assets_config_yaml
...
tests/test_lesson_3.py .                                                          [100%]
```

При выполнении тестов результат использования `dg.RunConfig` или эквивалентной конфигурации из YAML одинаков. YAML может оказаться удобнее для чтения сложных конфигураций или хранения примеров для пользователей, которые будут запускать выполнение через интерфейс Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Конфигурация — входные параметры запуска. Создай объект Config с известными значениями и передай его ассету, чтобы проверить разные варианты поведения.

**Примеры и практические шаги**

Сейчас ассет `state_population_file` может разобрать только один файл. Создадим новый ассет `state_population_file_config` с конфигурацией запуска. Он сможет обрабатывать произвольный файл:

```python
# src/dagster_testing/defs/assets/lesson_3.py
class FilepathConfig(dg.Config):
    path: str


@dg.asset
def state_population_file_config(config: FilepathConfig) -> list[dict]:
    with open(config.path) as file:
        reader = csv.DictReader(file)
        return [row for row in reader]
```

Теперь напишем новый тест этого ассета. Поскольку можно передать любой файл, воспользуемся файлом `test.csv` из каталога `tests/data`. Этот файл имеет ту же схему, что и `ny.csv`, но содержит тестовые данные.

```
City,Population
Example 1,4500000
Example 2,3000000
Example 3,1000000
```

Для тестирования ассета с конфигурацией запуска нужно передать требуемую конфигурацию в качестве входного параметра. Вот как будет выглядеть тест. Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_3.py
def test_state_population_file_config():
    file_path = Path(__file__).absolute().parent / "data/test.csv"

    config_file = assets.FilepathConfig(path=file_path.as_posix())
    assert lesson_3.state_population_file_config(config_file) == [
        {
            "City": "Example 1",
            "Population": "4500000",
        },
        {
            "City": "Example 2",
            "Population": "3000000",
        },
        {
            "City": "Example 3",
            "Population": "1000000",
        },
    ]
```

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_config
...
tests/test_lesson_3.py .                                                          [100%]
```

### Фикстуры pytest

При совместном использовании Dagster и `pytest` можно воспользоваться возможностями `pytest`, чтобы упростить повторное использование тестового кода. Если `FilepathConfig` используется несколькими тестами, полезно создать фикстуру `pytest`:

```python
# tests/test_lesson_3.py
@pytest.fixture()
def config_file():
    file_path = Path(__file__).absolute().parent / "data/test.csv"
    return lesson_3.FilepathConfig(path=file_path.as_posix())


def test_state_population_file_config_fixture_1(config_file):
    assert lesson_3.state_population_file_config(config_file) == [
        {
            "City": "Example 1",
            "Population": "4500000",
        },
        {
            "City": "Example 2",
            "Population": "3000000",
        },
        {
            "City": "Example 3",
            "Population": "1000000",
        },
    ]
```

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_config_fixture_1
tests/test_lesson_3.py .                                                          [100%]
```

### Несколько фикстур pytest

Фикстуры упрощают чтение тестового кода и позволяют объединить части, используемые несколькими тестами. Тесты могут использовать несколько фикстур. Например, можно добавить дополнительную фикстуру для ожидаемого результата функции:

```python
# tests/test_lesson_3.py
@pytest.fixture()
def config_file():
    file_path = Path(__file__).absolute().parent / "data/test.csv"
    return lesson_3.FilepathConfig(path=file_path.as_posix())


@pytest.fixture()
def file_example_output():
    return [
        {
            "City": "Example 1",
            "Population": "4500000",
        },
        {
            "City": "Example 2",
            "Population": "3000000",
        },
        {
            "City": "Example 3",
            "Population": "1000000",
        },
    ]


def test_state_population_file_config_fixture_2(config_file, file_example_output):
    assert lesson_3.state_population_file_config(config_file) == file_example_output
```

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_config_fixture_2
...
tests/test_lesson_3.py .                                                          [100%]
```

### Передача конфигурации запуска при материализации

Для передачи конфигурации запуска при материализации необходимо указать дополнительный параметр `run_config` в вызове `materialize()`. Этот параметр принимает объект `RunConfig`, сопоставляющий конкретную конфигурацию запуска с ассетом, которому она необходима:

```python
# tests/test_lesson_3.py
def test_assets_config(config_file, file_example_output):
    _assets = [
        lesson_3.state_population_file_config,
        lesson_3.total_population_config,
    ]
    result = dg.materialize(
        assets=_assets,
        run_config=dg.RunConfig({"state_population_file_config": config_file}),
    )
    assert result.success

    assert result.output_for_node("state_population_file_config") == file_example_output
    assert result.output_for_node("total_population_config") == 8500000
```

```bash
> pytest tests/test_lesson_3.py::test_assets_config
...
tests/test_lesson_3.py .                                                          [100%]
```

Конфигурацию также можно передать с помощью YAML в формате, аналогичном интерфейсу Dagster. Вот та же конфигурация запуска в YAML:

```yaml
ops:
  state_population_file_config:
    config:
      path: "tests/data/test.csv"
```

Затем обновим параметр `run_config`, чтобы использовать этот YAML-файл:

```python {% obfuscated="true" %}
# tests/test_lesson_3.py
def test_assets_config_yaml(file_example_output):
    _assets = [
        lesson_3.state_population_file_config,
        lesson_3.total_population_config,
    ]
    result = dg.materialize(
        assets=_assets,
        run_config=yaml.safe_load(
            (Path(__file__).absolute().parent / "configs/lesson_3.yaml").open()
        ),
    )
    assert result.success

    assert result.output_for_node("state_population_file_config") == file_example_output
    assert result.output_for_node("total_population_config") == 8500000
```

```bash
> pytest tests/test_lesson_3.py::test_assets_config_yaml
...
tests/test_lesson_3.py .                                                          [100%]
```

{% /reading_section %}

## Тестирование типов выходных данных ассетов {% #4-testing-asset-output-types %}

{% reading_section mode="original" %}

В обычном Python функция может успешно выполняться, даже если её результат не соответствует аннотации типа. Например:

```python
# src/dagster_testing/defs/assets/lesson_3.py
def func_wrong_type() -> str:
    return 2
```

```python
# tests/test_lesson_3.py
def test_func_wrong_type():
    assert lesson_3.func_wrong_type() == 2
```

Приведённый тест пройдёт, хотя функция аннотирована как возвращающая `str`, а фактически возвращает `int`.

Одно из преимуществ Dagster — проверка типов при выполнении ассетов с аннотациями типов. Это помогает повысить качество данных и целостность пайплайнов, проверяя соответствие выходных данных ожидаемому типу.

Попробуем тот же пример с Dagster:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset
def wrong_type_annotation() -> str:
    return 2
```

```python
# tests/test_lesson_3.py
def test_wrong_type_annotation():
    assert lesson_3.wrong_type_annotation() == 2
```

Пройдёт ли тест? Нажми **View answer**, чтобы посмотреть ответ.

```bash {% obfuscated="true" %}
> pytest tests/test_lesson_3.py::test_wrong_type_annotation
...
tests/test_lesson_3.py F                        [100%]
...
E           dagster._core.errors.DagsterTypeCheckDidNotPass: Type check failed for op "wrong_type_annotation" output "result" - expected type "String". Description: Value "2" of python type "int" must be a string.
...
FAILED tests/test_lesson_3.py::test_wrong_type_annotation - dagster._core.errors.DagsterTypeCheckDidNotPass: Type check failed...
```

Поскольку Dagster проверяет типы в рамках собственного выполнения, обычно не нужно писать отдельные тесты, дублирующие эту проверку. Указывай аннотации типов для ассетов, где типы важны. Помни, что прямой вызов функции в обход материализации не обязательно выполняет проверку типов Dagster.

### Обработка исключений

Хотя отдельно проверять встроенный механизм контроля типов обычно не требуется, полезно писать тесты, проверяющие исключения. Например, можно убедиться, что ассет корректно завершается ошибкой, если не удаётся подключиться к базе данных или превышен лимит запросов API.

В `pytest` обработка исключений при тестировании Dagster происходит так же, как при тестировании обычных функций Python. Если бы мы хотели написать тест, проверяющий, что ассет `wrong_type_annotation` вызывает ошибку, он выглядел бы так:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset
def wrong_type_annotation() -> str:
    return 2
```

```python
# tests/test_lesson_3.py
def test_wrong_type_annotation_error():
    with pytest.raises(DagsterTypeCheckDidNotPass):
        lesson_3.wrong_type_annotation()
```

```bash
> pytest tests/test_lesson_3.py::test_wrong_type_annotation_error
...
tests/test_lesson_3.py .                                                          [100%]
```

{% /reading_section %}

{% reading_section mode="simple" %}

Важно знать, что именно возвращает ассет: данные, Output или MaterializeResult. Проверяй нужное значение и метаданные, а не случайные детали объекта.

**Примеры и практические шаги**

В обычном Python функция может успешно выполняться, даже если её результат не соответствует аннотации типа. Например:

```python
# src/dagster_testing/defs/assets/lesson_3.py
def func_wrong_type() -> str:
    return 2
```

```python
# tests/test_lesson_3.py
def test_func_wrong_type():
    assert lesson_3.func_wrong_type() == 2
```

Попробуем тот же пример с Dagster:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset
def wrong_type_annotation() -> str:
    return 2
```

```python
# tests/test_lesson_3.py
def test_wrong_type_annotation():
    assert lesson_3.wrong_type_annotation() == 2
```

Пройдёт ли тест? Нажми **View answer**, чтобы посмотреть ответ.

```bash {% obfuscated="true" %}
> pytest tests/test_lesson_3.py::test_wrong_type_annotation
...
tests/test_lesson_3.py F                        [100%]
...
E           dagster._core.errors.DagsterTypeCheckDidNotPass: Type check failed for op "wrong_type_annotation" output "result" - expected type "String". Description: Value "2" of python type "int" must be a string.
...
FAILED tests/test_lesson_3.py::test_wrong_type_annotation - dagster._core.errors.DagsterTypeCheckDidNotPass: Type check failed...
```

### Обработка исключений

В `pytest` обработка исключений при тестировании Dagster происходит так же, как при тестировании обычных функций Python. Если бы мы хотели написать тест, проверяющий, что ассет `wrong_type_annotation` вызывает ошибку, он выглядел бы так:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset
def wrong_type_annotation() -> str:
    return 2
```

```python
# tests/test_lesson_3.py
def test_wrong_type_annotation_error():
    with pytest.raises(DagsterTypeCheckDidNotPass):
        lesson_3.wrong_type_annotation()
```

```bash
> pytest tests/test_lesson_3.py::test_wrong_type_annotation_error
...
tests/test_lesson_3.py .                                                          [100%]
```

{% /reading_section %}

## Тестирование ассетов с контекстом выполнения {% #5-testing-assets-with-execution-context %}

{% reading_section mode="original" %}

В Dagster ассеты могут принимать специальный необязательный аргумент `context`. Он предоставляет доступ к объекту `AssetExecutionContext`, открывающему соответствующие API ресурсов, конфигурации и логирования.

Если ассеты не используют API контекста, при тестировании не нужно заботиться о `context`.

Однако если переписать ассет `state_population_file`, добавив логирование через контекст, потребуется обновить тесты:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset()
def state_population_file_logging(context: dg.AssetExecutionContext) -> list[dict]:
    file_path = Path(__file__).absolute().parent / "../data/ny.csv"

    context.log.info(f"Reading file {file_path}")

    with open(file_path) as file:
        reader = csv.DictReader(file)
        return [row for row in reader]
```

Теперь тест этого ассета должен включать объект контекста. Следующий тест, работавший для ассета без `context`, завершится ошибкой:

```python
# tests/test_lesson_3.py
def test_state_population_file_logging_no_context(file_output):
    result = lesson_3.state_population_file_logging()
    assert result == file_output
```

Задать объект контекста для тестирования можно с помощью функции Dagster `build_asset_context`. Она позволяет установить параметр `context`:

```python
# tests/test_lesson_3.py
def test_state_population_file_logging(file_output):
    context = dg.build_asset_context()
    result = lesson_3.state_population_file_logging(context)
    assert result == file_output
```

Теперь тест должен пройти.

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_logging
...
tests/test_lesson_3.py .                                                          [100%]
```

### Работа с контекстом при materialize()

Контекст можно обрабатывать и с помощью `materialize()`. Мы уже видели, что эта функция выполняет ассеты и предоставляет необходимые сведения о запуске:

```python
# tests/test_lesson_3.py
def test_assets_context(file_output):
    result = dg.materialize(
        assets=[lesson_3.state_population_file_logging],
    )
    assert result.success

    assert result.output_for_node("state_population_file_logging") == file_output
```

При использовании `dg.materialize()` не нужно явно передавать контекст.

#### Передача контекста для партиционированных ассетов

Ещё одна ситуация, в которой может потребоваться контекст, — тестирование партиционированного ассета. Снова перепишем ассет `state_population_file`, теперь сделав его партиционированным. Определим три статические партиции, по одной для каждого файла штата в каталоге `data`:

```python
# src/dagster_testing/defs/assets/lesson_3.py
file_partitions = dg.StaticPartitionsDefinition(["ca.csv", "mn.csv", "ny.csv"])


@dg.asset(partitions_def=file_partitions)
def state_population_file_partition(context: dg.AssetExecutionContext) -> list[dict]:
    file_path = Path(__file__).absolute().parent / f"../data/{context.partition_key}"
    with open(file_path) as file:
        reader = csv.DictReader(file)
        return [row for row in reader]
```

Для выполнения этого ассета нужно передать одну из трёх партиций. Можно использовать `build_asset_context()` для создания объекта контекста и задания ключа партиции при тестировании:

```python
# tests/test_lesson_3.py
def test_state_population_file_partition(file_output):
    context = dg.build_asset_context(partition_key="ny.csv")
    assert lesson_3.state_population_file_partition(context) == file_output
```

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_partition
...
tests/test_lesson_3.py .                                                          [100%]
```

По-прежнему можно выполнять ассеты с контекстом через `materialize()`, но потребуется указать конкретную партицию:

```python
# tests/test_lesson_3.py
def test_assets_partition(file_output):
    result = dg.materialize(
        assets=[
            lesson_3.state_population_file_partition,
        ],
        partition_key="ny.csv",
    )
    assert result.success

    assert result.output_for_node("state_population_file_partition") == file_output
```

```bash
> pytest tests/test_lesson_3.py::test_assets_partition
...
tests/test_lesson_3.py .                                                          [100%]
```

Важно помнить, что при материализации нескольких партиционированных ассетов через `materialize()`, как и при запуске в интерфейсе Dagster, нельзя выполнять их вместе, если они не имеют совместимого определения партиций для данного запуска. Например, если попытаться выполнить следующую материализацию с дополнительным ассетом, тест завершится ошибкой:

```python
# tests/test_lesson_3.py
def test_assets_multiple_partition() -> None:
    result = dg.materialize(
        assets=[
            lesson_3.state_population_file_partition,
            lesson_3.partition_asset_letter,
        ],
        partition_key="ny.csv",
    )
    assert result.success

    result.output_for_node("state_population_file_partition") == 1
    result.output_for_node("partition_asset_letter") == "A"
```

{% /reading_section %}

{% reading_section mode="simple" %}

Если ассету нужен context, создай тестовый контекст средствами Dagster. Так можно проверять логи, ресурсы и сведения о запуске без полноценного production run.

**Примеры и практические шаги**

Однако если переписать ассет `state_population_file`, добавив логирование через контекст, потребуется обновить тесты:

```python
# src/dagster_testing/defs/assets/lesson_3.py
@dg.asset()
def state_population_file_logging(context: dg.AssetExecutionContext) -> list[dict]:
    file_path = Path(__file__).absolute().parent / "../data/ny.csv"

    context.log.info(f"Reading file {file_path}")

    with open(file_path) as file:
        reader = csv.DictReader(file)
        return [row for row in reader]
```

Теперь тест этого ассета должен включать объект контекста. Следующий тест, работавший для ассета без `context`, завершится ошибкой:

```python
# tests/test_lesson_3.py
def test_state_population_file_logging_no_context(file_output):
    result = lesson_3.state_population_file_logging()
    assert result == file_output
```

Задать объект контекста для тестирования можно с помощью функции Dagster `build_asset_context`. Она позволяет установить параметр `context`:

```python
# tests/test_lesson_3.py
def test_state_population_file_logging(file_output):
    context = dg.build_asset_context()
    result = lesson_3.state_population_file_logging(context)
    assert result == file_output
```

Теперь тест должен пройти.

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_logging
...
tests/test_lesson_3.py .                                                          [100%]
```

### Работа с контекстом при materialize()

Контекст можно обрабатывать и с помощью `materialize()`. Мы уже видели, что эта функция выполняет ассеты и предоставляет необходимые сведения о запуске:

```python
# tests/test_lesson_3.py
def test_assets_context(file_output):
    result = dg.materialize(
        assets=[lesson_3.state_population_file_logging],
    )
    assert result.success

    assert result.output_for_node("state_population_file_logging") == file_output
```

#### Передача контекста для партиционированных ассетов

Ещё одна ситуация, в которой может потребоваться контекст, — тестирование партиционированного ассета. Снова перепишем ассет `state_population_file`, теперь сделав его партиционированным. Определим три статические партиции, по одной для каждого файла штата в каталоге `data`:

```python
# src/dagster_testing/defs/assets/lesson_3.py
file_partitions = dg.StaticPartitionsDefinition(["ca.csv", "mn.csv", "ny.csv"])


@dg.asset(partitions_def=file_partitions)
def state_population_file_partition(context: dg.AssetExecutionContext) -> list[dict]:
    file_path = Path(__file__).absolute().parent / f"../data/{context.partition_key}"
    with open(file_path) as file:
        reader = csv.DictReader(file)
        return [row for row in reader]
```

Для выполнения этого ассета нужно передать одну из трёх партиций. Можно использовать `build_asset_context()` для создания объекта контекста и задания ключа партиции при тестировании:

```python
# tests/test_lesson_3.py
def test_state_population_file_partition(file_output):
    context = dg.build_asset_context(partition_key="ny.csv")
    assert lesson_3.state_population_file_partition(context) == file_output
```

```bash
> pytest tests/test_lesson_3.py::test_state_population_file_partition
...
tests/test_lesson_3.py .                                                          [100%]
```

По-прежнему можно выполнять ассеты с контекстом через `materialize()`, но потребуется указать конкретную партицию:

```python
# tests/test_lesson_3.py
def test_assets_partition(file_output):
    result = dg.materialize(
        assets=[
            lesson_3.state_population_file_partition,
        ],
        partition_key="ny.csv",
    )
    assert result.success

    assert result.output_for_node("state_population_file_partition") == file_output
```

```bash
> pytest tests/test_lesson_3.py::test_assets_partition
...
tests/test_lesson_3.py .                                                          [100%]
```

Важно помнить, что при материализации нескольких партиционированных ассетов через `materialize()`, как и при запуске в интерфейсе Dagster, нельзя выполнять их вместе, если они не имеют совместимого определения партиций для данного запуска. Например, если попытаться выполнить следующую материализацию с дополнительным ассетом, тест завершится ошибкой:

```python
# tests/test_lesson_3.py
def test_assets_multiple_partition() -> None:
    result = dg.materialize(
        assets=[
            lesson_3.state_population_file_partition,
            lesson_3.partition_asset_letter,
        ],
        partition_key="ny.csv",
    )
    assert result.success

    result.output_for_node("state_population_file_partition") == 1
    result.output_for_node("partition_asset_letter") == "A"
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
