---
title: "Урок 4: Подмена зависимостей (mocking)"
module: dagster_testing
lesson: "4"
readingMode: true
---

# Урок 4: Подмена зависимостей (mocking)

[К оглавлению курса](/dagster-testing)

## Содержание

- [Обзор](#0-overview)
- [Тестирование с mock-объектами](#1-testing-with-mocks)
- [Тестирование с ресурсами](#2-testing-with-resources)
- [Тестирование материализации с ресурсами](#3-materializing-resource-tests)
- [Подмена ресурсов при тестировании](#4-mocking-resources-for-testing)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

По мере масштабирования твоя платформа данных будет взаимодействовать со всё большим количеством систем. Написание тестов для внешних систем может быть проблематичным, поскольку теперь приходится зависеть от компонентов за пределами приложения.

В этом уроке мы обсудим, как писать тесты при работе с другими сервисами, в частности как имитировать работу этих систем при тестировании.

{% /reading_section %}

{% reading_section mode="simple" %}

Что делать, если ассет обращается к сети или базе? В модульных тестах заменим внешнюю зависимость управляемой заглушкой.

{% /reading_section %}

## Тестирование с mock-объектами {% #1-testing-with-mocks %}

{% reading_section mode="original" %}

До сих пор ни один из созданных ассетов не подключался к другим сервисам. При построении настоящей платформы данных это редко бывает так. Даже платформа небольшой организации использует десятки внешних систем.

В уроке 2 наш пайплайн загружал данные о населении городов из локального CSV. Как бы он выглядел, если бы вместо этого мы запрашивали данные о городах через API?

Представим, что существует API для получения численности населения городов по штатам (к сожалению, в действительности такого API нет, но для тестирования это неважно). Допустим, конечная точка API находится на `fake.com`, а пример запроса для конкретного штата выглядит так:

```bash
> curl -X GET "https://fake.com/population.json?state=ny" -H "Accept: application/json"

{
  "cities": [
    {"name": "New York City", "population": 8804190},
    {"name": "Buffalo", "population": 278349},
    {"name": "Rochester", "population": 211328},
    {"name": "Yonkers", "population": 201344},
    {"name": "Syracuse", "population": 148620}
    ...
  ]
}
```

Перепишем ассет `state_population_file`, чтобы вместо чтения файла он использовал эту конечную точку для получения необходимых данных. Вот как будет выглядеть новый ассет:

```python
# src/dagster_testing/defs/assets/lesson_4.py
API_URL = "https://fake.com/population.json"


@dg.asset
def state_population_api() -> list[dict]:
    output = []
    try:
        response = requests.get(API_URL, params={"state": "ny"})
        response.raise_for_status()

        for doc in response.json().get("cities"):
            output.append(
                {
                    "city": doc.get("city_name"),
                    "population": doc.get("city_population"),
                }
            )

        return output

    except requests.exceptions.RequestException:
        return output
```

Приведённый код:

1. Запрашивает у воображаемого API данные штата "ny".
2. Извлекает JSON из ответа API.
3. Разбирает JSON и извлекает поля "name" и "population" для каждого города.
4. Возвращает данные в виде списка словарей.

Всё понятно, но как тестировать этот ассет, особенно учитывая, что API даже не существует?

### Mock-объекты

При написании тестов не всегда нужно подключаться к используемой внешней системе. Из соображений стоимости, времени, безопасности и по многим другим причинам обычно лучше изолировать внешние зависимости от модульных тестов, которые должны быстро и предсказуемо проверять код.

{% callout %}
> 💡 Можно использовать тесты, подключающиеся к реальным системам. Мы обсудим их в следующем уроке.
{% /callout %}

Чтобы обеспечить изоляцию кода Python, можно использовать mock-объекты из `unittest.mock`. Они позволяют заменять зависимости контролируемыми ответами. При использовании mock-объектов подумай:

1. Какой сервис нужно имитировать.
2. Как имитируемый сервис должен работать, чтобы удовлетворить требованиям теста.

Начнём с сервиса, который нужно заменить. В данном случае это API `fake.com`. Мы обращаемся к API через библиотеку Python `requests`, поэтому в тесте необходимо имитировать её работу.

Далее рассмотрим, что возвращает вызов API. Мы знаем структуру JSON, поэтому можно создать `pytest.fixture` с примером данных:

```python
# tests/test_lesson_4.py
@pytest.fixture
def example_response():
    return {
    "cities": [
        {
            "city_name": "New York",
            "city_population": 8804190,
        },
        {
            "city_name": "Buffalo",
            "city_population": 278349,
        },
    ],
}
```

Теперь нужно настроить функцию `get` в `requests`, чтобы она возвращала наш пример ответа. Воспользуемся [Mock](https://docs.python.org/3/library/unittest.mock.html#unittest.mock.Mock) для задания такого поведения:

```python
mock_response = Mock()
mock_response.json.return_value = example_response
mock_response.raise_for_status.return_value = None
```

Этот код создаёт mock-объект и задаёт для `json()` возвращаемое значение с примером ответа. Теперь можно перенести этот фрагмент в тест. Добавим к тестовой функции декоратор `@patch`, который временно заменяет указанный объект. В данном случае будет подменена функция `requests.get`.

```python
# tests/test_lesson_4.py
@patch("requests.get")
def test_state_population_api(mock_get, example_response):
    mock_response = Mock()
    mock_response.json.return_value = example_response
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    result = lesson_4.state_population_api()

    assert len(result) == 2
    assert result[0] == {
        "city": "New York",
        "population": 8804190,
    }
    mock_get.assert_called_once_with(lesson_4.API_URL, params={"state": "ny"})
```

Приведённый код:

1. Временно заменяет `requests.get`.
2. Использует подменённый объект как входной параметр вместе с фикстурой `example_response`.
3. Создаёт `Mock()` и задаёт возвращаемое значение `json()` равным `example_response`.
4. Задаёт для подменённого объекта `mock_get` возвращаемое значение с имитируемым ответом.
5. Выполняет ассет.
6. С помощью `assert` проверяет соответствие результата ассета ожиданиям.
7. Проверяет, что mock-объект был вызван с правильным URL и параметрами.

Тест по-прежнему можно запускать с помощью pytest.

```bash
> pytest tests/test_lesson_4.py::test_state_population_api
...
tests/test_lesson_4.py .                                                          [100%]
```

Тест полностью обходит API и возвращает наши тестовые данные.

{% /reading_section %}

{% reading_section mode="simple" %}

Mock имитирует внешний объект и позволяет задать его ответ. Мы проверяем реакцию своего кода, не отправляя реальный запрос.

**Примеры и практические шаги**

Представим, что существует API для получения численности населения городов по штатам (к сожалению, в действительности такого API нет, но для тестирования это неважно). Допустим, конечная точка API находится на `fake.com`, а пример запроса для конкретного штата выглядит так:

```bash
> curl -X GET "https://fake.com/population.json?state=ny" -H "Accept: application/json"

{
  "cities": [
    {"name": "New York City", "population": 8804190},
    {"name": "Buffalo", "population": 278349},
    {"name": "Rochester", "population": 211328},
    {"name": "Yonkers", "population": 201344},
    {"name": "Syracuse", "population": 148620}
    ...
  ]
}
```

Перепишем ассет `state_population_file`, чтобы вместо чтения файла он использовал эту конечную точку для получения необходимых данных. Вот как будет выглядеть новый ассет:

```python
# src/dagster_testing/defs/assets/lesson_4.py
API_URL = "https://fake.com/population.json"


@dg.asset
def state_population_api() -> list[dict]:
    output = []
    try:
        response = requests.get(API_URL, params={"state": "ny"})
        response.raise_for_status()

        for doc in response.json().get("cities"):
            output.append(
                {
                    "city": doc.get("city_name"),
                    "population": doc.get("city_population"),
                }
            )

        return output

    except requests.exceptions.RequestException:
        return output
```

Приведённый код:

1. Запрашивает у воображаемого API данные штата "ny".
2. Извлекает JSON из ответа API.
3. Разбирает JSON и извлекает поля "name" и "population" для каждого города.
4. Возвращает данные в виде списка словарей.

### Mock-объекты

При написании тестов не всегда нужно подключаться к используемой внешней системе. Из соображений стоимости, времени, безопасности и по многим другим причинам обычно лучше изолировать внешние зависимости от модульных тестов, которые должны быстро и предсказуемо проверять код.

{% callout %}
> 💡 Можно использовать тесты, подключающиеся к реальным системам. Мы обсудим их в следующем уроке.
{% /callout %}

Чтобы обеспечить изоляцию кода Python, можно использовать mock-объекты из `unittest.mock`. Они позволяют заменять зависимости контролируемыми ответами. При использовании mock-объектов подумай:

1. Какой сервис нужно имитировать.
2. Как имитируемый сервис должен работать, чтобы удовлетворить требованиям теста.

Далее рассмотрим, что возвращает вызов API. Мы знаем структуру JSON, поэтому можно создать `pytest.fixture` с примером данных:

```python
# tests/test_lesson_4.py
@pytest.fixture
def example_response():
    return {
    "cities": [
        {
            "city_name": "New York",
            "city_population": 8804190,
        },
        {
            "city_name": "Buffalo",
            "city_population": 278349,
        },
    ],
}
```

Теперь нужно настроить функцию `get` в `requests`, чтобы она возвращала наш пример ответа. Воспользуемся [Mock](https://docs.python.org/3/library/unittest.mock.html#unittest.mock.Mock) для задания такого поведения:

```python
mock_response = Mock()
mock_response.json.return_value = example_response
mock_response.raise_for_status.return_value = None
```

Этот код создаёт mock-объект и задаёт для `json()` возвращаемое значение с примером ответа. Теперь можно перенести этот фрагмент в тест. Добавим к тестовой функции декоратор `@patch`, который временно заменяет указанный объект. В данном случае будет подменена функция `requests.get`.

```python
# tests/test_lesson_4.py
@patch("requests.get")
def test_state_population_api(mock_get, example_response):
    mock_response = Mock()
    mock_response.json.return_value = example_response
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    result = lesson_4.state_population_api()

    assert len(result) == 2
    assert result[0] == {
        "city": "New York",
        "population": 8804190,
    }
    mock_get.assert_called_once_with(lesson_4.API_URL, params={"state": "ny"})
```

Приведённый код:

1. Временно заменяет `requests.get`.
2. Использует подменённый объект как входной параметр вместе с фикстурой `example_response`.
3. Создаёт `Mock()` и задаёт возвращаемое значение `json()` равным `example_response`.
4. Задаёт для подменённого объекта `mock_get` возвращаемое значение с имитируемым ответом.
5. Выполняет ассет.
6. С помощью `assert` проверяет соответствие результата ассета ожиданиям.
7. Проверяет, что mock-объект был вызван с правильным URL и параметрами.

Тест по-прежнему можно запускать с помощью pytest.

```bash
> pytest tests/test_lesson_4.py::test_state_population_api
...
tests/test_lesson_4.py .                                                          [100%]
```

{% /reading_section %}

## Тестирование с ресурсами {% #2-testing-with-resources %}

{% reading_section mode="original" %}

В Dagster внешние зависимости не всегда определяются непосредственно внутри ассетов. Обычно они переиспользуются несколькими ассетами. Здесь пригодятся ресурсы.

Ресурсы — объекты, предоставляющие доступ к внешним системам, базам данных или сервисам и используемые для управления зависимостями в Dagster.

Можно вынести код работы с API из ассета в ресурс. В данном примере ресурс представляет собой класс, наследуемый от `dg.ConfigurableResource`. Он может иметь любое количество методов, используемых ассетами. В нашем ресурсе будет только один метод — `get_cities`.

```python
# src/dagster_testing/defs/assets/lesson_4.py
class StatePopulation(dg.ConfigurableResource):
    def get_cities(self, state: str) -> list[dict]:
        output = []
        try:
            response = requests.get(API_URL, params={"state": state})
            response.raise_for_status()

            for doc in response.json().get("cities"):
                output.append(
                    {
                        "city": doc.get("city_name"),
                        "population": doc.get("city_population"),
                    }
                )

            return output

        except requests.exceptions.RequestException:
            return output
```

Этот код практически не изменился по сравнению с ассетом `state_population_api`. Он подключается к API, получает JSON и возвращает разобранные результаты.

Поскольку теперь ресурс содержит всю логику подключения к API, можно написать новый ассет, вызывающий его метод:

```python
# src/dagster_testing/defs/assets/lesson_4.py
@dg.asset
def state_population_api_resource(
    state_population_resource: StatePopulation,
) -> list[dict]:
    return state_population_resource.get_cities("ny")
```

### Тестирование ресурсов

Наш ассет изменился. Теперь для его выполнения требуется инициализированный ресурс `StatePopulation`:

```python
assets.state_population_api_resource(assets.StatePopulation())
```

Но основная логика осталась неизменной. Что нужно изменить в тесте? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_4.py
@patch("requests.get")
def test_state_population_api_resource_mock(mock_get, example_response):
    mock_response = Mock()
    mock_response.json.return_value = example_response
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    result = lesson_4.state_population_api_resource(lesson_4.StatePopulation())

    assert len(result) == 2
    assert result[0] == {
        "city": "New York",
        "population": 8804190,
    }
    mock_get.assert_called_once_with(lesson_4.API_URL, params={"state": "ny"})

```

```bash
> pytest tests/test_lesson_4.py::test_state_population_api_resource_mock
...
tests/test_lesson_4.py .                                                          [100%]
```

На удивление немногое. По-прежнему нужно подменить метод `requests.get`, поэтому вся настройка mock-объектов останется прежней. Главное отличие в том, что запрос выполняется ресурсом, а не самим ассетом. С точки зрения тестирования это почти ничего не меняет, поэтому практически весь тест сохраняется.

{% /reading_section %}

{% reading_section mode="simple" %}

Ресурс отделяет бизнес-логику от способа общения с внешней системой. В тесте можно передать другой ресурс с тем же интерфейсом.

**Примеры и практические шаги**

Можно вынести код работы с API из ассета в ресурс. В данном примере ресурс представляет собой класс, наследуемый от `dg.ConfigurableResource`. Он может иметь любое количество методов, используемых ассетами. В нашем ресурсе будет только один метод — `get_cities`.

```python
# src/dagster_testing/defs/assets/lesson_4.py
class StatePopulation(dg.ConfigurableResource):
    def get_cities(self, state: str) -> list[dict]:
        output = []
        try:
            response = requests.get(API_URL, params={"state": state})
            response.raise_for_status()

            for doc in response.json().get("cities"):
                output.append(
                    {
                        "city": doc.get("city_name"),
                        "population": doc.get("city_population"),
                    }
                )

            return output

        except requests.exceptions.RequestException:
            return output
```

Этот код практически не изменился по сравнению с ассетом `state_population_api`. Он подключается к API, получает JSON и возвращает разобранные результаты.

Поскольку теперь ресурс содержит всю логику подключения к API, можно написать новый ассет, вызывающий его метод:

```python
# src/dagster_testing/defs/assets/lesson_4.py
@dg.asset
def state_population_api_resource(
    state_population_resource: StatePopulation,
) -> list[dict]:
    return state_population_resource.get_cities("ny")
```

### Тестирование ресурсов

Наш ассет изменился. Теперь для его выполнения требуется инициализированный ресурс `StatePopulation`:

```python
assets.state_population_api_resource(assets.StatePopulation())
```

Но основная логика осталась неизменной. Что нужно изменить в тесте? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_4.py
@patch("requests.get")
def test_state_population_api_resource_mock(mock_get, example_response):
    mock_response = Mock()
    mock_response.json.return_value = example_response
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    result = lesson_4.state_population_api_resource(lesson_4.StatePopulation())

    assert len(result) == 2
    assert result[0] == {
        "city": "New York",
        "population": 8804190,
    }
    mock_get.assert_called_once_with(lesson_4.API_URL, params={"state": "ny"})

```

```bash
> pytest tests/test_lesson_4.py::test_state_population_api_resource_mock
...
tests/test_lesson_4.py .                                                          [100%]
```

{% /reading_section %}

## Тестирование материализации с ресурсами {% #3-materializing-resource-tests %}

{% reading_section mode="original" %}

При обсуждении модульных тестов мы показали, как выполнять один или несколько ассетов вместе с помощью `dg.materialize()`. Мы по-прежнему можем материализовать ассеты таким способом, используя mock-объекты.

```python
# /tests/test_lesson_4.py
@patch("requests.get")
def test_state_population_api_assets(mock_get, example_response, api_output):
    mock_response = Mock()
    mock_response.json.return_value = example_response
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    result = dg.materialize(
        assets=[
            lesson_4.state_population_api_resource,
            lesson_4.total_population_resource,
        ],
        resources={"state_population_resource": lesson_4.StatePopulation()},
    )
    assert result.success

    assert result.output_for_node("state_population_api_resource") == api_output
    assert result.output_for_node("total_population_resource") == 9082539

```

```bash
> pytest tests/test_lesson_4.py::test_state_population_api_assets
...
tests/test_lesson_4.py .                                                          [100%]
```

Здесь используются те же подмена и mock-объект, что и раньше. Единственное отличие: поскольку ассету необходим ресурс, его нужно инициализировать и передать в `dg.materialize()`.

### Тестирование с materialize и конфигурацией

При материализации можно одновременно использовать ресурсы и конфигурации. Немного изменим ассет `state_population_api_resource_config`, чтобы он принимал конфигурацию запуска.

```python
# src/dagster_testing/defs/assets/lesson_4.py
class StateConfig(dg.Config):
    name: str


@dg.asset
def state_population_api_resource_config(
    config: StateConfig, state_population_resource: StatePopulation
) -> list:
    return state_population_resource.get_cities(config.name)
```

Теперь его можно выполнять с именем любого штата.

Чтобы написать тест с этим новым ассетом, необходимо указать и ресурсы, и `run_config` в `dg.materialize()`.

```python
# tests/test_lesson_4.py
@patch("requests.get")
def test_state_population_api_assets_config(mock_get, example_response, api_output):
    mock_response = Mock()
    mock_response.json.return_value = example_response
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    result = dg.materialize(
        assets=[
            lesson_4.state_population_api_resource_config,
            lesson_4.total_population_resource_config,
        ],
        resources={"state_population_resource": lesson_4.StatePopulation()},
        run_config=dg.RunConfig(
            {"state_population_api_resource_config": lesson_4.StateConfig(name="ny")}
        ),
    )
    assert result.success

    assert result.output_for_node("state_population_api_resource_config") == api_output
    assert result.output_for_node("total_population_resource_config") == 9082539
```

```bash
> pytest tests/test_lesson_4.py::test_state_population_api_assets_config
...
tests/test_lesson_4.py .                                                          [100%]
```

Функция `dg.materialize()` очень гибкая при тестировании и позволяет выполнить почти всё, что доступно при запуске ассетов в интерфейсе Dagster.

{% /reading_section %}

{% reading_section mode="simple" %}

Если нужно проверить не только функцию, но и сборку Dagster run, вызови materialize с тестовыми ресурсами и проверь его результат.

**Примеры и практические шаги**

При обсуждении модульных тестов мы показали, как выполнять один или несколько ассетов вместе с помощью `dg.materialize()`. Мы по-прежнему можем материализовать ассеты таким способом, используя mock-объекты.

```python
# /tests/test_lesson_4.py
@patch("requests.get")
def test_state_population_api_assets(mock_get, example_response, api_output):
    mock_response = Mock()
    mock_response.json.return_value = example_response
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    result = dg.materialize(
        assets=[
            lesson_4.state_population_api_resource,
            lesson_4.total_population_resource,
        ],
        resources={"state_population_resource": lesson_4.StatePopulation()},
    )
    assert result.success

    assert result.output_for_node("state_population_api_resource") == api_output
    assert result.output_for_node("total_population_resource") == 9082539

```

```bash
> pytest tests/test_lesson_4.py::test_state_population_api_assets
...
tests/test_lesson_4.py .                                                          [100%]
```

Здесь используются те же подмена и mock-объект, что и раньше. Единственное отличие: поскольку ассету необходим ресурс, его нужно инициализировать и передать в `dg.materialize()`.

### Тестирование с materialize и конфигурацией

При материализации можно одновременно использовать ресурсы и конфигурации. Немного изменим ассет `state_population_api_resource_config`, чтобы он принимал конфигурацию запуска.

```python
# src/dagster_testing/defs/assets/lesson_4.py
class StateConfig(dg.Config):
    name: str


@dg.asset
def state_population_api_resource_config(
    config: StateConfig, state_population_resource: StatePopulation
) -> list:
    return state_population_resource.get_cities(config.name)
```

Теперь его можно выполнять с именем любого штата.

Чтобы написать тест с этим новым ассетом, необходимо указать и ресурсы, и `run_config` в `dg.materialize()`.

```python
# tests/test_lesson_4.py
@patch("requests.get")
def test_state_population_api_assets_config(mock_get, example_response, api_output):
    mock_response = Mock()
    mock_response.json.return_value = example_response
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    result = dg.materialize(
        assets=[
            lesson_4.state_population_api_resource_config,
            lesson_4.total_population_resource_config,
        ],
        resources={"state_population_resource": lesson_4.StatePopulation()},
        run_config=dg.RunConfig(
            {"state_population_api_resource_config": lesson_4.StateConfig(name="ny")}
        ),
    )
    assert result.success

    assert result.output_for_node("state_population_api_resource_config") == api_output
    assert result.output_for_node("total_population_resource_config") == 9082539
```

```bash
> pytest tests/test_lesson_4.py::test_state_population_api_assets_config
...
tests/test_lesson_4.py .                                                          [100%]
```

{% /reading_section %}

## Подмена ресурсов при тестировании {% #4-mocking-resources-for-testing %}

{% reading_section mode="original" %}

При совместном использовании mock-объектов и ресурсов иногда проще подменить сам ресурс, а не лежащую в его основе функцию. Можно вообще не подменять `requests.get`, а вместо этого имитировать ресурс `StatePopulation`.

Вспомним два вопроса, которые нужно учитывать при подмене сервиса:

1. Какой сервис нужно имитировать.
2. Как имитируемый сервис должен работать, чтобы удовлетворить требованиям теста.

Теперь нужно имитировать `StatePopulation`. Что касается необходимой функциональности, нам требуется подменить ответ метода `get_cities`. Значит, можно не заботиться о `requests`.

Сначала создадим ещё одну `pytest.fixture` с примером ответа `get_cities`.

```python
# tests/test_lesson_4.py
@pytest.fixture
def fake_city():
    return {
        "city": "Fakestown",
        "population": 42,
    }
```

Затем настроим mock-объект, задав возвращаемое значение.

```python
mocked_resource = Mock()
mocked_resource.get_cities.return_value = [fake_city]
```

Это всё, что нужно для написания нового теста ассета `state_population_api_resource`. Помни, что декоратор patch больше не требуется, поскольку `requests` не нужен. Как будет выглядеть тест? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_4.py
def test_state_population_api_mocked_resource(fake_city):
    mocked_resource = Mock()
    mocked_resource.get_cities.return_value = [fake_city]

    result = lesson_4.state_population_api_resource(mocked_resource)

    assert len(result) == 1
    assert result[0] == fake_city
```

## Материализация с подменёнными ресурсами

Подменённый ресурс можно также использовать в `dg.materialize()`, если нужно выполнить несколько ассетов в одном тесте:

```python
# tests/test_lesson_4.py
def test_state_population_api_assets_mocked_resource(fake_city):
    mocked_resource = Mock()
    mocked_resource.get_cities.return_value = [fake_city]

    result = dg.materialize(
        assets=[
            lesson_4.state_population_api_resource_config,
            lesson_4.total_population_resource_config,
        ],
        resources={"state_population_resource": mocked_resource},
        run_config=dg.RunConfig(
            {"state_population_api_resource_config": lesson_4.StateConfig(name="ny")}
        ),
    )
    assert result.success

    assert result.output_for_node("state_population_api_resource_config") == [fake_city]
    assert result.output_for_node("total_population_resource_config") == 42
```

```bash
> pytest tests/test_lesson_4.py::test_state_population_api_assets_mocked_resource
...
tests/test_lesson_4.py .                                                          [100%]
```

### Когда подменять ресурс

Возможно, ты задаёшься вопросом, когда следует подменять ресурс, а когда — используемые им функции. Как правило, функции внутри ресурса следует подменять, если тебя интересует тестирование реализации самого ресурса. Методы ресурса можно подменять, когда основная цель — тестирование функциональности ассетов.

Подмена самого ресурса также даёт больше контроля над ожидаемыми результатами конкретных функций. Это облегчает написание тестов для ассетов, использующих несколько ресурсов или ресурсы с состоянием.

Используй эту таблицу как краткую памятку:

| Подменяй функции, когда | Подменяй ресурсы, когда |
| ------------------- | ------------------- |
| Тестируешь реализацию ресурса | Тестируешь логику ассета |
| Нужно проверить параметры вызова | Тестируешь граф ассетов |
| Ресурс имеет простой интерфейс | Ресурс имеет несколько методов |
| Тестируешь обработку ошибок | Тестируешь успешный сценарий |

На практике подмена ресурсов часто оказывается более чистым подходом для тестирования ассетов, поскольку тест сосредоточен на том, что делает ассет, а не на внутренней реализации ресурса.

{% /reading_section %}

{% reading_section mode="simple" %}

Подменяем ресурс на объект, который возвращает заранее заданные данные. Так проверяем успешный путь и ошибки независимо от доступности сервиса.

**Примеры и практические шаги**

Вспомним два вопроса, которые нужно учитывать при подмене сервиса:

1. Какой сервис нужно имитировать.
2. Как имитируемый сервис должен работать, чтобы удовлетворить требованиям теста.

Теперь нужно имитировать `StatePopulation`. Что касается необходимой функциональности, нам требуется подменить ответ метода `get_cities`. Значит, можно не заботиться о `requests`.

Сначала создадим ещё одну `pytest.fixture` с примером ответа `get_cities`.

```python
# tests/test_lesson_4.py
@pytest.fixture
def fake_city():
    return {
        "city": "Fakestown",
        "population": 42,
    }
```

Затем настроим mock-объект, задав возвращаемое значение.

```python
mocked_resource = Mock()
mocked_resource.get_cities.return_value = [fake_city]
```

Это всё, что нужно для написания нового теста ассета `state_population_api_resource`. Помни, что декоратор patch больше не требуется, поскольку `requests` не нужен. Как будет выглядеть тест? Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_4.py
def test_state_population_api_mocked_resource(fake_city):
    mocked_resource = Mock()
    mocked_resource.get_cities.return_value = [fake_city]

    result = lesson_4.state_population_api_resource(mocked_resource)

    assert len(result) == 1
    assert result[0] == fake_city
```

## Материализация с подменёнными ресурсами

Подменённый ресурс можно также использовать в `dg.materialize()`, если нужно выполнить несколько ассетов в одном тесте:

```python
# tests/test_lesson_4.py
def test_state_population_api_assets_mocked_resource(fake_city):
    mocked_resource = Mock()
    mocked_resource.get_cities.return_value = [fake_city]

    result = dg.materialize(
        assets=[
            lesson_4.state_population_api_resource_config,
            lesson_4.total_population_resource_config,
        ],
        resources={"state_population_resource": mocked_resource},
        run_config=dg.RunConfig(
            {"state_population_api_resource_config": lesson_4.StateConfig(name="ny")}
        ),
    )
    assert result.success

    assert result.output_for_node("state_population_api_resource_config") == [fake_city]
    assert result.output_for_node("total_population_resource_config") == 42
```

```bash
> pytest tests/test_lesson_4.py::test_state_population_api_assets_mocked_resource
...
tests/test_lesson_4.py .                                                          [100%]
```

### Когда подменять ресурс

Используй эту таблицу как краткую памятку:

| Подменяй функции, когда | Подменяй ресурсы, когда |
| ------------------- | ------------------- |
| Тестируешь реализацию ресурса | Тестируешь логику ассета |
| Нужно проверить параметры вызова | Тестируешь граф ассетов |
| Ресурс имеет простой интерфейс | Ресурс имеет несколько методов |
| Тестируешь обработку ошибок | Тестируешь успешный сценарий |

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
