---
title: "Урок 5: Интеграционное тестирование"
module: dagster_testing
lesson: "5"
readingMode: true
---

# Урок 5: Интеграционное тестирование

[К оглавлению курса](/dagster-testing)

## Содержание

- [Обзор](#0-overview)
- [Ограничения mock-объектов](#1-the-limits-of-mocks)
- [Интеграционные тесты](#2-integration-tests)
- [Ресурсы для интеграционных тестов](#3-integration-resources)
- [Настройка интеграционных тестов](#4-configuring-integration-tests)
- [Фикстуры интеграционных тестов](#5-integration-fixtures)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

К этому моменту ты уже должен уверенно писать модульные тесты для ассетов, даже если они зависят от внешних систем.

Однако, хотя полезно понимать поведение тестов при заранее заданных результатах, нужны и тесты, способные подключаться к другим системам. Они требуют дополнительной настройки и обычно запускаются реже модульных тестов, но добавляют ещё один важный уровень тестирования приложений обработки данных.

{% /reading_section %}

{% reading_section mode="simple" %}

Заглушки не гарантируют, что настоящий сервис ведёт себя так же. Теперь проверим реальные взаимодействия между компонентами.

{% /reading_section %}

## Ограничения mock-объектов {% #1-the-limits-of-mocks %}

{% reading_section mode="original" %}

Подмена зависимостей помогает убедиться, что код работает ожидаемым образом. Но в инженерии данных необходимо также проверить, что код способен взаимодействовать с системами в рабочем окружении.

В этом уроке снова обновим наши ассеты: теперь будем получать данные о населении городов из базы данных. Всё это можно реализовать с помощью mock-объектов, но желательно, чтобы хотя бы часть тестов использовала реальное подключение к базе.

Использование настоящей базы позволяет выявить больше проблем до отправки кода в production, поскольку условия выполнения становятся ближе к реальным.

Кроме того, настоящая база помогает обнаружить проблемы, имитация которых с помощью mock-объектов потребовала бы значительных усилий. Например, анализатор SQL выявит синтаксические ошибки в запросах к базе. Mock-объект может не обнаружить следующую ошибку:

```sql
SELECT
   city_name,
   population
FROM data.city_population
WHERE state_name = "NY"; -- Incorrect quotation marks
```

Здесь можно воспользоваться интеграционными тестами, чтобы убедиться, что всё работает как ожидается.

### Интеграционное тестирование

Интеграционные тесты проверяют совместную работу различных компонентов системы. Они помогают выявлять проблемы в потоках данных, обмене информацией и взаимодействии объединённых частей приложения.

Обычно интеграционные тесты не выполняются непосредственно на production-системах. Вместо этого используется эквивалентное тестовое окружение.

Интеграционное тестирование может быть сложным. Однако Dagster проектировался с учётом такого рабочего процесса. Ты увидишь, насколько легко подменять различные зависимости для тестирования без изменения основной логики кода.

{% /reading_section %}

{% reading_section mode="simple" %}

Mock может вернуть правильный ответ даже когда настоящий SQL или HTTP-запрос ошибочен. Поэтому нужны тесты с реальными зависимостями.

**Примеры и практические шаги**

Кроме того, настоящая база помогает обнаружить проблемы, имитация которых с помощью mock-объектов потребовала бы значительных усилий. Например, анализатор SQL выявит синтаксические ошибки в запросах к базе. Mock-объект может не обнаружить следующую ошибку:

```sql
SELECT
   city_name,
   population
FROM data.city_population
WHERE state_name = "NY"; -- Incorrect quotation marks
```

Здесь можно воспользоваться интеграционными тестами, чтобы убедиться, что всё работает как ожидается.

{% /reading_section %}

## Интеграционные тесты {% #2-integration-tests %}

{% reading_section mode="original" %}

Начнём с определения нового ассета, аналогичного `state_population_file`, который получает данные о населении городов из базы данных.

Предположим, что в нашем рабочем хранилище данных существует таблица `data.city_population`, содержащая все города всех штатов. Таблица имеет следующую схему.

| Имя | Тип | Описание |
| --- | --- | --- |
| state_name | VARCHAR(100) | Название штата |
| city_name | VARCHAR(100) | Название города |
| population | INT | Население города |

В коде ассета явно укажем поиск городов штата Нью-Йорк и будем возвращать результаты запроса к Snowflake с помощью ресурса.

```python
@dg.asset
def state_population_database(database: SnowflakeResource) -> list[tuple]:
    query = """
        SELECT
            city_name,
            population
        FROM data.city_population
        WHERE state_name = 'NY';
    """
    with database.get_connection() as conn:
        cur = conn.cursor()
        cur.execute(query)
        return cur.fetchall()
```

При запуске этого ассета необходимо передать ресурс Snowflake. Подключение к Snowflake определяется переменными окружения при инициализации ресурса и задаётся в Definitions для ресурсов.

```python
@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "database": snowflake_resource,
        },
    )
```

Это хороший способ структурирования кода. Мы отделяем код приложения от конфигурации в соответствии с методологией [Twelve-Factor](https://12factor.net/).

Это означает, что можно написать интеграционный тест, использующий Snowflake, но с другой конфигурацией для подключения к другой базе данных. Например, в нашей учётной записи Snowflake может существовать отдельная staging-база.

```python
def test_snowflake_staging():
    snowflake_staging_resource = SnowflakeResource(
        account=dg.EnvVar("SNOWFLAKE_ACCOUNT"),
        user=dg.EnvVar("SNOWFLAKE_USERNAME"),
        password=dg.EnvVar("SNOWFLAKE_PASSWORD"),
        database="STAGING",
        warehouse="STAGING_WAREHOUSE",
    )

    lesson_5.state_population_database(snowflake_staging_resource)
```

Это интеграционный тест: мы выполняем ассет и проверяем, что он работает с настоящим подключением к Snowflake. Это хороший шаг, но такой подход не всегда подходит для тестирования.

У подобных интеграционных тестов есть несколько недостатков. Поскольку Snowflake использует оплату по потреблению, каждый запуск теста будет стоить денег. Кроме того, при запросах к облачной OLAP-системе нет гарантий относительно времени выполнения теста: он может занять одну-две секунды или целую минуту в зависимости от выделенных вычислительных ресурсов. Наконец, предполагается наличие эквивалентного staging-окружения в Snowflake. Возможно, у нас нет staging-базы с подходящими для тестирования данными.

Один из способов избежать этих проблем — поддерживать отдельное окружение специально для интеграционных тестов. Тогда потребуется подставить это подключение в наш ассет. Именно здесь Dagster помогает реализовывать интересные сценарии интеграционного тестирования.

{% /reading_section %}

{% reading_section mode="simple" %}

Интеграционный тест проверяет несколько частей вместе. Например, записываем данные в тестовую базу и читаем их обратно через настоящий ресурс.

**Примеры и практические шаги**

Предположим, что в нашем рабочем хранилище данных существует таблица `data.city_population`, содержащая все города всех штатов. Таблица имеет следующую схему.

| Имя | Тип | Описание |
| --- | --- | --- |
| state_name | VARCHAR(100) | Название штата |
| city_name | VARCHAR(100) | Название города |
| population | INT | Население города |

В коде ассета явно укажем поиск городов штата Нью-Йорк и будем возвращать результаты запроса к Snowflake с помощью ресурса.

```python
@dg.asset
def state_population_database(database: SnowflakeResource) -> list[tuple]:
    query = """
        SELECT
            city_name,
            population
        FROM data.city_population
        WHERE state_name = 'NY';
    """
    with database.get_connection() as conn:
        cur = conn.cursor()
        cur.execute(query)
        return cur.fetchall()
```

При запуске этого ассета необходимо передать ресурс Snowflake. Подключение к Snowflake определяется переменными окружения при инициализации ресурса и задаётся в Definitions для ресурсов.

```python
@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "database": snowflake_resource,
        },
    )
```

Это хороший способ структурирования кода. Мы отделяем код приложения от конфигурации в соответствии с методологией [Twelve-Factor](https://12factor.net/).

Это означает, что можно написать интеграционный тест, использующий Snowflake, но с другой конфигурацией для подключения к другой базе данных. Например, в нашей учётной записи Snowflake может существовать отдельная staging-база.

```python
def test_snowflake_staging():
    snowflake_staging_resource = SnowflakeResource(
        account=dg.EnvVar("SNOWFLAKE_ACCOUNT"),
        user=dg.EnvVar("SNOWFLAKE_USERNAME"),
        password=dg.EnvVar("SNOWFLAKE_PASSWORD"),
        database="STAGING",
        warehouse="STAGING_WAREHOUSE",
    )

    lesson_5.state_population_database(snowflake_staging_resource)
```

Это интеграционный тест: мы выполняем ассет и проверяем, что он работает с настоящим подключением к Snowflake. Это хороший шаг, но такой подход не всегда подходит для тестирования.

{% /reading_section %}

## Ресурсы для интеграционных тестов {% #3-integration-resources %}

{% reading_section mode="original" %}

Рассмотрим ассет `state_population_database`. Мы хотим убедиться, что он способен выполнить запрос и вернуть результат, но не обязательно должны использовать конкретную базу данных. Вместо требования, чтобы ресурс `database` был именно Snowflake, можно изменить аннотацию, позволяя принимать произвольный ресурс:

```python
# src/dagster_testing/defs/assets/lesson_5.py
@dg.asset
def state_population_database(database: dg.ConfigurableResource) -> list[tuple]:
    query = """
        SELECT
            city_name,
            population
        FROM data.city_population
        WHERE state_name = 'NY';
    """
    with database.get_connection() as conn:
        cur = conn.cursor()
        cur.execute(query)
        return cur.fetchall()
```

Теперь для выполнения ассета достаточно предоставить ресурс с контекстным менеджером `get_connection` и методами `cursor` и `execute`. С точки зрения Dagster это может быть любой объект, даже не обязательно база данных, если он удовлетворяет этим требованиям.

Для наших целей создадим ресурс с похожей функциональностью, но использующий другую базу данных. Возьмём Postgres, который, в отличие от Snowflake, имеет открытый исходный код и может бесплатно запускаться локально.

Ещё одно преимущество Postgres — его клиент Python во многом похож на клиент Snowflake. Вот ресурс, позволяющий выполнять запросы в Postgres. Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_5.py
class PostgresResource(dg.ConfigurableResource):
    user: str
    password: str
    host: str
    database: str

    def _connection(self):
        return psycopg2.connect(
            user=self.user,
            password=self.password,
            host=self.host,
            database=self.database,
        )

    @contextmanager
    def get_connection(self):
        yield self._connection()
```

Этот ресурс предоставляет всё необходимое и может использоваться вместо ресурса Snowflake при интеграционном тестировании, чтобы проверить работу ассета с подключением к базе данных.

{% callout %}

> 💡 **Синтаксис SQL:** при использовании другой базы данных для интеграционного тестирования нужно учитывать различия синтаксиса SQL. Snowflake и Postgres поддерживают большую часть общего [стандартного SQL](https://docs.snowflake.com/en/guides-overview-queries), но Snowflake также содержит синтаксические конструкции и функции, отсутствующие в Postgres.

> {% /callout %}

### Аналогичные ресурсы

Мы определили собственный ресурс Postgres вместо Snowflake, но есть и другие варианты. Один из популярных инструментов — DuckDB, локальная OLAP-база данных. Она может стать хорошей заменой хранилищу данных вроде Snowflake. Однако следует учитывать различия между Python-клиентами Snowflake и DuckDB. Например, такой код:

```python
@dg.asset
def truncate_table(database: dg.ConfigurableResource) -> None:
    query = "TRUNCATE TABLE data.city_population"
    with database.get_connection() as conn:
        conn.execute(query)
```

Не будет работать со Snowflake, поскольку Snowflake требует `cursor`, а DuckDB — нет. Код должен подходить для обоих ресурсов:

```python
@dg.asset
def truncate_table(database: dg.ConfigurableResource) -> None:
    query = "TRUNCATE TABLE data.city_population"
    with database.get_connection() as conn:
        cur = conn.cursor() # Cursor is required
        cur.execute(query)
```

Ресурс DuckDB может лучше соответствовать твоим задачам, но для демонстрации мы используем собственный ресурс Postgres.

{% /reading_section %}

{% reading_section mode="simple" %}

Используй отдельные подключения и хранилища для тестов. Тест не должен изменять production-данные или зависеть от их содержимого.

**Примеры и практические шаги**

Рассмотрим ассет `state_population_database`. Мы хотим убедиться, что он способен выполнить запрос и вернуть результат, но не обязательно должны использовать конкретную базу данных. Вместо требования, чтобы ресурс `database` был именно Snowflake, можно изменить аннотацию, позволяя принимать произвольный ресурс:

```python
# src/dagster_testing/defs/assets/lesson_5.py
@dg.asset
def state_population_database(database: dg.ConfigurableResource) -> list[tuple]:
    query = """
        SELECT
            city_name,
            population
        FROM data.city_population
        WHERE state_name = 'NY';
    """
    with database.get_connection() as conn:
        cur = conn.cursor()
        cur.execute(query)
        return cur.fetchall()
```

Теперь для выполнения ассета достаточно предоставить ресурс с контекстным менеджером `get_connection` и методами `cursor` и `execute`. С точки зрения Dagster это может быть любой объект, даже не обязательно база данных, если он удовлетворяет этим требованиям.

Ещё одно преимущество Postgres — его клиент Python во многом похож на клиент Snowflake. Вот ресурс, позволяющий выполнять запросы в Postgres. Нажми **View answer**, чтобы посмотреть ответ.

```python {% obfuscated="true" %}
# tests/test_lesson_5.py
class PostgresResource(dg.ConfigurableResource):
    user: str
    password: str
    host: str
    database: str

    def _connection(self):
        return psycopg2.connect(
            user=self.user,
            password=self.password,
            host=self.host,
            database=self.database,
        )

    @contextmanager
    def get_connection(self):
        yield self._connection()
```

Этот ресурс предоставляет всё необходимое и может использоваться вместо ресурса Snowflake при интеграционном тестировании, чтобы проверить работу ассета с подключением к базе данных.

{% callout %}

> 💡 **Синтаксис SQL:** при использовании другой базы данных для интеграционного тестирования нужно учитывать различия синтаксиса SQL. Snowflake и Postgres поддерживают большую часть общего [стандартного SQL](https://docs.snowflake.com/en/guides-overview-queries), но Snowflake также содержит синтаксические конструкции и функции, отсутствующие в Postgres.

> {% /callout %}

### Аналогичные ресурсы

Мы определили собственный ресурс Postgres вместо Snowflake, но есть и другие варианты. Один из популярных инструментов — DuckDB, локальная OLAP-база данных. Она может стать хорошей заменой хранилищу данных вроде Snowflake. Однако следует учитывать различия между Python-клиентами Snowflake и DuckDB. Например, такой код:

```python
@dg.asset
def truncate_table(database: dg.ConfigurableResource) -> None:
    query = "TRUNCATE TABLE data.city_population"
    with database.get_connection() as conn:
        conn.execute(query)
```

Не будет работать со Snowflake, поскольку Snowflake требует `cursor`, а DuckDB — нет. Код должен подходить для обоих ресурсов:

```python
@dg.asset
def truncate_table(database: dg.ConfigurableResource) -> None:
    query = "TRUNCATE TABLE data.city_population"
    with database.get_connection() as conn:
        cur = conn.cursor() # Cursor is required
        cur.execute(query)
```

Ресурс DuckDB может лучше соответствовать твоим задачам, но для демонстрации мы используем собственный ресурс Postgres.

{% /reading_section %}

## Настройка интеграционных тестов {% #4-configuring-integration-tests %}

{% reading_section mode="original" %}

Как уже упоминалось, Postgres — база данных с открытым исходным кодом и общедоступным дистрибутивом. В том числе существует образ [Docker](https://www.docker.com/), который можно использовать для тестирования.

Docker — платформа с открытым исходным кодом, позволяющая разработчикам запускать приложения в легковесных переносимых контейнерах. Это удобный способ запускать временные экземпляры сервисов, необходимых для тестов.

### Конфигурация Docker

{% callout %}

> 💡 **Docker:** мы не будем подробно изучать Docker. Главное — понять, как он помогает создавать более сложные интеграционные тесты.

> {% /callout %}

Для настройки Docker сначала определим, что нам необходимо:

1. Сервис с работающим Postgres.
2. Таблица `data.city_population`, заполненная тестовыми записями для запросов.

Начнём с создания файла `docker-compose.yml`. Он определяет все сервисы Docker, необходимые для интеграционного теста. В данном случае это только база Postgres:

```yaml
---

services:
  postgresql:
    build:
      context: ./postgres
    container_name: postgresql
    environment:
      POSTGRES_DB: "test_db"
      POSTGRES_USER: "test_user"
      POSTGRES_PASSWORD: "test_pass"
    ports:
      - "5432:5432"
```

Если ты знаком с Docker, то заметишь, что мы указываем каталог контекста сборки, а не готовый образ. Этот каталог содержит Dockerfile с образом Postgres и файлом инициализации.

```yaml
FROM postgres:17-alpine

COPY postgres_bootstrap.sql /docker-entrypoint-initdb.d/
```

Такая сборка использует образ `postgres:17-alpine` и копирует файл `postgres_bootstrap.sql`, который будет выполнен при первоначальной инициализации базы. SQL-файл создаёт схему, таблицу и добавляет несколько тестовых записей.

```sql
CREATE SCHEMA data;

CREATE TABLE data.city_population (
    state_name VARCHAR(100),
    city_name VARCHAR(100),
    population INT
);

INSERT INTO data.city_population VALUES
('NY', 'New York', 8804190),
('NY', 'Buffalo', 278349),
('CA', 'Los Angeles', 3898747);
```

### Запуск Docker

Это вся необходимая конфигурация Docker. Теперь можно запустить базу Postgres через CLI Docker:

```bash 
> docker compose -f tests/docker-compose.yaml up -d
[+] Running 2/2
 ✔ Network tests_default  Created                                                   0.0s
 ✔ Container postgresql                   Started                                                   0.2s
```

Флаг `-d` запускает сервис в фоновом режиме. При первом запуске может понадобиться больше времени, поскольку необходимо загрузить образ Postgres и инициализировать базу. Последующие запуски будут быстрее.

Если нужно остановить сервис Docker, выполни:

```bash
docker compose -f tests/docker-compose.yaml down
```

### Запуск тестов с Docker

Когда Postgres запущен в Docker, можно определить тест, инициализирующий ресурс `PostgresResource`.

```python
# tests/test_lesson_5.py
def test_state_population_database():
    postgres_resource = PostgresResource(
        host="localhost",
        user="test_user",
        password="test_pass",
        database="test_db",
    )

    result = lesson_5.state_population_database(postgres_resource)
    assert result == [
        ("New York", 8804190),
        ("Buffalo", 278349),
    ]
```

Можно увидеть, как все части тестового кода работают вместе.

![Тест с Docker](/images/dagster-testing/lesson-5/docker-test.png)

1. `postgres_resource` инициализируется с параметрами подключения сервиса Docker Compose.
2. База Postgres возвращает данные, заданные в SQL-скрипте.

Убедимся, что всё работает, с помощью pytest.

```bash
> pytest tests/test_lesson_5.py::test_state_population_database
...
tests/test_lesson_5.py .                                                          [100%]
```

### Тестирование с materialize

Как и при тестировании с ресурсами, можно использовать `dg.materialize()` в интеграционных тестах для проверки нескольких ассетов.

```python
# tests/test_lesson_5.py
@pytest.mark.integration
def test_assets(docker_compose, postgres_resource, query_output_ny):  # noqa: F811
    result = dg.materialize(
        assets=[
            lesson_5.state_population_database,
            lesson_5.total_population_database,
        ],
        resources={"database": postgres_resource},
    )
    assert result.success

    assert result.output_for_node("state_population_database") == query_output_ny
    assert result.output_for_node("total_population_database") == 9082539
```

{% /reading_section %}

{% reading_section mode="simple" %}

Раздели быстрые модульные и более тяжёлые интеграционные тесты. Настрой окружение, чтобы запускать нужную группу предсказуемо.

**Примеры и практические шаги**

Как уже упоминалось, Postgres — база данных с открытым исходным кодом и общедоступным дистрибутивом. В том числе существует образ [Docker](https://www.docker.com/), который можно использовать для тестирования.

### Конфигурация Docker

{% callout %}

> 💡 **Docker:** мы не будем подробно изучать Docker. Главное — понять, как он помогает создавать более сложные интеграционные тесты.

> {% /callout %}

Для настройки Docker сначала определим, что нам необходимо:

1. Сервис с работающим Postgres.
2. Таблица `data.city_population`, заполненная тестовыми записями для запросов.

Начнём с создания файла `docker-compose.yml`. Он определяет все сервисы Docker, необходимые для интеграционного теста. В данном случае это только база Postgres:

```yaml
---

services:
  postgresql:
    build:
      context: ./postgres
    container_name: postgresql
    environment:
      POSTGRES_DB: "test_db"
      POSTGRES_USER: "test_user"
      POSTGRES_PASSWORD: "test_pass"
    ports:
      - "5432:5432"
```

Если ты знаком с Docker, то заметишь, что мы указываем каталог контекста сборки, а не готовый образ. Этот каталог содержит Dockerfile с образом Postgres и файлом инициализации.

```yaml
FROM postgres:17-alpine

COPY postgres_bootstrap.sql /docker-entrypoint-initdb.d/
```

Такая сборка использует образ `postgres:17-alpine` и копирует файл `postgres_bootstrap.sql`, который будет выполнен при первоначальной инициализации базы. SQL-файл создаёт схему, таблицу и добавляет несколько тестовых записей.

```sql
CREATE SCHEMA data;

CREATE TABLE data.city_population (
    state_name VARCHAR(100),
    city_name VARCHAR(100),
    population INT
);

INSERT INTO data.city_population VALUES
('NY', 'New York', 8804190),
('NY', 'Buffalo', 278349),
('CA', 'Los Angeles', 3898747);
```

### Запуск Docker

Это вся необходимая конфигурация Docker. Теперь можно запустить базу Postgres через CLI Docker:

```bash 
> docker compose -f tests/docker-compose.yaml up -d
[+] Running 2/2
 ✔ Network tests_default  Created                                                   0.0s
 ✔ Container postgresql                   Started                                                   0.2s
```

Флаг `-d` запускает сервис в фоновом режиме. При первом запуске может понадобиться больше времени, поскольку необходимо загрузить образ Postgres и инициализировать базу. Последующие запуски будут быстрее.

Если нужно остановить сервис Docker, выполни:

```bash
docker compose -f tests/docker-compose.yaml down
```

### Запуск тестов с Docker

Когда Postgres запущен в Docker, можно определить тест, инициализирующий ресурс `PostgresResource`.

```python
# tests/test_lesson_5.py
def test_state_population_database():
    postgres_resource = PostgresResource(
        host="localhost",
        user="test_user",
        password="test_pass",
        database="test_db",
    )

    result = lesson_5.state_population_database(postgres_resource)
    assert result == [
        ("New York", 8804190),
        ("Buffalo", 278349),
    ]
```

Можно увидеть, как все части тестового кода работают вместе.

![Тест с Docker](/images/dagster-testing/lesson-5/docker-test.png)

1. `postgres_resource` инициализируется с параметрами подключения сервиса Docker Compose.
2. База Postgres возвращает данные, заданные в SQL-скрипте.

Убедимся, что всё работает, с помощью pytest.

```bash
> pytest tests/test_lesson_5.py::test_state_population_database
...
tests/test_lesson_5.py .                                                          [100%]
```

### Тестирование с materialize

Как и при тестировании с ресурсами, можно использовать `dg.materialize()` в интеграционных тестах для проверки нескольких ассетов.

```python
# tests/test_lesson_5.py
@pytest.mark.integration
def test_assets(docker_compose, postgres_resource, query_output_ny):  # noqa: F811
    result = dg.materialize(
        assets=[
            lesson_5.state_population_database,
            lesson_5.total_population_database,
        ],
        resources={"database": postgres_resource},
    )
    assert result.success

    assert result.output_for_node("state_population_database") == query_output_ny
    assert result.output_for_node("total_population_database") == 9082539
```

{% /reading_section %}

## Фикстуры интеграционных тестов {% #5-integration-fixtures %}

{% reading_section mode="original" %}

Поскольку для интеграционного теста Postgres всегда требуется Docker, можно создать фикстуру pytest, управляющую Docker. Возьмём использованные ранее команды CLI и обернём их в фикстуру.

```python
# tests/fixtures.py
@pytest.fixture(scope="session", autouse=True)
def docker_compose():
    file_path = Path(__file__).absolute().parent / "docker-compose.yaml"

    # Tear down any existing containers and volumes to ensure clean state
    subprocess.run(
        ["docker", "compose", "-f", file_path, "down", "-v"],
        capture_output=True,
    )

    # Start Docker Compose
    subprocess.run(
        ["docker", "compose", "-f", file_path, "up", "--build", "-d"],
        check=True,
        capture_output=True,
    )

    # Wait for PostgreSQL to be ready to accept connections
    max_retries = 10
    for i in range(max_retries):
        result = subprocess.run(
            ["docker", "exec", "postgresql", "pg_isready"],
            capture_output=True,
        )
        if result.returncode == 0:
            break
        time.sleep(2)

    # Wait for the initialization scripts to complete (schema and table creation)
    for i in range(max_retries):
        result = subprocess.run(
            [
                "docker",
                "exec",
                "postgresql",
                "psql",
                "-U",
                "test_user",
                "-d",
                "test_db",
                "-c",
                "SELECT 1 FROM data.city_population LIMIT 1;",
            ],
            capture_output=True,
        )
        if result.returncode == 0:
            break
        time.sleep(2)

    yield

    # Tear down Docker Compose and remove volumes
    subprocess.run(["docker", "compose", "-f", file_path, "down", "-v"], check=True)
```

Приведённый код:

1. Получает путь к файлу `docker-compose.yaml` относительно теста (он находится в том же каталоге).
2. Запускает сервис Docker с помощью команды `docker compose`.
3. Ожидает готовности сервиса, проверяя доступность базы с помощью `pg_isready`.
4. Передаёт управление тесту для его выполнения.
5. Останавливает сервис Docker после завершения тестирования.

Теперь эту фикстуру можно передать в параметры интеграционного теста, связав тест с необходимыми ему сервисами:

```python
# tests/test_lesson_5.py
def test_state_population_database(docker_compose):  # noqa: F811
    postgres_resource = PostgresResource(
        host="localhost",
        user="test_user",
        password="test_pass",
        database="test_db",
    )

    result = lesson_5.state_population_database(postgres_resource)
    assert result == [
        ("New York", 8804190),
        ("Buffalo", 278349),
    ]
```

```bash
> pytest tests/test_lesson_5.py::test_state_population_database
...
tests/test_lesson_5.py .                                                          [100%]
```

Поскольку область действия фикстуры pytest — сессия, она остаётся активной на протяжении выполнения всех использующих её тестов. Это полезно, поскольку интеграционные тесты выполняются дольше модульных. Большая часть времени уходит на запуск необходимых сервисов, а сами тесты выполняются относительно быстро.

Область действия на уровне сессии позволяет не запускать и не останавливать сервисы заново для каждого теста.

{% /reading_section %}

{% reading_section mode="simple" %}

Фикстура pytest создаёт ресурсы перед тестом и убирает их после. Благодаря этому тесты получают одинаковое начальное состояние.

**Примеры и практические шаги**

Поскольку для интеграционного теста Postgres всегда требуется Docker, можно создать фикстуру pytest, управляющую Docker. Возьмём использованные ранее команды CLI и обернём их в фикстуру.

```python
# tests/fixtures.py
@pytest.fixture(scope="session", autouse=True)
def docker_compose():
    file_path = Path(__file__).absolute().parent / "docker-compose.yaml"

    # Tear down any existing containers and volumes to ensure clean state
    subprocess.run(
        ["docker", "compose", "-f", file_path, "down", "-v"],
        capture_output=True,
    )

    # Start Docker Compose
    subprocess.run(
        ["docker", "compose", "-f", file_path, "up", "--build", "-d"],
        check=True,
        capture_output=True,
    )

    # Wait for PostgreSQL to be ready to accept connections
    max_retries = 10
    for i in range(max_retries):
        result = subprocess.run(
            ["docker", "exec", "postgresql", "pg_isready"],
            capture_output=True,
        )
        if result.returncode == 0:
            break
        time.sleep(2)

    # Wait for the initialization scripts to complete (schema and table creation)
    for i in range(max_retries):
        result = subprocess.run(
            [
                "docker",
                "exec",
                "postgresql",
                "psql",
                "-U",
                "test_user",
                "-d",
                "test_db",
                "-c",
                "SELECT 1 FROM data.city_population LIMIT 1;",
            ],
            capture_output=True,
        )
        if result.returncode == 0:
            break
        time.sleep(2)

    yield

    # Tear down Docker Compose and remove volumes
    subprocess.run(["docker", "compose", "-f", file_path, "down", "-v"], check=True)
```

Приведённый код:

1. Получает путь к файлу `docker-compose.yaml` относительно теста (он находится в том же каталоге).
2. Запускает сервис Docker с помощью команды `docker compose`.
3. Ожидает готовности сервиса, проверяя доступность базы с помощью `pg_isready`.
4. Передаёт управление тесту для его выполнения.
5. Останавливает сервис Docker после завершения тестирования.

Теперь эту фикстуру можно передать в параметры интеграционного теста, связав тест с необходимыми ему сервисами:

```python
# tests/test_lesson_5.py
def test_state_population_database(docker_compose):  # noqa: F811
    postgres_resource = PostgresResource(
        host="localhost",
        user="test_user",
        password="test_pass",
        database="test_db",
    )

    result = lesson_5.state_population_database(postgres_resource)
    assert result == [
        ("New York", 8804190),
        ("Buffalo", 278349),
    ]
```

```bash
> pytest tests/test_lesson_5.py::test_state_population_database
...
tests/test_lesson_5.py .                                                          [100%]
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
