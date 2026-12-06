---
title: 'Урок 9: Настройка создания ассета'
module: 'dagster_essentials'
lesson: '9'
readingMode: true
---

# Настройка создания ассета

{% reading_section mode="original" %}

Настройка создания ассетов не является особенностью сенсоров. Однако при материализации ассетов может потребоваться настраивать часть логики в зависимости от способа запуска. Например, можно персонализировать письмо, обращаясь к читателю по имени, и отправить его на его адрес.

В данном случае необходимо настраивать материализацию ассета в зависимости от района города и диапазона дат, указанных в запросе.

Такие настройки чаще всего задаются на уровне запуска и могут передаваться из расписаний и сенсоров. Кроме того, при ручном запуске их можно настраивать через интерфейс Dagster.

Напишем новую конфигурацию, которую сможем использовать для настройки материализации ассета.

1. Используй `dg` для создания каркаса файла нового ассета:

   ```bash
   dg scaffold defs dagster.asset assets/requests.py
   ```

2. Добавь следующий импорт в начало файла (`defs/assets/requests.py`):

   ```python
   import dagster as dg
   ```

3. Определи новый подкласс конфигурации `AdhocRequestsConfig` со следующими атрибутами типа `str`:
   - `filename`: имя JSON-файла запроса.
   - `borough`: анализируемый район Нью-Йорка. Значение должно быть одним из следующих: `Manhattan`, `Brooklyn`, `Queens`, `Bronx` или `Staten Island`.
   - `start_date`: начало диапазона дат запроса в формате `YYYY-MM-DD`.
   - `end_date`: конец диапазона дат запроса в формате `YYYY-MM-DD`.

Файл `requests.py` должен выглядеть примерно так:

```python
# src/dagster_essentials/defs/assets/requests.py
import dagster as dg

class AdhocRequestConfig(dg.Config):
    filename: str
    borough: str
    start_date: str
    end_date: str
```
   При создании пользовательских конфигураций в качестве базового класса используется `Config`.

{% /reading_section %}

{% reading_section mode="simple" %}

До сих пор мы часто задавали параметры прямо в коде. Но пользователь может запросить отчёт за январь по Staten Island, а завтра — за март по Brooklyn. Создадим конфигурацию запуска. Сгенерируй defs/assets/requests.py, импортируй dagster as dg и опиши класс AdhocRequestConfig, наследующий dg.Config.

В нём четыре строковых поля: filename, borough (Manhattan, Brooklyn, Queens, Bronx или Staten Island), start_date и end_date в формате YYYY-MM-DD. Это схема входных параметров; она не скачивает и не анализирует данные.

**Практические материалы**

```bash
dg scaffold defs dagster.asset assets/requests.py
```

```python
import dagster as dg
```

```python
# src/dagster_essentials/defs/assets/requests.py
import dagster as dg

class AdhocRequestConfig(dg.Config):
    filename: str
    borough: str
    start_date: str
    end_date: str
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
