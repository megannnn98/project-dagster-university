---
title: "Урок 5: Что такое объект Definitions?"
module: 'dagster_essentials'
lesson: '5'
readingMode: true
---

# Что такое объект Definitions?

{% reading_section mode="original" %}

Когда ты определяешь ассет, ресурс или расписание в своём развёртывании Dagster, этот объект должен входить в состав объекта `Definitions` того code location, в котором ты работаешь. Каждый code location может иметь только один объект Definitions. Этот объект соответствует одному code location. С помощью code locations пользователи изолируют несколько проектов Dagster друг от друга, не создавая отдельных развёртываний. Подробнее о code locations поговорим чуть позже в этом уроке.

Вернёмся к примеру с печеньем. Наши ассеты — сухие и жидкие ингредиенты, тесто для печенья, тесто с кусочками шоколада и, наконец, само печенье с кусочками шоколада — можно считать **Definitions** (в данном случае для приготовления печенья):

![Ассеты приготовления печенья, например сухие и жидкие ингредиенты, можно уподобить Definitions Dagster](/images/dagster-essentials/lesson-5/cookie-definitions-ru.svg)

В Dagster объект `Definitions` находится в файле `definitions.py`. Если бы мы хотели создать объект `Definitions` для ассетов приготовления печенья, он выглядел бы примерно так:

```python
import dagster_cookies.defs as defs

defs = dg.components.load_defs(defs)
```

## Автоматическая загрузка

После появления `dg` больше не нужно явно перечислять все ассеты проекта в объекте `Definitions`. Dagster может автоматически загружать большинство объектов (позже мы увидим, что существуют и другие типы объектов, помимо ассетов), импортируя содержимое модуля `defs`.

Вспомни, что при использовании `dg scaffold` все файлы ассетов размещались в каталоге `defs`.

```
src
└── dagster_essentials
    ├── definitions.py
    └── defs
        └── assets
            ├── __init__.py
            ├── constants.py
            ├── metrics.py
            └── trips.py
```

В этом курсе у тебя будет только один code location (и, соответственно, один объект `Definitions`). Однако по мере роста проекта необходимо следить за тем, чтобы объект `Definitions` включал новые объекты Dagster.

---

## Как Dagster использует объект Definitions

Разобравшись с тем, что такое объект `Definitions`, рассмотрим, как Dagster его использует.

При запуске `dg dev` Dagster обращается к файлу `pyproject.toml`. В этом файле содержатся зависимости Python, необходимые для запуска Dagster, а также специфичные для Dagster настройки, указывающие, откуда загружать объект `Definitions`.

```yaml
[tool.dg]
directory_type = "project"

[tool.dg.project]
root_module = "dagster_essentials"
registry_modules = [
    "dagster_essentials.components.*",
]
```

Открой в своём проекте файл `dagster_university/dagster_essentials/src/dagster_essentials/definitions.py`. Он должен выглядеть примерно так:

```python
# src/dagster_essentials/definitions.py
from pathlib import Path

from dagster import definitions, load_from_defs_folder


@definitions
def defs():
    return load_from_defs_folder(project_root=Path(__file__).parent.parent.parent)
```

**Примечание:** файл `definitions.py` автоматически генерируется при создании каркаса нового проекта Dagster с помощью [`uvx`](https://docs.dagster.io/getting-started/installation).

{% /reading_section %}

{% reading_section mode="simple" %}

Представь, что ты написал три ассета: скачать статьи, извлечь текст, сохранить результаты в базу. Они лежат в разных Python-файлах. Сам по себе факт, что файлы существуют, ещё не говорит Dagster, что их нужно использовать.

`Definitions` — объект, через который проект сообщает Dagster о своих ассетах, ресурсах, jobs, расписаниях и других объектах. Это не данные и не результат выполнения пайплайна. Это описание того, чем Dagster может управлять.

На рисунке та же идея показана на примере приготовления печенья: в Definitions описываются ассеты, из которых складывается процесс.

![Ассеты приготовления печенья](/images/dagster-essentials/lesson-5/cookie-definitions-ru.svg)

Для небольшого проекта можно было бы собрать Definitions вручную: `Definitions(assets=[download_articles, extract_text, save_results])`. Но в нашем учебном проекте применяется автоматическая загрузка.

### Как Dagster находит ассеты

Посмотри, как организованы файлы проекта:

```
src
└── dagster_essentials
    ├── definitions.py
    └── defs
        └── assets
            ├── __init__.py
            ├── constants.py
            ├── metrics.py
            └── trips.py
```

Новые ассеты создаём внутри `defs`. Тогда Dagster сможет найти их с помощью механизма загрузки Definitions. Не нужно держать в голове отдельный список абсолютно всех ассетов и дописывать в него каждую новую функцию.

### Откуда начинается загрузка проекта

Когда запускаешь `dg dev`, сначала читаются настройки проекта из `pyproject.toml`. В частности:

```toml
[tool.dg]
directory_type = "project"

[tool.dg.project]
root_module = "dagster_essentials"
registry_modules = [
    "dagster_essentials.components.*",
]
```

А вот точка входа в проект, файл `src/dagster_essentials/definitions.py`:

```python
from pathlib import Path

from dagster import definitions, load_from_defs_folder


@definitions
def defs():
    return load_from_defs_folder(project_root=Path(__file__).parent.parent.parent)
```

Здесь функция `defs()` возвращает Definitions, собранные из файлов проекта. Декоратор `@definitions` помогает Dagster найти эту функцию. Само получение Definitions ничего не материализует: оно только знакомит Dagster с доступными объектами. Уже потом можно выбрать нужный ассет и запустить его.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
