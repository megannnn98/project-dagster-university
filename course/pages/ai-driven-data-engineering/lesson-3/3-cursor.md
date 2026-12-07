---
title: 'Урок 3: Cursor'
module: 'ai_driven_data_engineering'
lesson: '3'
readingMode: true
---

# Cursor

{% reading_section mode="original" %}

Если ты используешь **Cursor** в качестве агента программирования, выполни следующие шаги, чтобы обеспечить доступность скиллов Dagster. После установки и включения можно будет использовать промпты вроде `/dagster-expert` в следующих уроках.

---

## 1. Установи Cursor

Установи Cursor с сайта [cursor.com](https://cursor.com) и войди в аккаунт.

---

## 2. Добавь скиллы Dagster

Команда `npx` поставляется с Node.js. Если он не установлен, сначала [установи Node.js](https://nodejs.org).

Выполни установку с помощью CLI `npx skills`:

```bash
npx skills add dagster-io/skills
```

![Установка через npx](/images/ai-driven-data-engineering/lesson-3/npx-install.png)

---

## 3. Убедись, что скиллы Dagster включены

Убедись, что скиллы Dagster **включены**. Необходимо как минимум:

- `dagster-expert`: для структуры проекта, CLI `dg` и шаблонов Dagster.
- `dignified-python`: для лучших практик Python.

Скиллы часто вызываются вводом `/` в чате и выбором скилла либо упоминанием его имени в промпте.

![Скилл Cursor](/images/ai-driven-data-engineering/lesson-3/cursor-skill.png)

---

## Как вызывать скиллы

В панели Agent в Cursor скиллы, установленные через `npx skills`, доступны как slash-команды. Введи имя скилла с префиксом `/` в начале промпта в чате Agent:

```text
/dagster-expert create a new Dagster project called university
```

Cursor загружает контекст этого скилла перед ответом. Ты будешь использовать этот шаблон на протяжении оставшейся части курса.

---

## Всё готово

После установки и включения скиллов Dagster можно переходить к уроку 4. В следующих уроках ты будешь использовать промпты, вызывающие эти скиллы, чтобы агент следовал лучшим практикам Dagster и применял `dg` для создания заготовок и валидации.

{% /reading_section %}

{% reading_section mode="simple" %}

Настрой Cursor и установи скиллы для проекта. Убедись, что агент может читать файлы и запускать проверки, прежде чем поручать ему изменения.

**Примеры и практические шаги**

## 1. Установи Cursor

Установи Cursor с сайта [cursor.com](https://cursor.com) и войди в аккаунт.

## 2. Добавь скиллы Dagster

Команда `npx` поставляется с Node.js. Если он не установлен, сначала [установи Node.js](https://nodejs.org).

Выполни установку с помощью CLI `npx skills`:

```bash
npx skills add dagster-io/skills
```

![Установка через npx](/images/ai-driven-data-engineering/lesson-3/npx-install.png)

## 3. Убедись, что скиллы Dagster включены

Убедись, что скиллы Dagster **включены**. Необходимо как минимум:

- `dagster-expert`: для структуры проекта, CLI `dg` и шаблонов Dagster.
- `dignified-python`: для лучших практик Python.

Скиллы часто вызываются вводом `/` в чате и выбором скилла либо упоминанием его имени в промпте.

![Скилл Cursor](/images/ai-driven-data-engineering/lesson-3/cursor-skill.png)

## Как вызывать скиллы

В панели Agent в Cursor скиллы, установленные через `npx skills`, доступны как slash-команды. Введи имя скилла с префиксом `/` в начале промпта в чате Agent:

```text
/dagster-expert create a new Dagster project called university
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
