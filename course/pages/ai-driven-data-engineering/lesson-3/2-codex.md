---
title: 'Урок 3: Codex'
module: 'ai_driven_data_engineering'
lesson: '3'
readingMode: true
---

# Codex

{% reading_section mode="original" %}

Если ты используешь **Codex** в качестве агента программирования, выполни следующие шаги, чтобы обеспечить доступность скиллов Dagster. После установки и включения можно будет использовать промпты вроде `/dagster-expert` в следующих уроках.

---

## 1. Установи Codex

Установи [Codex](https://openai.com/codex/) согласно официальной инструкции для своего окружения и войди в аккаунт.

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

В настройках Codex или списке скиллов убедись, что скиллы Dagster **включены**. Необходимо как минимум:

- `dagster-expert`: для структуры проекта, CLI `dg` и шаблонов Dagster.
- `dignified-python`: для общего качества кода Python.

После включения можно вызывать их в промптах. В исходном курсе предлагается вводить имя скилла с префиксом `/` в начале сообщения:

```text
/dagster-expert create a new Dagster project called university
```

Используй этот шаблон или доступный в твоей версии Codex способ явного выбора скилла.

![Скилл Codex](/images/ai-driven-data-engineering/lesson-3/codex-skill.png)

---

## Всё готово

После установки и включения скиллов Dagster можно переходить к уроку 4. В следующих уроках ты будешь использовать скиллы, чтобы агент следовал лучшим практикам Dagster и применял `dg` для создания заготовок и валидации.

{% /reading_section %}

{% reading_section mode="simple" %}

Подключи скиллы Dagster к Codex и проверь доступность. Дальше агент сможет читать инструкции и выполнять команды dg в проекте.

**Примеры и практические шаги**

## 1. Установи Codex

Установи [Codex](https://openai.com/codex/) согласно официальной инструкции для своего окружения и войди в аккаунт.

## 2. Добавь скиллы Dagster

Команда `npx` поставляется с Node.js. Если он не установлен, сначала [установи Node.js](https://nodejs.org).

Выполни установку с помощью CLI `npx skills`:

```bash
npx skills add dagster-io/skills
```

![Установка через npx](/images/ai-driven-data-engineering/lesson-3/npx-install.png)

## 3. Убедись, что скиллы Dagster включены

В настройках Codex или списке скиллов убедись, что скиллы Dagster **включены**. Необходимо как минимум:

- `dagster-expert`: для структуры проекта, CLI `dg` и шаблонов Dagster.
- `dignified-python`: для общего качества кода Python.

После включения можно вызывать их в промптах. В исходном курсе предлагается вводить имя скилла с префиксом `/` в начале сообщения:

```text
/dagster-expert create a new Dagster project called university
```

Используй этот шаблон или доступный в твоей версии Codex способ явного выбора скилла.

![Скилл Codex](/images/ai-driven-data-engineering/lesson-3/codex-skill.png)

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
