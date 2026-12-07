---
title: "Урок 3: Настройка проекта"
module: ai_driven_data_engineering
lesson: "3"
readingMode: true
---

# Урок 3: Настройка проекта

[К оглавлению курса](/ai-driven-data-engineering)

## Содержание

- [Обзор](#0-overview)
- [Claude Code](#1-claude)
- [Codex](#2-codex)
- [Cursor](#3-cursor)
- [GitHub Copilot](#4-github-copilot)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

Этот урок подготовит тебя к прохождению остальной части курса. Выбери страницу, соответствующую твоему агенту программирования, и следуй инструкциям по установке и проверке включения скиллов Dagster.

### Совместимость с любым агентом программирования

Курс рассчитан на любой агент, поддерживающий скиллы. Единственное требование — агент должен уметь загружать и использовать [скиллы Dagster](https://github.com/dagster-io/skills). Они предоставляют агенту контекст для создания проектов Dagster с помощью `dg`, соблюдения лучших практик и использования интеграций.

Мы подготовили короткие инструкции по настройке основных инструментов:

- [**Claude Code**](/ai-driven-data-engineering/lesson-3/1-claude): установи скилл Dagster через каталог плагинов.
- [**Codex**](/ai-driven-data-engineering/lesson-3/2-codex): добавь скиллы Dagster через команду `npx skills`.
- [**Cursor**](/ai-driven-data-engineering/lesson-3/3-cursor): добавь скиллы Dagster через команду `npx skills`.
- [**GitHub Copilot**](/ai-driven-data-engineering/lesson-3/4-github-copilot): добавь скиллы Dagster через команду `npx skills`.

Выбери страницу для своего агента и выполни инструкции. Когда скиллы Dagster установлены и включены, можно переходить к уроку 4.

### Недетерминированное поведение

Программирование с ИИ-агентом недетерминированно. Полученный код и команды могут немного отличаться от примеров курса в зависимости от:

- Используемого агента и модели (например, Claude Code с Sonnet 4.6 или Cursor с другой моделью).
- Версии скиллов Dagster.
- Формулировок промптов.

Примеры курса используют Claude Code с Sonnet 4.6. Если ты используешь другой агент или модель, рабочий процесс остаётся прежним, даже если конкретные результаты отличаются.

{% /reading_section %}

{% reading_section mode="simple" %}

Выбери один агент программирования. Примеры курса могут отличаться от его ответа: важен работающий проект, а не пословное совпадение.

**Примеры и практические шаги**

### Совместимость с любым агентом программирования

Курс рассчитан на любой агент, поддерживающий скиллы. Единственное требование — агент должен уметь загружать и использовать [скиллы Dagster](https://github.com/dagster-io/skills). Они предоставляют агенту контекст для создания проектов Dagster с помощью `dg`, соблюдения лучших практик и использования интеграций.

Мы подготовили короткие инструкции по настройке основных инструментов:

- [**Claude Code**](/ai-driven-data-engineering/lesson-3/1-claude): установи скилл Dagster через каталог плагинов.
- [**Codex**](/ai-driven-data-engineering/lesson-3/2-codex): добавь скиллы Dagster через команду `npx skills`.
- [**Cursor**](/ai-driven-data-engineering/lesson-3/3-cursor): добавь скиллы Dagster через команду `npx skills`.
- [**GitHub Copilot**](/ai-driven-data-engineering/lesson-3/4-github-copilot): добавь скиллы Dagster через команду `npx skills`.

### Недетерминированное поведение

Программирование с ИИ-агентом недетерминированно. Полученный код и команды могут немного отличаться от примеров курса в зависимости от:

- Используемого агента и модели (например, Claude Code с Sonnet 4.6 или Cursor с другой моделью).
- Версии скиллов Dagster.
- Формулировок промптов.

{% /reading_section %}

## Claude Code {% #1-claude %}

{% reading_section mode="original" %}

Если ты используешь **Claude Code** в качестве агента программирования, выполни следующие шаги, чтобы обеспечить доступность скиллов Dagster. После установки и включения можно будет использовать промпты вроде `/dagster-expert` в следующих уроках.

---

### 1. Установи Claude Code

Установи [Claude Code](https://docs.anthropic.com/en/docs/claude-code/setup) и войди в аккаунт согласно инструкции по настройке.

---

### 2. Установи скиллы Dagster

В Claude Code добавь скиллы Dagster через каталог плагинов:

```text
/plugin marketplace add dagster-io/skills
```

![Каталог плагинов Claude](/images/ai-driven-data-engineering/lesson-3/claude-marketplace.png)

Затем установи оба скилла Dagster:

```text
/plugin install dagster-expert@dagster-skills
```

```text
/plugin install dignified-python@dagster-skills
```

---

### 3. Перезагрузи плагины

После установки перезагрузи реестр плагинов, чтобы Claude Code обнаружил новые скиллы:

```text
/reload-plugins
```

---

### 4. Убедись, что скиллы Dagster включены

Открой список плагинов и проверь, что скиллы Dagster включены:

```text
/plugin
```

Перейди на вкладку **Installed** и убедись, что скиллы Dagster отмечены как включённые. Ты должен увидеть примерно следующее:

- **dagster-expert**: включён.
- **dignified-python**: включён.

Если скилл отсутствует в списке, установи его отдельно:

```text
/plugin install dagster-expert@dagster-skills
```

```text
/plugin install dignified-python@dagster-skills
```

Затем снова выполни `/reload-plugins`, прежде чем продолжить.

Если скилл присутствует, но отключён, включи его, чтобы агент мог использовать лучшие практики Dagster и CLI `dg` при вызове скилла в промптах.

![Плагин Claude](/images/ai-driven-data-engineering/lesson-3/claude-plugin.png)

---

### Как вызывать скиллы

В Claude Code скиллы вызываются через slash-команды. Введи имя скилла с префиксом `/` в начале промпта:

```text
/dagster-expert create a new Dagster project called university
```

Claude Code загружает контекст этого скилла перед ответом. Ты будешь использовать этот шаблон на протяжении оставшейся части курса.

---

### Всё готово

После установки и включения скиллов Dagster можно переходить к уроку 4. В следующих уроках ты будешь использовать скиллы, чтобы агент следовал лучшим практикам Dagster и применял `dg` для создания заготовок и валидации.

{% /reading_section %}

{% reading_section mode="simple" %}

Установи Claude Code, подключи скиллы Dagster и проверь, что агент их видит. После этого можно явно ссылаться на нужный скилл в задаче.

**Примеры и практические шаги**

### 1. Установи Claude Code

Установи [Claude Code](https://docs.anthropic.com/en/docs/claude-code/setup) и войди в аккаунт согласно инструкции по настройке.

### 2. Установи скиллы Dagster

В Claude Code добавь скиллы Dagster через каталог плагинов:

```text
/plugin marketplace add dagster-io/skills
```

![Каталог плагинов Claude](/images/ai-driven-data-engineering/lesson-3/claude-marketplace.png)

Затем установи оба скилла Dagster:

```text
/plugin install dagster-expert@dagster-skills
```

```text
/plugin install dignified-python@dagster-skills
```

### 3. Перезагрузи плагины

После установки перезагрузи реестр плагинов, чтобы Claude Code обнаружил новые скиллы:

```text
/reload-plugins
```

### 4. Убедись, что скиллы Dagster включены

Открой список плагинов и проверь, что скиллы Dagster включены:

```text
/plugin
```

Перейди на вкладку **Installed** и убедись, что скиллы Dagster отмечены как включённые. Ты должен увидеть примерно следующее:

- **dagster-expert**: включён.
- **dignified-python**: включён.

Если скилл отсутствует в списке, установи его отдельно:

```text
/plugin install dagster-expert@dagster-skills
```

```text
/plugin install dignified-python@dagster-skills
```

Если скилл присутствует, но отключён, включи его, чтобы агент мог использовать лучшие практики Dagster и CLI `dg` при вызове скилла в промптах.

![Плагин Claude](/images/ai-driven-data-engineering/lesson-3/claude-plugin.png)

### Как вызывать скиллы

В Claude Code скиллы вызываются через slash-команды. Введи имя скилла с префиксом `/` в начале промпта:

```text
/dagster-expert create a new Dagster project called university
```

{% /reading_section %}

## Codex {% #2-codex %}

{% reading_section mode="original" %}

Если ты используешь **Codex** в качестве агента программирования, выполни следующие шаги, чтобы обеспечить доступность скиллов Dagster. После установки и включения можно будет использовать промпты вроде `/dagster-expert` в следующих уроках.

---

### 1. Установи Codex

Установи [Codex](https://openai.com/codex/) согласно официальной инструкции для своего окружения и войди в аккаунт.

---

### 2. Добавь скиллы Dagster

Команда `npx` поставляется с Node.js. Если он не установлен, сначала [установи Node.js](https://nodejs.org).

Выполни установку с помощью CLI `npx skills`:

```bash
npx skills add dagster-io/skills
```

![Установка через npx](/images/ai-driven-data-engineering/lesson-3/npx-install.png)

---

### 3. Убедись, что скиллы Dagster включены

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

### Всё готово

После установки и включения скиллов Dagster можно переходить к уроку 4. В следующих уроках ты будешь использовать скиллы, чтобы агент следовал лучшим практикам Dagster и применял `dg` для создания заготовок и валидации.

{% /reading_section %}

{% reading_section mode="simple" %}

Подключи скиллы Dagster к Codex и проверь доступность. Дальше агент сможет читать инструкции и выполнять команды dg в проекте.

**Примеры и практические шаги**

### 1. Установи Codex

Установи [Codex](https://openai.com/codex/) согласно официальной инструкции для своего окружения и войди в аккаунт.

### 2. Добавь скиллы Dagster

Команда `npx` поставляется с Node.js. Если он не установлен, сначала [установи Node.js](https://nodejs.org).

Выполни установку с помощью CLI `npx skills`:

```bash
npx skills add dagster-io/skills
```

![Установка через npx](/images/ai-driven-data-engineering/lesson-3/npx-install.png)

### 3. Убедись, что скиллы Dagster включены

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

## Cursor {% #3-cursor %}

{% reading_section mode="original" %}

Если ты используешь **Cursor** в качестве агента программирования, выполни следующие шаги, чтобы обеспечить доступность скиллов Dagster. После установки и включения можно будет использовать промпты вроде `/dagster-expert` в следующих уроках.

---

### 1. Установи Cursor

Установи Cursor с сайта [cursor.com](https://cursor.com) и войди в аккаунт.

---

### 2. Добавь скиллы Dagster

Команда `npx` поставляется с Node.js. Если он не установлен, сначала [установи Node.js](https://nodejs.org).

Выполни установку с помощью CLI `npx skills`:

```bash
npx skills add dagster-io/skills
```

![Установка через npx](/images/ai-driven-data-engineering/lesson-3/npx-install.png)

---

### 3. Убедись, что скиллы Dagster включены

Убедись, что скиллы Dagster **включены**. Необходимо как минимум:

- `dagster-expert`: для структуры проекта, CLI `dg` и шаблонов Dagster.
- `dignified-python`: для лучших практик Python.

Скиллы часто вызываются вводом `/` в чате и выбором скилла либо упоминанием его имени в промпте.

![Скилл Cursor](/images/ai-driven-data-engineering/lesson-3/cursor-skill.png)

---

### Как вызывать скиллы

В панели Agent в Cursor скиллы, установленные через `npx skills`, доступны как slash-команды. Введи имя скилла с префиксом `/` в начале промпта в чате Agent:

```text
/dagster-expert create a new Dagster project called university
```

Cursor загружает контекст этого скилла перед ответом. Ты будешь использовать этот шаблон на протяжении оставшейся части курса.

---

### Всё готово

После установки и включения скиллов Dagster можно переходить к уроку 4. В следующих уроках ты будешь использовать промпты, вызывающие эти скиллы, чтобы агент следовал лучшим практикам Dagster и применял `dg` для создания заготовок и валидации.

{% /reading_section %}

{% reading_section mode="simple" %}

Настрой Cursor и установи скиллы для проекта. Убедись, что агент может читать файлы и запускать проверки, прежде чем поручать ему изменения.

**Примеры и практические шаги**

### 1. Установи Cursor

Установи Cursor с сайта [cursor.com](https://cursor.com) и войди в аккаунт.

### 2. Добавь скиллы Dagster

Команда `npx` поставляется с Node.js. Если он не установлен, сначала [установи Node.js](https://nodejs.org).

Выполни установку с помощью CLI `npx skills`:

```bash
npx skills add dagster-io/skills
```

![Установка через npx](/images/ai-driven-data-engineering/lesson-3/npx-install.png)

### 3. Убедись, что скиллы Dagster включены

Убедись, что скиллы Dagster **включены**. Необходимо как минимум:

- `dagster-expert`: для структуры проекта, CLI `dg` и шаблонов Dagster.
- `dignified-python`: для лучших практик Python.

Скиллы часто вызываются вводом `/` в чате и выбором скилла либо упоминанием его имени в промпте.

![Скилл Cursor](/images/ai-driven-data-engineering/lesson-3/cursor-skill.png)

### Как вызывать скиллы

В панели Agent в Cursor скиллы, установленные через `npx skills`, доступны как slash-команды. Введи имя скилла с префиксом `/` в начале промпта в чате Agent:

```text
/dagster-expert create a new Dagster project called university
```

{% /reading_section %}

## GitHub Copilot {% #4-github-copilot %}

{% reading_section mode="original" %}

Если ты используешь **GitHub Copilot** в качестве агента программирования, выполни следующие шаги, чтобы обеспечить доступность скиллов Dagster. После установки и включения можно будет использовать промпты вроде `/dagster-expert` в следующих уроках.

---

### 1. Установи GitHub Copilot

Установи [расширение GitHub Copilot](https://marketplace.visualstudio.com/items?itemName=GitHub.copilot) в VS Code и войди в аккаунт GitHub. Убедись, что установлено и [расширение GitHub Copilot Chat](https://marketplace.visualstudio.com/items?itemName=GitHub.copilot-chat), предоставляющее интерфейс агента.

#### Включи режим агента

В этом курсе предполагается, что агент самостоятельно выполняет команды терминала и записывает файлы, а не просто предлагает изменения. В Copilot Chat переключись в **Agent mode** с помощью селектора режима в поле ввода чата (найди раскрывающийся список с надписью «Ask» или «Edit» и выбери «Agent»). Без режима агента Copilot будет предлагать команды для ручного выполнения вместо их самостоятельного запуска.

---

### 2. Добавь скиллы Dagster

Команда `npx` поставляется с Node.js. Если он не установлен, сначала [установи Node.js](https://nodejs.org).

Выполни установку с помощью CLI `npx skills`:

```bash
npx skills add dagster-io/skills
```

![Установка через npx](/images/ai-driven-data-engineering/lesson-3/npx-install.png)

---

### 3. Убедись, что скиллы Dagster включены

В панели Copilot Chat убедись, что скиллы Dagster **включены**. Необходимо как минимум:

- `dagster-expert`: для структуры проекта, CLI `dg` и шаблонов Dagster.
- `dignified-python`: для лучших практик Python.

Скиллы вызываются вводом их имени с префиксом `/` в поле Copilot Chat:

```text
/dagster-expert create a new Dagster project called university
```

Ты будешь использовать этот шаблон на протяжении оставшейся части курса.

![Скилл GitHub Copilot](/images/ai-driven-data-engineering/lesson-3/copilot-skill.png)

---

### Всё готово

После установки и включения скиллов Dagster можно переходить к уроку 4. В следующих уроках ты будешь использовать промпты, вызывающие эти скиллы, чтобы агент следовал лучшим практикам Dagster и применял `dg` для создания заготовок и валидации.

{% /reading_section %}

{% reading_section mode="simple" %}

Включи агентный режим Copilot и добавь инструкции Dagster. Обычного автодополнения недостаточно для работы с файлами проекта и командами проверки.

**Примеры и практические шаги**

### 1. Установи GitHub Copilot

Установи [расширение GitHub Copilot](https://marketplace.visualstudio.com/items?itemName=GitHub.copilot) в VS Code и войди в аккаунт GitHub. Убедись, что установлено и [расширение GitHub Copilot Chat](https://marketplace.visualstudio.com/items?itemName=GitHub.copilot-chat), предоставляющее интерфейс агента.

### 2. Добавь скиллы Dagster

Команда `npx` поставляется с Node.js. Если он не установлен, сначала [установи Node.js](https://nodejs.org).

Выполни установку с помощью CLI `npx skills`:

```bash
npx skills add dagster-io/skills
```

![Установка через npx](/images/ai-driven-data-engineering/lesson-3/npx-install.png)

### 3. Убедись, что скиллы Dagster включены

В панели Copilot Chat убедись, что скиллы Dagster **включены**. Необходимо как минимум:

- `dagster-expert`: для структуры проекта, CLI `dg` и шаблонов Dagster.
- `dignified-python`: для лучших практик Python.

Скиллы вызываются вводом их имени с префиксом `/` в поле Copilot Chat:

```text
/dagster-expert create a new Dagster project called university
```

Ты будешь использовать этот шаблон на протяжении оставшейся части курса.

![Скилл GitHub Copilot](/images/ai-driven-data-engineering/lesson-3/copilot-skill.png)

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
