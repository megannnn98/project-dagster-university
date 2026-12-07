---
title: 'Урок 7: Привычки работы с сессиями'
module: 'ai_driven_data_engineering'
lesson: '7'
readingMode: true
---

# Привычки работы с сессиями

{% reading_section mode="original" %}

Эти привычки сохраняют продуктивность, предотвращая накопление информации, ухудшающее воспроизведение деталей. Это не жёсткие правила, а оценка затрат и пользы каждого решения.

## Одна задача на сессию

Самая эффективная привычка: заверши одну задачу, проверь её, закоммить изменения и начни новую сессию.

Сессия, начинающаяся с «добавь ассет `trending_events`», должна завершаться после успешной проверки `dg check defs` и коммита изменений. Следующая задача (добавление сенсора, расширение проекта dbt, исправление упавшего теста) относится к новой сессии.

Дело не в жёсткости процесса, а в устранении шума, накапливающегося, когда сессия охватывает несколько задач: стек вызовов уже устранённой ошибки, прочитанные файлы давно завершённой задачи, пересмотренные решения, не относящиеся к текущей работе. Всё это не помогает текущей задаче, а занимает нужное ей место в контексте. Новая сессия также сокращает расход токенов по сравнению с продолжением длинной зашумлённой сессии, улучшая и качество, и стоимость работы.

## Сохраняй короткие циклы проверки

Каждый цикл `dg check defs` — естественная контрольная точка. После написания кода агентом и его проверки появляется удобный момент для решения: продолжать текущую сессию или начать новую.

Если валидация проходит успешно и выполнены остальные критерии задачи, работа, вероятно, завершена. Закоммить изменения и начни новую сессию.

Если валидация не проходит, но исправление очевидно, останься в текущей сессии. Контекст отладки — именно то, что нужно для исправления.

Если валидация не проходит и отладка продолжается несколько сообщений без результата, подумай, не будет ли быстрее начать новую сессию с конкретным промптом («эта конкретная ошибка `dg check defs`...»), чем продолжать работу в сессии, накопившей шум.

## Избегай возврата к старым решениям в длинных сессиях

Возврат к решению, принятому несколько сообщений назад, обходится дорого в длинной сессии. Старое решение находится в контексте, его отмена тоже, а новый подход строится поверх обоих. Такое наслоение затрудняет агенту понимание того, какое решение действует сейчас.

Если ошибочное решение замечено рано (через несколько сообщений), отменить его просто. На неправильном выборе ещё не успело накопиться много последующей работы.

Если отменяешь решение, принятое много сообщений назад, спроси себя: проще отменить его в текущей сессии или начать заново, перенеся только правильный подход? Новая сессия не уничтожает прогресс. Она избавляет от шума.

## Когда начинать новую сессию

Это решение на основе затрат и пользы, а не жёсткое правило. Начинай новую сессию, когда:

**Начинается новая несвязанная задача.** Если следующее действие непосредственно не связано с только что завершённым, нет причин переносить историю прошлой задачи. Начни с чистого контекста.

**Ты отменяешь раннее решение.** Если подход из пятого сообщения отменяется на двадцать пятом, сессия накопила двадцать сообщений контекста на основе решения, которое теперь заменяется. Обычно проще начать заново с правильным подходом.

**Агент непоследовательно воспроизводит информацию.** Если замечены два-три признака ухудшения из первого раздела урока («Что такое контекст?») — неуверенность, регрессии, противоречивые описания, — вероятно, накопилось достаточно шума, чтобы дальнейшая работа давала такие же результаты. Стоимость новой сессии мала по сравнению со стоимостью ненадёжных результатов.

**Отладка создала значительный шум.** Стеки вызовов, неудачные попытки, тупики. Если сессия отладки накопила много не относящейся к делу истории и проблема уже решена, новая сессия для применения исправления даёт агенту более чистый контекст.

## Перенос контекста: шаблон handoff

Начало новой сессии не означает потерю прогресса. Шаблон handoff позволяет сжать важную информацию и перенести её без лишнего шума.

Перед закрытием длинной сессии попроси агента составить структурированное резюме:

```text
Before we close, produce a session handoff summary:
- What was built or changed in this session
- Key decisions made and the reasoning
- The current state of the project
- What the next task is and what context it needs
```

Открой новую сессию с этим резюме в качестве первого сообщения. Новая сессия начнётся с необходимого контекста без шума, тупиковых подходов и истории отладки.

### Пример резюме для передачи контекста

Вот как может выглядеть резюме на основе нашего проекта:

```text
Session handoff — NewsAPI integration

What was built:
- NewsApiResource added to resources.py with api_key field and get_client() returning
  an EventRegistry instance
- trending_events asset added to defs/assets/trending_events.py using _make_raw_asset()
  factory pattern (same as existing raw assets)
- raw job split into two jobs in daily_raw.py: one for CSV assets, one for trending_events
- Daily partitioned schedule added for trending_events
- dbt staging model (stg_trending_events.sql) and source registration added

Key decisions:
- Used EventRegistry (eventregistry library) rather than direct HTTP requests
- _make_raw_asset() factory used for consistency with existing assets — skipping it was
  corrected in this session, factory is required for new raw assets
- DuckDB path: data/staging/data.duckdb (same convention as all other raw assets)

Current state:
- dg check defs passing
- uv sync completed, eventregistry installed
- Changes committed: "Add NewsAPI trending_events integration"

Next task:
- Add dbt tests for stg_trending_events beyond the existing not_null checks
```

Новая сессия начинается с полной картины: что существует, какие решения приняты (и какие были исправлены), текущее состояние и дальнейшая задача. Не нужно заново читать все файлы для восстановления состояния проекта или повторно объяснять соглашения.

## Handoff — сжатый снимок состояния

Хороший handoff не воспроизводит всю сессию. Это снимок текущего состояния: какие решения действуют, как сейчас выглядит проект и что предстоит. История, приведшая к этому состоянию, новому агенту не нужна. Важен её результат.

Пиши резюме так, чтобы оно было полезно тому, кто не участвовал в сессии. Если после его чтения понятно, с чего начать, оно достаточно полное.

{% /reading_section %}

{% reading_section mode="simple" %}

Одна сессия — одна понятная задача. Делай короткие циклы изменения и проверки; при переходе к новой задаче передай краткое описание состояния проекта.

**Примеры и практические шаги**

## Перенос контекста: шаблон handoff

Перед закрытием длинной сессии попроси агента составить структурированное резюме:

```text
Before we close, produce a session handoff summary:
- What was built or changed in this session
- Key decisions made and the reasoning
- The current state of the project
- What the next task is and what context it needs
```

Открой новую сессию с этим резюме в качестве первого сообщения. Новая сессия начнётся с необходимого контекста без шума, тупиковых подходов и истории отладки.

### Пример резюме для передачи контекста

Вот как может выглядеть резюме на основе нашего проекта:

```text
Session handoff — NewsAPI integration

What was built:
- NewsApiResource added to resources.py with api_key field and get_client() returning
  an EventRegistry instance
- trending_events asset added to defs/assets/trending_events.py using _make_raw_asset()
  factory pattern (same as existing raw assets)
- raw job split into two jobs in daily_raw.py: one for CSV assets, one for trending_events
- Daily partitioned schedule added for trending_events
- dbt staging model (stg_trending_events.sql) and source registration added

Key decisions:
- Used EventRegistry (eventregistry library) rather than direct HTTP requests
- _make_raw_asset() factory used for consistency with existing assets — skipping it was
  corrected in this session, factory is required for new raw assets
- DuckDB path: data/staging/data.duckdb (same convention as all other raw assets)

Current state:
- dg check defs passing
- uv sync completed, eventregistry installed
- Changes committed: "Add NewsAPI trending_events integration"

Next task:
- Add dbt tests for stg_trending_events beyond the existing not_null checks
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
