---
title: 'Урок 7: Расписания'
module: 'dagster_essentials'
lesson: '7'
readingMode: true
---

# Урок 7: Расписания

[К оглавлению курса](/dagster-essentials)

## Содержание

- [Обзор](#0-overview)
- [Что такое расписания?](#1-what-are-schedules)
- [Практика: создание weekly_update_job](#2-coding-practice-weekly-update-job)
- [Создание расписания](#3-creating-a-schedule)
- [Практика: создание weekly_update_schedule](#4-coding-practice-weekly-update-schedule)
- [Обновление объекта Definitions](#5-updating-the-definitions-object)
- [Задания и расписания в интерфейсе Dagster](#6-jobs-schedules-dagster-ui)

## Обзор {% #0-overview %}

{% reading_section mode="original" %}

До сих пор ты создавал пайплайн данных и материализовывал его вручную. Однако основная роль оркестратора — инициировать запуски без вмешательства человека.

В этом уроке ты узнаешь о самом простом способе автоматизации регулярной материализации ассетов — использовании расписаний.

{% /reading_section %}

{% reading_section mode="simple" %}

До сих пор мы нажимали Materialize руками. В реальном проекте никто не должен сидеть у компьютера и ждать полуночи, чтобы обновить данные. Сегодня отделим вопрос «что запускать» от вопроса «когда запускать»: первый решает job, второй — schedule.

{% /reading_section %}

## Что такое расписания? {% #1-what-are-schedules %}

{% reading_section mode="original" %}

Расписания — традиционный способ поддерживать ассеты в актуальном состоянии. Расписание задаёт периодичность запуска пайплайна: например, ежедневно, каждый час или по понедельникам в 9:00.

Вернёмся к примеру с печеньем. Допустим, твоя пекарня стала популярной! Чтобы удовлетворить спрос, всё печенье должно быть свежим к моменту прихода покупателей каждое утро. Как и в большинстве пекарен, это происходит рано утром, поэтому ты хочешь начинать выпечку ежедневно в 4:00.

На следующей схеме выделены ассеты, которые будут материализоваться ежедневно начиная с 4:00. Каждый день в 4:00 будет создаваться **тик (tick)**, означающий, что пора начинать выпечку. Тики инициируют **запуск (run)** — отдельный экземпляр выполнения выпечки или материализации ассетов.

![Пайплайн приготовления печенья с ежедневным расписанием на 4:00](/images/dagster-essentials/lesson-7/cookie-schedule-ru.svg)

В Dagster можно определить расписание, задающее частоту выполнения пайплайна. Dagster будет использовать его для запуска пайплайна и материализации указанных ассетов.

---

### Устройство расписания

Обновление нескольких ассетов по расписанию состоит из ряда компонентов. В этом уроке мы рассмотрим два из них:

- Задание (job).
- Выражение cron.

Далее разберём каждую часть расписания и начнём регулярно материализовывать большинство ассетов. В частности, напишем расписание, обновляющее ассеты каждый месяц, поскольку комиссия NYC Taxi & Limo Commission (TLC) публикует данные о поездках помесячными наборами.

#### Задания (jobs)

При работе с большими графами ассетов, скорее всего, не нужно материализовывать все ассеты при каждом запуске.

Задания Dagster позволяют выбрать часть графа ассетов и сосредоточиться на материализации именно этих ассетов. По мере изучения Dagster ты также узнаешь, как настраивать материализации и запуски с помощью заданий. Например, несколько заданий позволяют выполнять один набор ассетов в изолированном поде Kubernetes, а другой — в одном процессе.

Как ты мог заметить при определении ассетов и ресурсов, рекомендуемая практика Dagster — хранить Definitions в собственном каталоге или подмодуле Python.

Для выбора нужных ассетов воспользуемся классом `AssetSelection`. Этот класс позволяет искать ассеты и ссылаться на них в пределах code location. В частности, будем использовать два метода:

- `AssetSelection.all()` выбирает все ассеты в code location.
- `AssetSelection.assets(<string>, ...)` выбирает ассеты, соответствующие указанным ключам.

Подробнее см. [руководство по синтаксису выбора ассетов в документации Dagster](https://docs.dagster.io/concepts/assets/asset-selection-syntax).

1. Создай каркас файла `jobs.py` с помощью `dg`:

   ```bash
   dg scaffold defs dagster.job jobs.py
   ```

2. В файле `src/dagster_essentials/defs/jobs.py` сначала определим выборку ассетов. Скопируй следующий фрагмент:

   ```python
   # src/dagster_essentials/defs/jobs.py
   import dagster as dg

   trips_by_week = dg.AssetSelection.assets("trips_by_week")
   ```

   Здесь утилита `AssetSelection` используется для ссылки на один ассет — `trips_by_week`. Мы выделим его отдельно, поскольку не хотим запускать его вместе с остальным пайплайном: он должен выполняться чаще.

2. Далее создай задание `trip_update_job`, выбирающее все ассеты с помощью `AssetSelection.all()`, и исключи `trips_by_week`, вычтя соответствующую выборку:

   ```python
   trip_update_job = dg.define_asset_job(
       name="trip_update_job",
       selection=dg.AssetSelection.all() - trips_by_week
   )
   ```

4. Сохрани изменения и продолжай.

Итоговый код в `src/dagster_essentials/defs/jobs.py` должен выглядеть следующим образом:

```python
# src/dagster_essentials/defs/jobs.py
import dagster as dg

trips_by_week = dg.AssetSelection.assets("trips_by_week")

trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    selection=dg.AssetSelection.all() - trips_by_week
)
```

#### Выражения cron

Синтаксис cron — общепринятый стандарт определения расписаний и временных интервалов. Утилита cron появилась примерно в 1970-х годах как один из первых инструментов планирования в программировании.

Хотя с тех пор появилось множество планировщиков и оркестраторов, заменяющих программу cron, её синтаксис используется до сих пор. В Dagster с его помощью можно определять расписания материализации ассетов:

![Источник изображения: Crontogo.com](/images/dagster-essentials/lesson-7/crontogo-cron-syntax-ru.svg)

Рассмотрим пример:

```
15 5 * * 1-5
```

Это выражение означает «каждый будний день с понедельника по пятницу в 5:15 утра».

Чтобы упростить создание расписаний cron, можно использовать онлайн-инструмент [Crontab Guru](https://crontab.guru/). Он позволяет создавать выражения cron, получать их понятное описание и проверять даты выполнения.

**Примечание:** хотя этот инструмент полезен для общей проверки выражений cron, всегда проверяй расписания в самом Dagster, чтобы убедиться в ожидаемом результате.

{% /reading_section %}

{% reading_section mode="simple" %}

Допустим, данные такси выходят раз в месяц, а отчёт по неделям нужен каждую неделю. Если ежедневно запускать весь граф, мы зря переполучим старые данные. Job описывает выбранную часть графа, которую нужно материализовать вместе. Schedule связывает job с календарём.

Когда наступает очередное время, Dagster вычисляет расписание: это tick. Если принимается решение запустить job, создаётся run. Tick не равен run: планировщик может не создать запуск, а сам запуск может завершиться ошибкой. Создай defs/jobs.py командой scaffold.

Сначала выдели trips_by_week через AssetSelection.assets, затем создай trip_update_job через define_asset_job с выборкой AssetSelection.all() минус trips_by_week. Вычитание тут обычная операция над множествами ассетов: весь граф, кроме недельного отчёта.

Для времени используется cron из пяти полей: минута, час, день месяца, месяц, день недели. Звёздочка означает любое значение; например 15 5 * * 1-5 — по будням в 05:15. Проверяй выражение в UI: часовой пояс и реальное следующее время имеют значение.

**Практические материалы**

![Пайплайн приготовления печенья с ежедневным расписанием на 4:00](/images/dagster-essentials/lesson-7/cookie-schedule-ru.svg)

```bash
dg scaffold defs dagster.job jobs.py
```

```python
# src/dagster_essentials/defs/jobs.py
import dagster as dg

trips_by_week = dg.AssetSelection.assets("trips_by_week")
```

```python
trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    selection=dg.AssetSelection.all() - trips_by_week
)
```

```python
# src/dagster_essentials/defs/jobs.py
import dagster as dg

trips_by_week = dg.AssetSelection.assets("trips_by_week")

trip_update_job = dg.define_asset_job(
    name="trip_update_job",
    selection=dg.AssetSelection.all() - trips_by_week
)
```

![Источник изображения: Crontogo.com](/images/dagster-essentials/lesson-7/crontogo-cron-syntax-ru.svg)

```
15 5 * * 1-5
```

{% /reading_section %}

## Практика: создание weekly_update_job {% #2-coding-practice-weekly-update-job %}

{% reading_section mode="original" %}

Чтобы закрепить изученное, добавь в `src/dagster_essentials/defs/jobs.py` задание, материализующее ассет `trips_by_week`.

---

### Проверь свою работу {% #2-coding-practice-weekly-update-job-check-answer %}

Созданное задание должно выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с заданием ниже и внеси изменения: в следующих уроках это задание будет использоваться в таком виде.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/jobs.py
import dagster as dg

trips_by_week = dg.AssetSelection.assets(["trips_by_week"])

weekly_update_job = dg.define_asset_job(
    name="weekly_update_job",
    selection=trips_by_week,
)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Первый job обновляет почти весь граф. Теперь нужен второй — только для trips_by_week, чтобы его можно было обновлять отдельно. Добавь weekly_update_job в defs/jobs.py, передав уже подготовленную выборку trips_by_week в define_asset_job. Не добавляй туда все остальные ассеты.

Сравни с ответом после самостоятельной попытки.

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/jobs.py
import dagster as dg

trips_by_week = dg.AssetSelection.assets(["trips_by_week"])

weekly_update_job = dg.define_asset_job(
    name="weekly_update_job",
    selection=trips_by_week,
)
```

{% /reading_section %}

## Создание расписания {% #3-creating-a-schedule %}

{% reading_section mode="original" %}

Теперь, когда ты знаешь, из чего состоит расписание, создадим его. Для этого воспользуемся классом `ScheduleDefinition`.

Снова используем `dg` для создания каркаса расписаний. Сначала выполни:

```bash
dg scaffold defs dagster.schedule schedules.py
```

Будет создан файл `src/dagster_essentials/defs/schedules.py`, в который можно добавить следующий код расписания:

```python
# src/dagster_essentials/defs/schedules.py
import dagster as dg
from dagster_essentials.defs.jobs import trip_update_job

trip_update_schedule = dg.ScheduleDefinition(
    job=trip_update_job,
    cron_schedule="0 0 5 * *", # every 5th of the month at midnight
)
```

Разберём, что делает этот код:

1. Импортирует класс `ScheduleDefinition`.
2. Импортирует задание `trip_update_job` из модуля `jobs`.
3. Использует `ScheduleDefinition` для создания расписания, которое:
   - Связано с заданием `trip_update_job`.
   - Имеет выражение cron `0 0 5 * *`.

{% /reading_section %}

{% reading_section mode="simple" %}

Job готов, но сам по себе он не запускается по времени. Создай defs/schedules.py через dg scaffold и импортируй trip_update_job. ScheduleDefinition получает job и cron_schedule. Выражение 0 0 5 * * означает полночь пятого числа каждого месяца. Почему не первого?

Источник публикует данные помесячно, поэтому оставляем время на их появление. Обрати внимание: код расписания только описывает момент запуска; оно должно быть загружено и включено.

**Практические материалы**

```bash
dg scaffold defs dagster.schedule schedules.py
```

```python
# src/dagster_essentials/defs/schedules.py
import dagster as dg
from dagster_essentials.defs.jobs import trip_update_job

trip_update_schedule = dg.ScheduleDefinition(
    job=trip_update_job,
    cron_schedule="0 0 5 * *", # every 5th of the month at midnight
)
```

{% /reading_section %}

## Практика: создание weekly_update_schedule {% #4-coding-practice-weekly-update-schedule %}

{% reading_section mode="original" %}

Чтобы закрепить изученное, добавь в `src/dagster_essentials/defs/schedules.py` расписание, которое:

- Называется `weekly_update_schedule`.
- Материализует ассет `trips_by_week`.
- Выполняется каждый понедельник в полночь.

---

### Проверь свою работу {% #4-coding-practice-weekly-update-schedule-check-answer %}

Созданное расписание должно выглядеть примерно как следующий код. Нажми **View answer**, чтобы посмотреть ответ.

**Если есть различия**, сравни свой код с расписанием ниже и внеси изменения: в следующих уроках оно будет использоваться в таком виде.

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/schedules.py
import dagster as dg

from dagster_essentials.defs.jobs import weekly_update_job

weekly_update_schedule = dg.ScheduleDefinition(
    job=weekly_update_job,
    cron_schedule="0 0 * * 1", # every Monday at midnight
)
```

{% /reading_section %}

{% reading_section mode="simple" %}

Теперь сделай отдельное расписание для недельного отчёта. В schedules.py создай weekly_update_schedule, связанный с weekly_update_job. Нужен запуск каждый понедельник в 00:00. Подумай, какие поля cron должны быть нулями, какое поле отвечает за понедельник и где нужны звёздочки.

После этого сравни с ответом.

**Практические материалы**

```python {% obfuscated="true" %}
# src/dagster_essentials/defs/schedules.py
import dagster as dg

from dagster_essentials.defs.jobs import weekly_update_job

weekly_update_schedule = dg.ScheduleDefinition(
    job=weekly_update_job,
    cron_schedule="0 0 * * 1", # every Monday at midnight
)
```

{% /reading_section %}

## Обновление объекта Definitions {% #5-updating-the-definitions-object %}

{% reading_section mode="original" %}

Как и ассеты, расписания и задания загружаются в объект `Definitions` вместе с остальным содержимым модуля. В отличие от ресурсов, требующих сопоставления с конкретными ключами, задания и расписания включаются автоматически.

{% /reading_section %}

{% reading_section mode="simple" %}

Мы добавили два jobs и два schedules в каталог defs. Чтобы Dagster увидел новые объекты, нужно загрузить актуальные Definitions. При используемой в курсе автоматической загрузке не надо вручную перечислять каждый объект. Сохрани файлы и перезагрузи code location, затем проверь наличие обоих jobs и schedules в интерфейсе.

{% /reading_section %}

## Задания и расписания в интерфейсе Dagster {% #6-jobs-schedules-dagster-ui %}

{% reading_section mode="original" %}

Как и другие объекты Dagster (Definitions), задания и расписания можно просматривать и администрировать через интерфейс Dagster. В нём можно узнать, где они используются, а также включать и отключать расписания.

Помимо просмотра и управления заданиями и расписаниями, команда `dg dev` запускает процесс `dagster-daemon`. Это длительно работающий процесс, который, например, проверяет время и определяет, нужно ли выполнить расписание или вычислить сенсор. Подробнее о сенсорах поговорим позже.

Чтобы задания и расписания появились в интерфейсе, **перезагрузи Definitions** перед продолжением.

---

### Задания в интерфейсе

{% table %}

- Открытие списка заданий

---

- {% width="60%" %}
  Чтобы просмотреть задания в интерфейсе, можно:

  - Нажать **Jobs** на боковой панели навигации, или
  - Нажать **Deployment**, выбрать code location, перейти на вкладку **Definitions** и нажать **Jobs** на боковой панели.

  Таблица на вкладке **Jobs** содержит следующие сведения:

  - **Name** — имя задания.
  - **Schedules/sensors** — связанные с заданием расписания и сенсоры, включая состояние их включения.
  - **Latest run** — время последнего запуска задания.
  - **Run history** — история запусков задания.

- ![Вкладка Jobs в интерфейсе Dagster](/images/dagster-essentials/lesson-7/ui-jobs-tab.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр ассетов задания

---

- {% width="60%" %}
  Выбрав конкретное задание, ты увидишь граф ассетов, входящих в него.

- ![Граф ассетов trip_update_job в интерфейсе Dagster](/images/dagster-essentials/lesson-7/ui-trip-update-job-asset-graph.png) {% rowspan=2 %}

{% /table %}

---

### Расписания в интерфейсе

{% table %}

- Открытие списка расписаний

---

- {% width="60%" %}
  Чтобы просмотреть расписания в интерфейсе, можно:

  - Нажать **Automation** на боковой панели навигации, или
  - Нажать **Deployment**, выбрать code location, перейти на вкладку **Definitions** и нажать **Schedules** на боковой панели.

  Таблица на вкладке **Automation** содержит следующие сведения:

  - **Name** — имя расписания с переключателем, показывающим, включено ли оно.
  - **Type** — периодичность расписания.
  - **Target** — задание, запускаемое расписанием.
  - **Last tick** — время последнего тика расписания.
  - **Last run** — время последнего запуска по расписанию.

- ![Вкладка Schedules в интерфейсе Dagster](/images/dagster-essentials/lesson-7/ui-schedules-tab.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр сведений о расписании

---

- {% width="60%" %}
  Чтобы посмотреть историю расписания, нажми на него на вкладке **Schedules**. На странице **Schedule details** отображается история тиков и запусков.

- ![Страница Schedule details в интерфейсе Dagster](/images/dagster-essentials/lesson-7/ui-schedule-details.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Включение и отключение расписаний

---

- {% width="60%" %}
  Чтобы включить или отключить расписание, воспользуйся **переключателем рядом с именем расписания** в верхнем левом углу страницы. Когда расписание включено, отображается также время следующего тика — **Next tick**.

- ![Включённое расписание на странице Schedule details](/images/dagster-essentials/lesson-7/ui-enabled-schedule.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Проверка расписаний

---

- {% width="60%" %}
  Чтобы проверить расписание, нажми **Preview tick result** в верхнем правом углу страницы. Это удобно, когда расписание выполняется редко или нужно убедиться в его корректной работе.

- ![Выделенная кнопка проверки расписания на странице Schedule details](/images/dagster-essentials/lesson-7/ui-test-schedule.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Выбор условного времени вычисления

---

- {% width="60%" %}
  После нажатия кнопки будет предложено выбрать условное время вычисления.

  Нажми **Evaluate**, чтобы выполнить проверку.

- ![Выбор условного времени вычисления](/images/dagster-essentials/lesson-7/ui-mock-evaluation-time.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр результатов проверки расписания

---

- {% width="60%" %}
  После завершения проверки будут показаны результаты вычисления.

- ![Результаты проверки расписания](/images/dagster-essentials/lesson-7/ui-schedule-test-results.png) {% rowspan=2 %}

{% /table %}

---

{% /reading_section %}

{% reading_section mode="simple" %}

Сначала убедимся, что job выбирает правильные ассеты. Открой Jobs в Overview и выбери trip_update_job: в графе не должно быть trips_by_week. Затем перейди на Schedules, открой нужное расписание и посмотри cron, часовой пояс, ближайшие запуски и статус.

Если хочешь, чтобы оно запускалось автоматически, включи переключатель; для работы нужен daemon Dagster. Перед этим проверь расписание через Test Schedule. Задай условное время вычисления, посмотри, какой run будет запрошен. Это способ проверить логику без ожидания наступления реальной даты.

После проверки можно включить расписание и наблюдать тики и запуски отдельно.

**Практические материалы**

{% table %}

- Открытие списка заданий

---

- {% width="60%" %}
  Чтобы просмотреть задания в интерфейсе, можно:

  - Нажать **Jobs** на боковой панели навигации, или
  - Нажать **Deployment**, выбрать code location, перейти на вкладку **Definitions** и нажать **Jobs** на боковой панели.

  Таблица на вкладке **Jobs** содержит следующие сведения:

  - **Name** — имя задания.
  - **Schedules/sensors** — связанные с заданием расписания и сенсоры, включая состояние их включения.
  - **Latest run** — время последнего запуска задания.
  - **Run history** — история запусков задания.

- ![Вкладка Jobs в интерфейсе Dagster](/images/dagster-essentials/lesson-7/ui-jobs-tab.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр ассетов задания

---

- {% width="60%" %}
  Выбрав конкретное задание, ты увидишь граф ассетов, входящих в него.

- ![Граф ассетов trip_update_job в интерфейсе Dagster](/images/dagster-essentials/lesson-7/ui-trip-update-job-asset-graph.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Открытие списка расписаний

---

- {% width="60%" %}
  Чтобы просмотреть расписания в интерфейсе, можно:

  - Нажать **Automation** на боковой панели навигации, или
  - Нажать **Deployment**, выбрать code location, перейти на вкладку **Definitions** и нажать **Schedules** на боковой панели.

  Таблица на вкладке **Automation** содержит следующие сведения:

  - **Name** — имя расписания с переключателем, показывающим, включено ли оно.
  - **Type** — периодичность расписания.
  - **Target** — задание, запускаемое расписанием.
  - **Last tick** — время последнего тика расписания.
  - **Last run** — время последнего запуска по расписанию.

- ![Вкладка Schedules в интерфейсе Dagster](/images/dagster-essentials/lesson-7/ui-schedules-tab.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр сведений о расписании

---

- {% width="60%" %}
  Чтобы посмотреть историю расписания, нажми на него на вкладке **Schedules**. На странице **Schedule details** отображается история тиков и запусков.

- ![Страница Schedule details в интерфейсе Dagster](/images/dagster-essentials/lesson-7/ui-schedule-details.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Включение и отключение расписаний

---

- {% width="60%" %}
  Чтобы включить или отключить расписание, воспользуйся **переключателем рядом с именем расписания** в верхнем левом углу страницы. Когда расписание включено, отображается также время следующего тика — **Next tick**.

- ![Включённое расписание на странице Schedule details](/images/dagster-essentials/lesson-7/ui-enabled-schedule.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Проверка расписаний

---

- {% width="60%" %}
  Чтобы проверить расписание, нажми **Preview tick result** в верхнем правом углу страницы. Это удобно, когда расписание выполняется редко или нужно убедиться в его корректной работе.

- ![Выделенная кнопка проверки расписания на странице Schedule details](/images/dagster-essentials/lesson-7/ui-test-schedule.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Выбор условного времени вычисления

---

- {% width="60%" %}
  После нажатия кнопки будет предложено выбрать условное время вычисления.

  Нажми **Evaluate**, чтобы выполнить проверку.

- ![Выбор условного времени вычисления](/images/dagster-essentials/lesson-7/ui-mock-evaluation-time.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр результатов проверки расписания

---

- {% width="60%" %}
  После завершения проверки будут показаны результаты вычисления.

- ![Результаты проверки расписания](/images/dagster-essentials/lesson-7/ui-schedule-test-results.png) {% rowspan=2 %}

{% /table %}

{% /reading_section %}

[← Урок 6: Ресурсы](/dagster-essentials/lesson-6) · [К оглавлению курса](/dagster-essentials) · [Урок 8: Партиции и backfill →](/dagster-essentials/lesson-8)

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
