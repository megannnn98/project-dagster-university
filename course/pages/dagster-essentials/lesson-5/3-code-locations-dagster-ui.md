---
title: 'Урок 5: Code locations в интерфейсе Dagster'
module: 'dagster_essentials'
lesson: '5'
readingMode: true
---

# Code locations в интерфейсе Dagster

{% reading_section mode="original" %}

В этом разделе рассмотрим работу с code locations в интерфейсе Dagster.

{% table %}

- Просмотр всех code locations

---

- {% width="60%; fixed" %}
  Чтобы просмотреть code locations в интерфейсе Dagster, нажми **Deployment** в верхней панели навигации. На вкладке Code locations отображается список code locations, их статус, время последнего обновления и другие сведения.

  По умолчанию code locations именуются по имени модуля, загружаемого Dagster. В данном случае это `dagster_essentials` — имя каталога (или модуля), содержащего проект.

- ![Вкладка Code locations в интерфейсе Dagster с code location dagster_essentials](/images/dagster-essentials/lesson-5/code-locations-ui.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр ошибок загрузки code locations

---

- {% width="60%; fixed" %}
  Если с code location что-то не так, его статус будет **Failed**.

  Нажми **View Error**, чтобы просмотреть трассировку стека и устранить неполадки.

- ![Статус Failed у code location при возникновении ошибки](/images/dagster-essentials/lesson-5/code-location-error-ui.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Перезагрузка Definitions

---

- {% width="60%; fixed" %}
  При добавлении или изменении объектов в Definitions проекта может потребоваться обновить code location. Перезагрузка Definitions сообщает Dagster, что необходимо загрузить и использовать последнюю сохранённую версию файлов проекта.

  Перезагрузить Definitions через интерфейс можно двумя способами:

  - Перейти в **Deployment > Code locations** и нажать кнопку **Reload** рядом с code location.
  - Перейти на страницу **Global Asset Lineage** и нажать **Reload definitions**.

- ![Кнопка Reload на вкладке Code locations в интерфейсе Dagster](/images/dagster-essentials/lesson-5/code-locations-reload.png) {% rowspan=2 %}

{% /table %}

{% /reading_section %}

{% reading_section mode="simple" %}

Проверим, увидел ли Dagster наш проект.

1. Открой **Deployment → Code locations**.
2. Найди `dagster_essentials`. Это имя нашего Python-модуля.
3. Посмотри на статус: если загрузка успешна, Dagster смог прочитать Definitions.

![Список code locations](/images/dagster-essentials/lesson-5/code-locations-ui.png)

Если видишь **Failed**, не надо искать ошибку материализации ассета: проблема возникла раньше, при загрузке кода. Нажми **View Error** и прочитай traceback. Например, мог отсутствовать Python-пакет или возникнуть ошибка при импорте модуля.

![Ошибка загрузки code location](/images/dagster-essentials/lesson-5/code-location-error-ui.png)

После изменения Python-кода может понадобиться обновить Definitions. Это можно сделать кнопкой **Reload** около code location или **Reload definitions** на странице **Global Asset Lineage**.

![Перезагрузка code location](/images/dagster-essentials/lesson-5/code-locations-reload.png)

Reload не запускает ассеты заново. Он лишь говорит Dagster перечитать описание проекта. Чтобы получить новые данные, нужно отдельно запустить материализацию.

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
