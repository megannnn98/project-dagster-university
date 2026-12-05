---
title: 'Урок 5: Расположения кода в интерфейсе Dagster'
module: 'dagster_essentials'
lesson: '5'
---

# Расположения кода в интерфейсе Dagster

В этом разделе рассмотрим работу с расположениями кода в интерфейсе Dagster.

{% table %}

- Просмотр всех расположений кода

---

- {% width="60%; fixed" %}
  Чтобы просмотреть расположения кода в интерфейсе Dagster, нажми **Deployment** в верхней панели навигации. На вкладке Code locations отображается список расположений кода, их статус, время последнего обновления и другие сведения.

  По умолчанию расположения кода именуются по имени модуля, загружаемого Dagster. В данном случае это `dagster_essentials` — имя каталога (или модуля), содержащего проект.

- ![Вкладка Code locations в интерфейсе Dagster с расположением кода dagster_essentials](/images/dagster-essentials/lesson-5/code-locations-ui.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Просмотр ошибок загрузки расположений кода

---

- {% width="60%; fixed" %}
  Если с расположением кода что-то не так, его статус будет **Failed**.

  Нажми **View Error**, чтобы просмотреть трассировку стека и устранить неполадки.

- ![Статус Failed у расположения кода при возникновении ошибки](/images/dagster-essentials/lesson-5/code-location-error-ui.png) {% rowspan=2 %}

{% /table %}

{% table %}

- Перезагрузка Definitions

---

- {% width="60%; fixed" %}
  При добавлении или изменении объектов в Definitions проекта может потребоваться обновить расположение кода. Перезагрузка Definitions сообщает Dagster, что необходимо загрузить и использовать последнюю сохранённую версию файлов проекта.

  Перезагрузить Definitions через интерфейс можно двумя способами:

  - Перейти в **Deployment > Code locations** и нажать кнопку **Reload** рядом с расположением кода.
  - Перейти на страницу **Global Asset Lineage** и нажать **Reload definitions**.

- ![Кнопка Reload на вкладке Code locations в интерфейсе Dagster](/images/dagster-essentials/lesson-5/code-locations-reload.png) {% rowspan=2 %}

{% /table %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
