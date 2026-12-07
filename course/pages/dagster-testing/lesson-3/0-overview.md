---
title: 'Урок 3: Обзор'
module: 'dagster_testing'
lesson: '3'
readingMode: true
---

# Обзор

{% reading_section mode="original" %}

В предыдущем уроке ты узнал, что существует множество видов тестирования. В этом уроке мы сосредоточимся на модульных тестах и создании базовых тестов для ассетов Dagster. Рассмотрим различные аспекты написания тестов для ассетов, прежде чем перейти к другим концепциям Dagster.

Тестирование в Dagster опирается на обычные инструменты и методологию Python. Общие знания о тестировании Python пригодятся и в Dagster. Специфика Dagster сводится к эффективному использованию встроенных возможностей тестирования и практическому пониманию того, какие тесты применять в конкретных ситуациях. Если ты впервые пишешь тесты на Python, большая часть материала этого урока будет полезна и за пределами Dagster.

## Дерево решений: куда поместить тест?

При написании теста воспользуйся этим деревом решений, чтобы выбрать подходящий способ тестирования:

```
┌─ I need to test...
│
├─ BUSINESS LOGIC in an asset (calculations, transformations)
│  └─> Direct function test (call the asset function directly)
│
├─ ASSET INTERACTIONS (graph execution, dependencies)
│  └─> Asset graph test with dg.materialize() and mocked resources
│
├─ RESOURCE BEHAVIOR (configs, partitions, IO managers)
│  └─> Asset graph test with build_asset_context()
│
└─ REAL SERVICE CONNECTION or CRITICAL E2E WORKFLOW
   └─> Integration test (use sparingly)
```

**По умолчанию**: начни с прямого тестирования функции. Используй `dg.materialize()` только тогда, когда нужно проверить поведение, специфичное для Dagster. Интеграционные тесты применяй для критических сценариев, в которых поведение mock-объектов может отличаться от реального.

В этом уроке мы рассмотрим прямое тестирование функций и тестирование графа ассетов. Интеграционные тесты рассматриваются в уроке 5.

{% /reading_section %}

{% reading_section mode="simple" %}

Начнём с небольших тестов ассетов. Для этого не обязательно запускать весь Dagster или поднимать базу.

**Примеры и практические шаги**

## Дерево решений: куда поместить тест?

При написании теста воспользуйся этим деревом решений, чтобы выбрать подходящий способ тестирования:

```
┌─ I need to test...
│
├─ BUSINESS LOGIC in an asset (calculations, transformations)
│  └─> Direct function test (call the asset function directly)
│
├─ ASSET INTERACTIONS (graph execution, dependencies)
│  └─> Asset graph test with dg.materialize() and mocked resources
│
├─ RESOURCE BEHAVIOR (configs, partitions, IO managers)
│  └─> Asset graph test with build_asset_context()
│
└─ REAL SERVICE CONNECTION or CRITICAL E2E WORKFLOW
   └─> Integration test (use sparingly)
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
