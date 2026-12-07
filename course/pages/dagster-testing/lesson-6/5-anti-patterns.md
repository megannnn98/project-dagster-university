---
title: 'Урок 6: Антипаттерны, которых следует избегать'
module: 'dagster_testing'
lesson: '6'
readingMode: true
---

# Антипаттерны, которых следует избегать

{% reading_section mode="original" %}

При создании набора тестов распространённые ошибки могут снижать их эффективность или усложнять сопровождение. Вот несколько антипаттернов, на которые стоит обратить внимание.

| Антипаттерн | Более удачный подход |
| ------------ | --------------- |
| Тестирование в production | Используй staging или подменённые ресурсы |
| Нет проверок кроме `success` | Используй `output_for_node()` для проверки результатов |
| Игнорирование изоляции тестов | Каждый тест должен быть независимым |
| Жёстко заданные пути к тестовым данным | Используй фикстуры и относительные пути |
| Отсутствие тестов проверок ассетов | Тестируй проверки как любые другие функции |

## Тестирование в production

Никогда не выполняй тесты на production-системах, если у тебя нет изолированного подмножества с доступом только для чтения. Тестирование в production создаёт риск повреждения данных и может привести к непредвиденным расходам.

**Вместо этого**: используй подменённые ресурсы для модульных тестов и staging-окружения или Docker для интеграционных тестов.

## Проверка только `success`

Тест, проверяющий только `result.success`, не подтверждает, что ассет вернул правильный результат:

```python
# Anti-pattern: Only checks that it ran
def test_my_asset():
    result = dg.materialize(assets=[my_asset])
    assert result.success  # This doesn't test the actual output!
```

**Вместо этого**: используй `output_for_node()`, чтобы проверить соответствие результата ассета ожиданиям:

```python
# Better: Verify the actual output
def test_my_asset():
    result = dg.materialize(assets=[my_asset])
    assert result.success
    assert result.output_for_node("my_asset") == expected_data
```

## Игнорирование изоляции тестов

Тесты, зависящие от общего состояния или порядка выполнения, ненадёжны и сложны в отладке.

**Вместо этого**: каждый тест должен быть полностью независимым. Используй фикстуры для подготовки тестовых данных и последующей очистки.

## Жёстко заданные пути

Жёстко заданные абсолютные пути приводят к сбоям тестов на других машинах или в окружениях CI:

```python
# Anti-pattern: Hardcoded path
def test_data_loading():
    data = load_data("/Users/john/project/data/test.csv")
```

**Вместо этого**: используй относительные пути или фикстуры:

```python
# Better: Use Path relative to the test file
from pathlib import Path

def test_data_loading():
    test_dir = Path(__file__).parent
    data = load_data(test_dir / "data/test.csv")
```

## Отсутствие тестов проверок ассетов

Проверки ассетов содержат логику валидации, в которой могут быть ошибки, как и в любом другом коде. Не предполагай, что они работают правильно только потому, что выглядят простыми.

**Вместо этого**: тестируй проверки ассетов и с корректными, и с некорректными входными данными:

```python
def test_non_negative_check():
    # Test passing case
    result_pass = non_negative(10)
    assert result_pass.passed
    
    # Test failing case
    result_fail = non_negative(-10)
    assert not result_fail.passed
```

## Итоги

Написание хороших тестов требует не только соблюдения лучших практик, но и избегания плохих. Тесты должны быть целенаправленными, изолированными и тщательными. Если сомневаешься, спроси себя: «Обнаружит ли этот тест реальную ошибку в моём коде?» Если нет, тест, возможно, нужно улучшить.

{% /reading_section %}

{% reading_section mode="simple" %}

Не связывай тесты с внутренними деталями реализации и не полагайся на общий изменяемый state. Хороший тест воспроизводим и объясняет, какое поведение сломалось.

**Примеры и практические шаги**

При создании набора тестов распространённые ошибки могут снижать их эффективность или усложнять сопровождение. Вот несколько антипаттернов, на которые стоит обратить внимание.

| Антипаттерн | Более удачный подход |
| ------------ | --------------- |
| Тестирование в production | Используй staging или подменённые ресурсы |
| Нет проверок кроме `success` | Используй `output_for_node()` для проверки результатов |
| Игнорирование изоляции тестов | Каждый тест должен быть независимым |
| Жёстко заданные пути к тестовым данным | Используй фикстуры и относительные пути |
| Отсутствие тестов проверок ассетов | Тестируй проверки как любые другие функции |

## Проверка только `success`

Тест, проверяющий только `result.success`, не подтверждает, что ассет вернул правильный результат:

```python
# Anti-pattern: Only checks that it ran
def test_my_asset():
    result = dg.materialize(assets=[my_asset])
    assert result.success  # This doesn't test the actual output!
```

**Вместо этого**: используй `output_for_node()`, чтобы проверить соответствие результата ассета ожиданиям:

```python
# Better: Verify the actual output
def test_my_asset():
    result = dg.materialize(assets=[my_asset])
    assert result.success
    assert result.output_for_node("my_asset") == expected_data
```

## Жёстко заданные пути

Жёстко заданные абсолютные пути приводят к сбоям тестов на других машинах или в окружениях CI:

```python
# Anti-pattern: Hardcoded path
def test_data_loading():
    data = load_data("/Users/john/project/data/test.csv")
```

**Вместо этого**: используй относительные пути или фикстуры:

```python
# Better: Use Path relative to the test file
from pathlib import Path

def test_data_loading():
    test_dir = Path(__file__).parent
    data = load_data(test_dir / "data/test.csv")
```

## Отсутствие тестов проверок ассетов

**Вместо этого**: тестируй проверки ассетов и с корректными, и с некорректными входными данными:

```python
def test_non_negative_check():
    # Test passing case
    result_pass = non_negative(10)
    assert result_pass.passed
    
    # Test failing case
    result_fail = non_negative(-10)
    assert not result_fail.passed
```

{% /reading_section %}

_Русский перевод оригинального материала Dagster University; текст изменён при переводе._
