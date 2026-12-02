# Домашнє завдання №5 — Apache Kafka

## Опис проєкту

Реалізовано систему моніторингу IoT-датчиків з використанням
Apache Kafka та Python. Kafka запущено локально в Docker
у режимі KRaft.

## 1. Створення топіків

Створено три топіки з ідентифікатором mohylna.

![Kafka topics](screenshots/01_topics.png)

## 2. Генерація та відправка даних

Запущено два датчики з різними ID, які генерують випадкові
значення температури та вологості кожні 2 секунди
і відправляють їх у топік mohylna_building_sensors.

![Producers](screenshots/02_producers.png)

## 3. Отримання та фільтрація даних

Реалізовано отримання даних та перевірку порогових значень:

- температура > 40°C;
- вологість < 20% або > 80%.

![Filtering](screenshots/03_filtering.png)

## 4. Відправка сповіщень

Відфільтровані дані відправляються у відповідні топіки:

- mohylna_temperature_alerts;
- mohylna_humidity_alerts.

![Alerts sent](screenshots/04_alerts_sent.png)

## 5. Отримання сповіщень

Реалізовано отримання сповіщень з обох топіків
та виведення інформації на екран.

![Alerts received](screenshots/05_alerts_received_1.png)
![Alerts received](screenshots/05_alerts_received_2.png)

## Інструкція запуску

### 1. Запуск Kafka в Docker

```bash
docker compose up -d
```

### 2. Налаштування Python-середовища

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Створення топіків

```bash
python create_topics.py
```

### 4. Запуск датчиків

У двох окремих терміналах:

```bash
python producer.py
```

### 5. Запуск обробки даних

В окремому терміналі:

```bash
python processor.py
```

### 6. Отримання сповіщень

В окремому терміналі:

```bash
python consumer.py
```

У кожному новому терміналі необхідно активувати .venv.

### 7. Завершення роботи

Зупинити Python-скрипти через Ctrl+C та виконати:

```bash
docker compose stop
```

## Висновок

Реалізовано всі етапи передачі, фільтрації та отримання
даних за допомогою Apache Kafka.
