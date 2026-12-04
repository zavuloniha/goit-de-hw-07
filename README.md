# Домашнє завдання №7 — Apache Airflow

## 1. Опис проєкту

Реалізовано DAG для підрахунку кількості олімпійських медалей із використанням Apache Airflow та MySQL. Проєкт виконується локально за допомогою Docker Compose.

## 2. Використані технології

- Apache Airflow 2.10.5
- MySQL 8.0
- Python 3.11
- Docker та Docker Compose
- SQLExecuteQueryOperator
- PythonOperator
- BranchPythonOperator
- SqlSensor

## 3. Джерело даних

Використано датасет athlete_event_results.csv, який містить 316 834 записи. Дані автоматично імпортуються в таблицю olympic_dataset.athlete_event_results під час першого запуску MySQL.

## 4. Структура DAG

- create_table — створення таблиці результатів.
- pick_medal — випадковий вибір типу медалі.
- pick_medal_task — вибір відповідної гілки DAG.
- calc_Bronze — підрахунок бронзових медалей.
- calc_Silver — підрахунок срібних медалей.
- calc_Gold — підрахунок золотих медалей.
- generate_delay — затримка виконання.
- check_for_correctness — перевірка свіжості останнього запису.

## 5. Інструкція запуску

```bash
docker compose build
docker compose up -d
```

Airflow UI: http://localhost:8080

Отримання пароля адміністратора:

```bash
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Логін: admin.

Позитивний сценарій:

```bash
docker compose exec airflow airflow dags trigger olympic_medals_dag --conf '{"delay": 5}'
```

Негативний сценарій:

```bash
docker compose exec airflow airflow dags trigger olympic_medals_dag --conf '{"delay": 35}'
```

Перед запуском необхідно активувати DAG в Airflow UI.

## 6. Результати виконання

| Тип медалі | Кількість |
|---|---:|
| Bronze | 14939 |
| Silver | 14676 |
| Gold | 15072 |

Виконано чотири запуски DAG: три успішні та один із помилкою сенсора при затримці 35 секунд. Перевірено роботу всіх трьох гілок DAG.

## 7. Висновок

Реалізовано всі завдання відповідно до вимог домашньої роботи. Перевірено розгалуження DAG, запис результатів у MySQL, затримку виконання та роботу SQL-сенсора в позитивному й негативному сценаріях.

Скриншоти результатів знаходяться в папці screenshots.