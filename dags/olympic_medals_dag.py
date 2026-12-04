import random
import time

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule


# Configuration
MYSQL_CONN_ID = "goit_mysql_db"
RESULT_TABLE = "olympic_dataset.hw_dag_results"

MEDAL_TYPES = ["Bronze", "Silver", "Gold"]


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 0,
}


dag = DAG(
    dag_id="olympic_medals_dag",
    description="Olympic medal statistics with branching and SQL sensor",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    tags=["homework", "mysql", "olympics"],
)

# Task 1. Create results table

create_table = SQLExecuteQueryOperator(
    task_id="create_table",
    conn_id=MYSQL_CONN_ID,
    sql=f"""
        CREATE TABLE IF NOT EXISTS {RESULT_TABLE} (
            id INT AUTO_INCREMENT PRIMARY KEY,
            medal_type VARCHAR(10) NOT NULL,
            count INT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """,
    dag=dag,
)

# Task 2. Randomly select a medal type

def select_medal():
    medal = random.choice(MEDAL_TYPES)
    print(f"Selected medal: {medal}")
    return medal


pick_medal = PythonOperator(
    task_id="pick_medal",
    python_callable=select_medal,
    dag=dag,
)

# Task 3. Branching based on the selected medal

def choose_medal_task(ti):
    medal = ti.xcom_pull(task_ids="pick_medal")
    print(f"Selected branch: calc_{medal}")
    return f"calc_{medal}"


pick_medal_task = BranchPythonOperator(
    task_id="pick_medal_task",
    python_callable=choose_medal_task,
    dag=dag,
)

# Task 4.1. Calculate Bronze medals

calc_Bronze = SQLExecuteQueryOperator(
    task_id="calc_Bronze",
    conn_id=MYSQL_CONN_ID,
    sql=f"""
        INSERT INTO {RESULT_TABLE}
            (medal_type, count, created_at)
        SELECT 'Bronze', COUNT(*), NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Bronze';
    """,
    dag=dag,
)


# Task 4.2. Calculate Silver medals

calc_Silver = SQLExecuteQueryOperator(
    task_id="calc_Silver",
    conn_id=MYSQL_CONN_ID,
    sql=f"""
        INSERT INTO {RESULT_TABLE}
            (medal_type, count, created_at)
        SELECT 'Silver', COUNT(*), NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Silver';
    """,
    dag=dag,
)


# Task 4.3. Calculate Gold medals

calc_Gold = SQLExecuteQueryOperator(
    task_id="calc_Gold",
    conn_id=MYSQL_CONN_ID,
    sql=f"""
        INSERT INTO {RESULT_TABLE}
            (medal_type, count, created_at)
        SELECT 'Gold', COUNT(*), NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Gold';
    """,
    dag=dag,
)

# Task 5. Generate execution delay

def delay_execution(**context):
    delay = int(context["dag_run"].conf.get("delay", 5))
    print(f"Execution delay: {delay} seconds")
    time.sleep(delay)


generate_delay = PythonOperator(
    task_id="generate_delay",
    python_callable=delay_execution,
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)

# Task 6. Check the freshness of the latest record

check_for_correctness = SqlSensor(
    task_id="check_for_correctness",
    conn_id=MYSQL_CONN_ID,
    sql=f"""
        SELECT COUNT(*)
        FROM (
            SELECT created_at
            FROM {RESULT_TABLE}
            ORDER BY id DESC
            LIMIT 1
        ) AS latest_record
        WHERE created_at >= NOW() - INTERVAL 30 SECOND;
    """,
    poke_interval=5,
    timeout=30,
    mode="poke",
    soft_fail=False,
    dag=dag,
)

# DAG dependencies

create_table >> pick_medal >> pick_medal_task

pick_medal_task >> [calc_Bronze, calc_Silver, calc_Gold]

[calc_Bronze, calc_Silver, calc_Gold] >> generate_delay

generate_delay >> check_for_correctness
