import json
import os
from datetime import datetime, timedelta

import duckdb
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.providers.mysql.hooks.mysql import MySqlHook

DUCKDB_PATH = "/opt/airflow/duckdb_data/support_calls.duckdb"
JSON_DIR = "/opt/airflow/json_data"
WATERMARK_VAR = "last_loaded_call_time"
WATERMARK_DEFAULT = "1970-01-01 00:00:00"


def detect_new_calls(**context):
    watermark = Variable.get(WATERMARK_VAR, default_var=WATERMARK_DEFAULT)

    hook = MySqlHook(mysql_conn_id="mysql_default")
    sql = """
        SELECT id, employee_id, call_time, phone, direction, status
        FROM calls
        WHERE call_time > %s
        ORDER BY call_time
    """
    rows = hook.get_records(sql, parameters=[watermark])

    calls = []
    for row in rows:
        calls.append({
            "id": row[0],
            "employee_id": row[1],
            "call_time": row[2].strftime("%Y-%m-%d %H:%M:%S"),
            "phone": row[3],
            "direction": row[4],
            "status": row[5],
        })

    context["ti"].xcom_push(key="new_calls", value=calls)
    print(f"Found {len(calls)} new calls since {watermark}")


def load_telephony_details(**context):
    calls = context["ti"].xcom_pull(key="new_calls", task_ids="detect_new_calls")
    if not calls:
        print("No new calls, skipping")
        return

    telephony = []
    for call in calls:
        file_path = os.path.join(JSON_DIR, f"call_{call['id']}.json")
        if not os.path.exists(file_path):
            print(f"JSON not found for call {call['id']}, skipping")
            continue

        with open(file_path, "r") as f:
            data = json.load(f)

        if "call_id" not in data or "duration_sec" not in data or "short_description" not in data:
            print(f"Invalid JSON schema for call {call['id']}, skipping")
            continue

        telephony.append(data)

    context["ti"].xcom_push(key="telephony", value=telephony)
    print(f"Loaded telephony data for {len(telephony)} calls")


def transform_and_load_duckdb(**context):
    calls = context["ti"].xcom_pull(key="new_calls", task_ids="detect_new_calls")
    telephony = context["ti"].xcom_pull(key="telephony", task_ids="load_telephony_details")

    if not calls:
        print("No new calls, nothing to load")
        return

    hook = MySqlHook(mysql_conn_id="mysql_default")
    employee_ids = list({c["employee_id"] for c in calls})
    placeholders = ",".join(["%s"] * len(employee_ids))
    emp_rows = hook.get_records(
        f"SELECT id, full_name, team, role FROM employees WHERE id IN ({placeholders})",
        parameters=employee_ids,
    )
    employees = {row[0]: {"full_name": row[1], "team": row[2], "role": row[3]} for row in emp_rows}

    tel_map = {}
    if telephony:
        tel_map = {t["call_id"]: t for t in telephony}

    conn = duckdb.connect(DUCKDB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS support_call_enriched (
            call_id        INTEGER PRIMARY KEY,
            employee_id    INTEGER,
            employee_name  VARCHAR,
            team           VARCHAR,
            role           VARCHAR,
            call_time      TIMESTAMP,
            phone          VARCHAR,
            direction      VARCHAR,
            status         VARCHAR,
            duration_sec   INTEGER,
            short_description VARCHAR
        )
    """)

    call_ids = [c["id"] for c in calls]
    conn.execute(
        f"DELETE FROM support_call_enriched WHERE call_id IN ({','.join(['?'] * len(call_ids))})",
        call_ids,
    )

    max_call_time = None
    for call in calls:
        emp = employees.get(call["employee_id"], {})
        tel = tel_map.get(call["id"], {})

        conn.execute(
            """INSERT INTO support_call_enriched
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            [
                call["id"],
                call["employee_id"],
                emp.get("full_name"),
                emp.get("team"),
                emp.get("role"),
                call["call_time"],
                call["phone"],
                call["direction"],
                call["status"],
                tel.get("duration_sec"),
                tel.get("short_description"),
            ],
        )

        if max_call_time is None or call["call_time"] > max_call_time:
            max_call_time = call["call_time"]

    conn.close()

    if max_call_time:
        Variable.set(WATERMARK_VAR, max_call_time)
        print(f"Watermark updated to {max_call_time}")

    print(f"Loaded {len(calls)} records into DuckDB")


with DAG(
    dag_id="support_calls_enrichment",
    start_date=datetime(2024, 1, 1),
    schedule="0 * * * *",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
) as dag:

    t1 = PythonOperator(task_id="detect_new_calls", python_callable=detect_new_calls)
    t2 = PythonOperator(task_id="load_telephony_details", python_callable=load_telephony_details)
    t3 = PythonOperator(task_id="transform_and_load_duckdb", python_callable=transform_and_load_duckdb)

    t1 >> t2 >> t3
