from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


with DAG(
    dag_id="postgres_etl_demo",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["etl", "postgres", "marquez"],
) as dag:

    create_source_table = SQLExecuteQueryOperator(
        task_id="create_source_table",
        conn_id="pg_etl",
        sql="""
        CREATE TABLE IF NOT EXISTS source_table (
            id INT PRIMARY KEY,
            name TEXT,
            amount NUMERIC(10,2),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """,
    )

    seed_source_data = SQLExecuteQueryOperator(
        task_id="seed_source_data",
        conn_id="pg_etl",
        sql="""
        TRUNCATE TABLE source_table;

        INSERT INTO source_table (id, name, amount)
        VALUES
            (1, 'alice', 100.50),
            (2, 'bob', 200.75),
            (3, 'charlie', 300.25);
        """,
    )

    create_target_table = SQLExecuteQueryOperator(
        task_id="create_target_table",
        conn_id="pg_etl",
        sql="""
        CREATE TABLE IF NOT EXISTS target_table (
            id INT PRIMARY KEY,
            customer_name TEXT,
            amount NUMERIC(10,2),
            amount_with_tax NUMERIC(10,2),
            etl_loaded_at TIMESTAMP
        );
        """,
    )

    load_target_table = SQLExecuteQueryOperator(
        task_id="load_target_table",
        conn_id="pg_etl",
        sql="""
        TRUNCATE TABLE target_table;

        INSERT INTO target_table (
            id,
            customer_name,
            amount,
            amount_with_tax,
            etl_loaded_at
        )
        SELECT
            id,
            UPPER(name) AS customer_name,
            amount,
            ROUND(amount * 1.10, 2) AS amount_with_tax,
            CURRENT_TIMESTAMP AS etl_loaded_at
        FROM source_table;
        """,
    )

    validate_target = SQLExecuteQueryOperator(
        task_id="validate_target",
        conn_id="pg_etl",
        sql="""
        SELECT COUNT(*) AS total_rows
        FROM target_table;
        """,
    )

    create_source_table >> seed_source_data >> create_target_table >> load_target_table >> validate_target