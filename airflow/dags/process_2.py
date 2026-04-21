from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.datasets import Dataset


SRC = Dataset("postgres://host.docker.internal:5432/marquez?table=source_table_new")
TGT = Dataset("postgres://host.docker.internal:5432/marquez?table=target_table_new")


with DAG(
    dag_id="postgres_etl_dataset_manual",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["etl", "postgres", "marquez"],
) as dag:

    prepare_source = SQLExecuteQueryOperator(
        task_id="prepare_source",
        conn_id="pst_new",
        sql="""
        CREATE TABLE IF NOT EXISTS source_table_new (
            id INT PRIMARY KEY,
            name TEXT,
            amount NUMERIC(10,2)
        );

        DELETE FROM source_table_new;

        INSERT INTO source_table_new (id, name, amount)
        VALUES
            (1, 'alice', 100.50),
            (2, 'bob', 200.75),
            (3, 'charlie', 300.25);
        """,
        outlets=[SRC],
    )

    prepare_target = SQLExecuteQueryOperator(
        task_id="prepare_target",
        conn_id="pst_new",
        sql="""
        CREATE TABLE IF NOT EXISTS target_table_new (
            id INT PRIMARY KEY,
            customer_name TEXT,
            amount NUMERIC(10,2),
            amount_with_tax NUMERIC(10,2)
        );
        """,
    )

    load_target = SQLExecuteQueryOperator(
        task_id="load_target",
        conn_id="pst_new",
        sql="""
        INSERT INTO target_table_new (id, customer_name, amount, amount_with_tax)
        SELECT
            id,
            UPPER(name) AS customer_name,
            amount,
            ROUND(amount * 1.10, 2) AS amount_with_tax
        FROM source_table_new
        ON CONFLICT (id) DO UPDATE
        SET
            customer_name = EXCLUDED.customer_name,
            amount = EXCLUDED.amount,
            amount_with_tax = EXCLUDED.amount_with_tax;
        """,
        inlets=[SRC],
        outlets=[TGT],
    )

    validate_target = SQLExecuteQueryOperator(
        task_id="validate_target",
        conn_id="pst_new",
        sql="SELECT COUNT(*) FROM target_table_new;",
        inlets=[TGT],
    )

    prepare_source >> prepare_target >> load_target >> validate_target