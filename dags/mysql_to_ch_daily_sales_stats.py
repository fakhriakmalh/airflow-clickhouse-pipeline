from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from datetime import datetime
import pandas as pd
import pymysql
import pyarrow.parquet as pq
import pyarrow as pa
import os
from clickhouse_driver import Client
import json
import numpy as np

TABLES = ['products', 'orders', 'order_items']
PARQUET_DIR = '/tmp/parquet_data'

def extract_table_to_parquet(table_name, **kwargs):
    os.makedirs(PARQUET_DIR, exist_ok=True)

    mysql_conn = BaseHook.get_connection("mysql-conn")
    conn = pymysql.connect(
        host=mysql_conn.host,
        user=mysql_conn.login,
        password=mysql_conn.password,
        database=mysql_conn.schema,
        port=mysql_conn.port,
        ssl_disabled=True
    )

    df = pd.read_sql(f"SELECT * FROM {table_name}", conn)
    conn.close()

    table = pa.Table.from_pandas(df)
    pq.write_table(table, f"{PARQUET_DIR}/{table_name}.parquet")

def transform_to_daily_sales_stats(**kwargs):
    # Load all three parquet files
    df_products = pq.read_table(f"{PARQUET_DIR}/products.parquet").to_pandas()
    df_orders = pq.read_table(f"{PARQUET_DIR}/orders.parquet").to_pandas()
    df_order_items = pq.read_table(f"{PARQUET_DIR}/order_items.parquet").to_pandas()

    # Join order_items with orders
    df = df_order_items.merge(df_orders[['id', 'status', 'created_at']], left_on='order_id', right_on='id', suffixes=('', '_order'))

    df_completed = df[df['status'] == 'completed'].copy()
    df_completed['date'] = pd.to_datetime(df_completed['created_at']).dt.date

    daily_stats = df_completed.groupby('date').agg(
        total_orders=('order_id', pd.Series.nunique),
        total_items_sold=('quantity', 'sum'),
        total_revenue=('price', lambda x: (x * df_completed.loc[x.index, 'quantity']).sum()),
        total_cost=('cost_price', lambda x: (x * df_completed.loc[x.index, 'quantity']).sum())
    ).reset_index()

    daily_stats['total_profit'] = daily_stats['total_revenue'] - daily_stats['total_cost']
    daily_stats['average_order_value'] = daily_stats['total_revenue'] / daily_stats['total_orders']

    # Cast for ClickHouse
    daily_stats = daily_stats.astype({
        'total_orders': np.uint32,
        'total_items_sold': np.uint32,
        'total_revenue': np.float64,
        'total_cost': np.float64,
        'total_profit': np.float64,
        'average_order_value': np.float64
    })

    # Save to parquet
    table = pa.Table.from_pandas(daily_stats)
    pq.write_table(table, f"{PARQUET_DIR}/daily_sales_stats.parquet")

def load_parquet_to_clickhouse(table_name='daily_sales_stats', **kwargs):
    file_path = f"{PARQUET_DIR}/{table_name}.parquet"
    if not os.path.exists(file_path):
        return

    table = pq.read_table(file_path)
    df = table.to_pandas()

    if df.empty:
        return

    ch_conn = BaseHook.get_connection("clickhouse-conn")
    extras = json.loads(ch_conn.extra or '{}')

    client = Client(
        host=ch_conn.host,
        port=ch_conn.port,
        user=extras.get("user", ch_conn.login),
        password=extras.get("password", ch_conn.password),
        database=extras.get("database", ch_conn.schema),
    )

    # Truncate before insert
    client.execute(f"TRUNCATE TABLE {table_name}")

    # Insert data
    columns = ', '.join(df.columns)
    values = [tuple(row) for row in df.to_numpy()]
    query = f"INSERT INTO {table_name} ({columns}) VALUES"
    client.execute(query, values)

    os.remove(file_path)

default_args = {
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
}

with DAG(
    dag_id='mysql_to_clickhouse_daily_sales_stats',
    default_args=default_args,
    schedule='0 */6 * * *',
    catchup=False,
    max_active_runs=1,
    tags=['mysql', 'clickhouse'],
) as dag:

    extract_tasks = []
    for table_name in TABLES:
        extract = PythonOperator(
            task_id=f"extract_{table_name}",
            python_callable=extract_table_to_parquet,
            op_kwargs={'table_name': table_name}
        )
        extract_tasks.append(extract)

    transform = PythonOperator(
        task_id="transform_to_daily_sales_stats",
        python_callable=transform_to_daily_sales_stats
    )

    load = PythonOperator(
        task_id="load_daily_sales_stats",
        python_callable=load_parquet_to_clickhouse,
        op_kwargs={'table_name': 'daily_sales_stats'}
    )

    extract_tasks >> transform >> load
