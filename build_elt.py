from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import logging

SNOWFLAKE_SESSION_SUMMARY_TABLE = Variable.get('SNOWFLAKE_SESSION_SUMMARY_TABLE')
SNOWFLAKE_USER_SESSION_CHANNEL_TABLE = Variable.get('SNOWFLAKE_USER_SESSION_CHANNEL_TABLE')
SNOWFLAKE_SESSION_TIMESTAMP_TABLE = Variable.get('SNOWFLAKE_SESSION_TIMESTAMP_TABLE')


def get_snowflake_conn():
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    conn = hook.get_conn()
    return conn.cursor()

@task
def create_session_summary(schema):
    cursor = get_snowflake_conn()

    create_temp_session_summary_table = f"""
        create or replace table {schema}.temp_{SNOWFLAKE_SESSION_SUMMARY_TABLE} as
        select u.*, s.ts
        from {SNOWFLAKE_USER_SESSION_CHANNEL_TABLE} u
        join {SNOWFLAKE_SESSION_TIMESTAMP_TABLE} s
        on u.sessionId = s.sessionId;
    """
    primary_key_count = f"""
        select sessionId, count(1) as count
        from {schema}.temp_{SNOWFLAKE_SESSION_SUMMARY_TABLE}
        group by sessionId
        order by count desc
        limit 1;
    """
    create_session_summary_table = f"""
        create table if not exists {schema}.{SNOWFLAKE_SESSION_SUMMARY_TABLE} as
        select * from {schema}.temp_{SNOWFLAKE_SESSION_SUMMARY_TABLE}
        where 1=0;
    """
    swap_session_summary_table = f"""
        alter table {schema}.{SNOWFLAKE_SESSION_SUMMARY_TABLE} swap with {schema}.temp_{SNOWFLAKE_SESSION_SUMMARY_TABLE};
    """

    try:
        cursor.execute(create_temp_session_summary_table)

        cursor.execute(primary_key_count)
        result = cursor.fetchone()
        print(result)
        if result[1] > 1:
            logging.fatal('Primary key duplication detected.')
            raise Exception('Primary key duplication detected.')

        cursor.execute(create_session_summary_table)
        cursor.execute(swap_session_summary_table)
    except Exception as e:
        print(e)
        raise e
    cursor.close()

with DAG(
    dag_id='build_elt',
    start_date=datetime(2025, 10, 25),
    schedule='0 2 * * *',
    tags=['ELT'],
    catchup=False
) as dag:
    create_session_summary_task = create_session_summary('analytics')

