from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

SNOWFLAKE_USER_SESSION_CHANNEL_TABLE = Variable.get('SNOWFLAKE_USER_SESSION_CHANNEL_TABLE')
SNOWFLAKE_SESSION_TIMESTAMP_TABLE = Variable.get('SNOWFLAKE_SESSION_TIMESTAMP_TABLE')
SNOWFLAKE_SESSION_DATA_STAGE = Variable.get('SNOWFLAKE_SESSION_DATA_STAGE')
S3_BUCKET_URL = Variable.get('S3_BUCKET_URL')
S3_USER_SESSION_DATA_KEY = Variable.get('S3_USER_SESSION_DATA_KEY')
S3_SESSION_TIMESTAMP_KEY = Variable.get('S3_SESSION_TIMESTAMP_KEY')

def get_snowflake_conn():
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    conn = hook.get_conn()
    return conn.cursor()

@task
def create_tables():
    cursor = get_snowflake_conn()

    create_user_session_channel_table = f"""
        CREATE TABLE IF NOT EXISTS {SNOWFLAKE_USER_SESSION_CHANNEL_TABLE} (
            userId int not NULL,
            sessionId varchar(32) primary key,
            channel varchar(32) default 'direct'  
        );
    """

    create_session_timestamp_table = f"""
        CREATE TABLE IF NOT EXISTS {SNOWFLAKE_SESSION_TIMESTAMP_TABLE} (
            sessionId varchar(32) primary key,
            ts timestamp  
        );
    """

    try:
        cursor.execute(create_user_session_channel_table)
        cursor.execute(create_session_timestamp_table)
    except Exception as e:
        print(e)
        raise e

    cursor.close()

@task
def copy_user_session_data():
    cursor = get_snowflake_conn()

    create_stage = f"""
        CREATE OR REPLACE STAGE {SNOWFLAKE_SESSION_DATA_STAGE}
        url = '{S3_BUCKET_URL}'
        file_format = (type = csv, skip_header = 1, field_optionally_enclosed_by = '"');
    """
    copy_into_user_session_channel = f"""
        COPY INTO {SNOWFLAKE_USER_SESSION_CHANNEL_TABLE}
        FROM @{SNOWFLAKE_SESSION_DATA_STAGE}/{S3_USER_SESSION_DATA_KEY}
    """
    copy_into_session_timestamp = f"""
        COPY INTO {SNOWFLAKE_SESSION_TIMESTAMP_TABLE}
        FROM @{SNOWFLAKE_SESSION_DATA_STAGE}/{S3_SESSION_TIMESTAMP_KEY}
    """

    try:
        cursor.execute(create_stage)
        cursor.execute(copy_into_user_session_channel)
        cursor.execute(copy_into_session_timestamp)
    except Exception as e:
        print(e)
        raise e
    
    cursor.close()

with DAG(
    dag_id='session_data_etl',
    tags=['ETL'],
) as dag:
    create_tables_task = create_tables()
    copy_user_session_data_task = copy_user_session_data()
    create_tables_task >> copy_user_session_data_task
