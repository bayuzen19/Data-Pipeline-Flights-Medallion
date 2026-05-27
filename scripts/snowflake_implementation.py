import pandas as pd
import snowflake.connector
from airflow.hooks.base import BaseHook

def snowflake_load(**context):
    
    gold_file = context['ti'].xcom_pull(
        key="gold_file",
        task_ids = "gold_layer"
    )
    
    if not gold_file:
        raise ValueError("Gold file path not found in XCom")
    
    execution_date = context['ds_nodash']
    df = pd.read_csv(gold_file)
    
    conn = BaseHook.get_connection("flight_snowflake")
    
    sf_conn = snowflake.connector.connect(
        user=conn.login,
        password=conn.password,
        account=conn.extra_dejson['account'],
        warehouse=conn.extra_dejson.get('warehouse'),
        database="FLIGHTS",
        schema="FLIGHTS_SCHEMA",
        role=conn.extra_dejson.get("role")
    )
    
    merge_sql = """
    MERGE INTO FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE tgt
    USING(
        select
            to_timetamp(%s) as window_start,
            %s as origin_country,
            %s as total_flights,
            %s as avg_velocity,
            %s as on_ground 
    ) src
    on tgt.window_start = src.window_start
    and tgt.origin_country = src.origin_country
    
    when matched then update set
    total_flights = src.total_flights,
    avg_velocity = src.avg_velocity,
    on_ground = src.on_ground,
    load_time = current_timestamp()
    
    when not matched then insert(
        window_start, origin_country,total_flights,avg_velocity,on_ground
    )
    values(
        src.window_start, src.origin_country,src.total_flights,src.avg_velocity,src.on_ground
    )
    """
    
    with sf_conn.cursor() as cursor:
        for _, row in df.iterrows():
            cursor.execute(
                merge_sql,
                (
                    execution_date,
                    row["origin_country"],
                    int(row["total_flights"]),
                    float(row["avg_velocity"]),
                    int(row["on_ground"])
                ),
            )
            
    sf_conn.close()
    