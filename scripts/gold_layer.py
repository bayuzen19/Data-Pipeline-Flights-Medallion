import pandas as pd
from pathlib import Path

def run_gold_layer(**context):
    silver_file = context['ti'].xcom_pull(
        key="silver_file",
        task_ids = "silver_transform"
    )

    execution_date = context['ds_nodash']
    
    df = pd.read_csv(silver_file)
    
    agg = (
        df.groupby("origin_country")
        .agg(
            total_flights=("icao24","count"),
            avg_velocity=("velocity","mean"),
            on_ground=("on_ground","sum")
        )
        .reset_index()
    )
    
    gold_path = Path(silver_file.replace("silver","gold"))
    gold_path.parent.mkdir(parents=True, exist_ok=True)
    
    #push to xcom
    context["ti"].xcom_push(
        key = "gold_file",
        value = str(gold_path)
    )

    print(f"Gold file created: {gold_path}")
     
    agg.to_csv(gold_path, index=False)
    
    