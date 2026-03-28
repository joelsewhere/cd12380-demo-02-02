from airflow.sdk import dag, task
from datetime import datetime
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

@dag(
    schedule=CronDataIntervalTimetable('0 0 * * MON', "America/Chicago"),
    start_date=datetime(2024, 1, 1),
    catchup=True
    )
def data_intervals():

    @task
    def python_filter(logical_date):

        import pandas as pd 
        from pathlib import Path 

        data_path = Path(__file__).parent / 'temperatures.csv'
        df = pd.read_csv(data_path).assign(
            date=lambda x: pd.to_datetime(x.date)
            )

        filter = (
            (df.date >= logical_date) &
            (df.datatype == "TAVG")
        )

        df = df[filter]

        print(df.shape)
        print(df.value.mean())

    sql_filter = SQLExecuteQueryOperator(
        task_id="sql_filter",
        conn_id="temperatures",
        sql="""
            SELECT *
            FROM daily
            WHERE "date" BETWEEN {{ data_interval_start.strftime("%Y-%m-%d") }}
            AND {{ data_interval_end.strftime("%Y-%m-%d") }}
        """
    )
  
    interval_task() >> sql_filter

data_intervals()
