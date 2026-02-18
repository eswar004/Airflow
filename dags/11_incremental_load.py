from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.interval import CronDataIntervalTimetable

@dag(
    dag_id="first_incremental_load_dag",
    start_date=datetime(year=2026, month=1, day=26, tz="America/Los_Angeles"),
    schedule=CronDataIntervalTimetable("@daily", timezone="America/Los_Angeles" ), # This schedules the DAG to run daily at midnight
    end_date=datetime(year=2026, month=1, day=31, tz="America/Los_Angeles" ), # This sets the end date for the DAG to January 31, 2026
    catchup=True,
    )

def first_incremental_load_dag():
    
    @task.python
    def incremental_data_load(**kwargs):
        data_interval_start = kwargs['data_interval_start']
        data_interval_end = kwargs['data_interval_end']
        print(f"This is an incremental data load task from {data_interval_start} to {data_interval_end}")

    @task.bash
    def incremental_data_process():
        return "echo 'This is an incremental data processing task from {{ data_interval_start }} to {{ data_interval_end }}'"
    
    incremental_data_load() >> incremental_data_process()
# instantiate the DAG
first_incremental_load_dag()