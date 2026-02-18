from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.events import EventsTimetable

special_dates = EventsTimetable(
    event_dates=[
        datetime(year=2026, month=1, day=1, tz="America/Los_Angeles"),
        datetime(year=2026, month=1, day=12, tz="America/Los_Angeles"),
        datetime(year=2026, month=1, day=26, tz="America/Los_Angeles"),
        datetime(year=2026, month= 1, day=31, tz="America/Los_Angeles"),
    ]
)

@dag(
    schedule=special_dates,
    start_date=datetime(year=2026, month=1, day=1, tz="America/Los_Angeles"),
    catchup=True,
    end_date=datetime(year=2026, month=1, day=31, tz="America/Los_Angeles"),
)
def special_schedules_dag():
    @task.python
    def print_special_date(**kwargs):
        execution_date = kwargs['logical_date']
        print(f"This DAG is running on a special date: {execution_date}")

    print_special_date()

# instantiate the DAG
special_schedules_dag()