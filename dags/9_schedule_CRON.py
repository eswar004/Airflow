from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.trigger import CronTriggerTimetable


@dag( 
    dag_id="first_schedule_CRON_dag",
    start_date= datetime(year=2026, month= 2, day= 1, tz="America/Los_Angeles"),
    schedule=CronTriggerTimetable("0 9 * * 1-5", timezone="America/Los_Angeles"), # This CRON expression schedules the DAG to run at 9:00 AM every weekday (Monday to Friday)
    # schedule="@daily",
    catchup=True,
    is_paused_upon_creation=True,
    )

def first_dag():
    @task.python
    def first_task():
        print("Hello January")

    @task.python 
    def second_task():
        print("Hello February")

    @task.python 
    def third_task():
        print("Hello March- updated")

    
    a = first_task()
    b = second_task()
    c = third_task()

    a >> b >> c
#     first_task() >> second_task() >> third_task()

# instantiate the DAG
first_dag()