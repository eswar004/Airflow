from airflow.sdk import dag, task
from pendulum import datetime

@dag( 
    dag_id="first_schedule_presets_dag",
    start_date= datetime(year=2026, month= 2, day= 1, tz="America/Los_Angeles"),
    schedule="@daily",
    catchup=True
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