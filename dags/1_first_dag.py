from airflow.sdk import dag, task

@dag( 
    dag_id="first_dag",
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