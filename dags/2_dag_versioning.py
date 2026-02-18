from airflow.sdk import dag, task

@dag( 
    dag_id="versioned_dag",
    )

def versioned_dag():
    @task.python
    def first_task():
        print("Hello January")

    @task.python 
    def second_task():
        print("Hello February")

    @task.python 
    def third_task():
        print("Hello March- updated")
    
    @task.python
    def fourth_task():
        print("This is a new task added in the versioned DAG by Eswar Kandula - updated")

    
    a = first_task()
    b = second_task()
    c = third_task()
    d = fourth_task()

    a >> b >> c >> d
#     first_task() >> second_task() >> third_task() >> fourth_task()



# instantiate the DAG
versioned_dag()