from airflow.sdk import dag, task

@dag( dag_id = "operators_dag")

def operators_dag():

    @task.python
    def first_task():
        print("This is the first task using PythonOperator")

    @task.python
    def second_task():
        print("This is the second task using PythonOperator")

    @task.bash
    def bash_task():
        print("This is a task using BashOperator")
        return "echo https://airflow.apache.org/docs/apache-airflow/stable/index.html"
    
    a = first_task()
    b = second_task()
    c = bash_task()

    a>> b >> c
    # first_task() >> second_task() >> bash_task()

# instantiate the DAG
operators_dag()