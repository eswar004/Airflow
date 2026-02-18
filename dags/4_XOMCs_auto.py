from airflow.sdk import dag, task

@dag( 
    dag_id="XCOMs_dag_auto"
)

def xcoms_dag_auto():
    @task.python
    def first_task():
        print("This is the first task and fetching the data from the API")
        fetched_data = {"data":[1,2,3,4,5,6,7,8,9,10]}
        return fetched_data
    
    @task.python
    def second_task(data_in):
        print("This is the second task and transforming the data fetched from the API in the first task")
        fetched_data = data_in["data"]
        transformed_data =  fetched_data *2
        transformed_data_dict = {"transf_data": transformed_data}  

        print(f"Processed Data: {transformed_data}")

        return transformed_data_dict
    
    @task.python
    def third_task(transf_data_in):
        print("This is the third task and loading the transformed data into a database")
        final_data = transf_data_in

        return final_data
    
    data_from_first_task = first_task()
    data_from_second_task = second_task(data_from_first_task)
    data_from_third_task = third_task(data_from_second_task)

# instantiate the DAG
xcoms_dag_auto()