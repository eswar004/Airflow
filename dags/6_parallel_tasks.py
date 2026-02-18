from airflow.sdk import dag, task

@dag( 
    dag_id="parallel_tasks_dag"
)



def parallel_tasks_dag():
    
    @task.python
    def extract_task(**kwargs):

        print("This is the extract task and fetching the data from the API")
        ti = kwargs['ti']

        extracted_data_dict = { 
            "data_from_src1": [1,2,3,4,5],
            "data_from_src2": [6,7,8,9,10],
            "data_from_src3": [11,12,13,14,15]
        }
        ti.xcom_push(key="extracted_data_from_sources", value=extracted_data_dict)

    @task.python
    def transform_task_1(**kwargs):
        ti = kwargs['ti']
        extracted_data = ti.xcom_pull(key="extracted_data_from_sources" , task_ids="extract_task")["data_from_src1"]

        print("This is the transform task and transforming the data frpom source 1")
        transformed_data_src1= [i*10 for i in extracted_data]
        ti.xcom_push(key="transformed_data_from_src1", value=transformed_data_src1)

    @task.python
    def transform_task_2(**kwargs):
        ti = kwargs['ti']
        extracted_data = ti.xcom_pull(key="extracted_data_from_sources" , task_ids="extract_task")["data_from_src2"]

        print("This is the transform task and transforming the data frpom source 2")
        transformed_data_src2= [i*100 for i in extracted_data]
        ti.xcom_push(key="transformed_data_from_src2", value=transformed_data_src2)     

    @task.python
    def transform_task_3(**kwargs):     
        ti = kwargs['ti']
        extracted_data = ti.xcom_pull(key="extracted_data_from_sources" , task_ids="extract_task")["data_from_src3"]

        print("This is the transform task and transforming the data frpom source 3")
        transformed_data_src3= [i*4 for i in extracted_data]
        ti.xcom_push(key="transformed_data_from_src3", value=transformed_data_src3)
    
    @task.python
    def load_task(**kwargs):
        ti = kwargs['ti']
        transformed_data_src1 = ti.xcom_pull(key="transformed_data_from_src1" , task_ids="transform_task_1")
        transformed_data_src2 = ti.xcom_pull(key="transformed_data_from_src2" , task_ids="transform_task_2")
        transformed_data_src3 = ti.xcom_pull(key="transformed_data_from_src3" , task_ids="transform_task_3")

        print("This is the load task and loading the transformed data into a database")
        final_data = {
            "src1": transformed_data_src1,
            "src2": transformed_data_src2,
            "src3": transformed_data_src3
        }
        print("Final data to be loaded:", final_data)       
        return final_data
    
    extracted_data = extract_task()
    transformed_data_1 = transform_task_1()
    transformed_data_2 = transform_task_2() 
    transformed_data_3 = transform_task_3()
    final_data = load_task()

    extracted_data >> [transformed_data_1, transformed_data_2, transformed_data_3] >> final_data
    # extract_task() >> [transform_task_1(), transform_task_2(), transform_task_3()] >> load_task()

# instantiate the DAG
parallel_tasks_dag()
