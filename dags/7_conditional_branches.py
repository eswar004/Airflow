from airflow.sdk import dag, task

@dag( 
    dag_id="conditional_branches_dag",
)

def conditional_branches_dag():
    
    @task.python
    def extract_task(**kwargs):

        print("This is the extract task and fetching the data from the API")
        ti = kwargs['ti']

        extracted_data_dict = { 
            "data_from_src1": [1,2,3,4,5],
            "data_from_src2": [6,7,8,9,10],
            "data_from_src3": [11,12,13,14,15],
            "weekend_data_flag": False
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


    @task.branch
    def branch_task(**kwargs):
        ti = kwargs['ti']
        weekend_data_flag = ti.xcom_pull(key="extracted_data_from_sources" , task_ids="extract_task")["weekend_data_flag"]

        if weekend_data_flag:
            return "load_task"
        else:
            return "no_load_task"
    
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
    
    @task.python
    def no_load_task(**kwargs):

        print("No load task is executed since the weekend_data_flag is set to False, indicating that the data is not for weekend")
    
    extracted_data = extract_task()
    transformed_data_1 = transform_task_1()
    transformed_data_2 = transform_task_2() 
    transformed_data_3 = transform_task_3()
    load = load_task()
    no_load = no_load_task()

    extracted_data >> [transformed_data_1, transformed_data_2, transformed_data_3] >> branch_task() >> [load, no_load]
    # extract_task() >> [transform_task_1(), transform_task_2(), transform_task_3()] >> branch_task() >> [load_task(), no_load_task()]  

# instantiate the DAG
conditional_branches_dag()

