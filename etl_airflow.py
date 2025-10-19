[core]
dags_folder = /home/project/airflow/dags
# import the libraries
from datetime import timedelta
# The DAG object; we'll need this to instantiate a DAG
from airflow.models import DAG
# Operators; you need this to write tasks!
from airflow.operators.bash_operator import BashOperator
# This makes scheduling easy
from airflow.utils.dates import days_ago

#defining DAG arguments
default_args = {
    'owner': 'Nabila Abdessaied',
    'start_date': days_ago(0),
    'email': ['nabila.abdessaied@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': True,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# define the DAG
dag = DAG(
    'ETL_toll_data',
    schedule_interval=timedelta(days=1),
    default_args=default_args,
    description='road traffic data pipeline',    
)

unzip_data = BashOperator(
    task_id='unzip_data',
    bash_command="""
tar -xf /home/project/airflow/dags/finalassignment/tolldata.tar \
-C /home/project/airflow/dags/finalassignment/data
""",
    dag=dag,
)

extract_data_from_cvs = BashOperator(
    task_id='extract_from_cvs',
    bash_command="""
        cut -d"," -f1-4  \
        /home/project/airflow/dags/finalassignment/data/vehicle-data.csv \
        > /home/project/airflow/dags/finalassignment/staging/csv_data.csv
        """,
    dag=dag,
)

extract_data_from_tsv = BashOperator(
    task_id='extract_from_tsv',
    bash_command="""
        tr "\t" "," \
        < /home/project/airflow/dags/finalassignment/data/tollplaza-data.tsv \
        > /home/project/airflow/dags/finalassignment/data/tollplaza_data.cvs
        cut -d"," -f5-7  \
        /home/project/airflow/dags/finalassignment/data/tollplaza_data.cvs \
        > /home/project/airflow/dags/finalassignment/staging/tsv_data.csv
        """,
    dag=dag,
)

extract_data_from_fixed_width = BashOperator(
    task_id='extract_from_fixed_width',
    bash_command="""
        sed 's/^[ \t]*//' /home/project/airflow/dags/finalassignment/data/payment-data.txt \
        | tr -s ' ' ',' \
        > /home/project/airflow/dags/finalassignment/data/transformed_payment.csv
        cut -d" " -f6,7  \
        /home/project/airflow/dags/finalassignment/data/transformed-payment.csv \
        > /home/project/airflow/dags/finalassignment/staging/fixed_width_data.csv
        """,
    dag=dag,
)

consolidate_data = BashOperator(
    task_id='consolidate',
    bash_command="""
        paste /home/project/airflow/dags/finalassignment/staging/csv_data.csv \
        /home/project/airflow/dags/finalassignment/staging/tsv_data.csv \
        /home/project/airflow/dags/finalassignment/staging/fixed_width_data.csv \
        > /home/project/airflow/dags/finalassignment/staging/extracted_data.csv
        """,
    dag=dag,
)

transform_data = BashOperator(
    task_id='transform_data',
    bash_command="""
    awk -F, 'BEGIN {OFS=" "} {$4 = toupper($4); print}' \
    /home/project/airflow/dags/finalassignment/staging/extracted_data.csv \
    > /home/project/airflow/dags/finalassignment/staging/transformed_data.cvs
    """,
    dag=dag,
)

# task pipeline
extract_data_from_cvs >> extract_data_from_tsv >> extract_data_from_fixed_width >> consolidate_data >> transform_data


