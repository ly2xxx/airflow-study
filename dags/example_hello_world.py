"""
Hello World DAG - Airflow Basics

This is the simplest possible DAG to understand Airflow fundamentals.

Learning objectives:
- DAG definition
- Task creation
- Dependencies
- Scheduling

Run this first to verify your Airflow setup works!
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

def print_hello():
    """Simple Python function that prints a message."""
    print("👋 Hello from Airflow!")
    print(f"📅 Current time: {datetime.now()}")
    return "Hello World!"

def print_goodbye():
    """Another simple function."""
    print("👋 Goodbye from Airflow!")
    return "Goodbye!"

# Default arguments
default_args = {
    'owner': 'yang',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# Create the DAG
with DAG(
    'example_hello_world',
    default_args=default_args,
    description='A simple hello world DAG',
    schedule=None,  # Manual trigger only
    start_date=datetime(2026, 2, 19),
    catchup=False,
    tags=['example', 'tutorial'],
) as dag:
    
    # Task 1: Bash task
    task1 = BashOperator(
        task_id='print_date',
        bash_command='date',
    )
    
    # Task 2: Python task
    task2 = PythonOperator(
        task_id='say_hello',
        python_callable=print_hello,
    )
    
    # Task 3: Another Bash task
    task3 = BashOperator(
        task_id='print_system_info',
        bash_command='echo "Running on: $(hostname)" && echo "User: $(whoami)"',
    )
    
    # Task 4: Python task
    task4 = PythonOperator(
        task_id='say_goodbye',
        python_callable=print_goodbye,
    )
    
    # Define task dependencies
    # task1 runs first, then task2 and task3 in parallel, then task4
    task1 >> [task2, task3] >> task4
    
    # Visualization:
    #
    #     task1 (print_date)
    #        |
    #     ┌──┴──┐
    #     │     │
    #  task2  task3
    #  (hello) (info)
    #     │     │
    #     └──┬──┘
    #        |
    #     task4 (goodbye)
