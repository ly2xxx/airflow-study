# Airflow Cheat Sheet

## 🚀 Astro CLI Commands

```powershell
# Project Management
astro dev init              # Initialize new Airflow project
astro dev start             # Start Airflow locally
astro dev stop              # Stop Airflow
astro dev restart           # Restart Airflow
astro dev kill              # Force stop all containers

# Logs & Debugging
astro dev logs              # View all logs
astro dev logs -f           # Follow logs (live)
astro dev logs scheduler    # Specific service logs
astro dev logs webserver
astro dev logs triggerer

# Shell Access
astro dev bash              # Access scheduler container
astro dev bash -s           # Access scheduler (alias)
astro dev bash -w           # Access webserver
astro dev postgres          # Access Postgres shell

# Airflow CLI (via astro dev run)
astro dev run dags list                           # List all DAGs
astro dev run dags test <dag_id> <exec_date>     # Test DAG
astro dev run tasks list <dag_id>                # List tasks in DAG
astro dev run tasks test <dag_id> <task_id> <date>  # Test specific task

# Upgrade & Cleanup
astro dev upgrade-check     # Check for updates
astro dev upgrade           # Upgrade Astro runtime
```

---

## 📂 Project Structure

```
airflow-study/
├── dags/                   # 🎯 Your DAG files
│   ├── coder_monitoring.py
│   └── example_hello_world.py
├── plugins/                # 🔌 Custom operators/hooks
├── include/                # 📦 Helper files, configs, SQL
├── tests/                  # ✅ DAG tests
├── .astro/                 # ⚙️ Astro CLI config
├── Dockerfile              # 🐳 Custom Airflow image
├── requirements.txt        # 📚 Python dependencies
├── packages.txt            # 📦 OS-level packages
├── airflow_settings.yaml   # 🔑 Connections/Variables
└── .env                    # 🌍 Environment variables
```

---

## 🎯 DAG Basics

### Minimal DAG Structure

```python
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

def my_function():
    print("Hello!")

with DAG(
    dag_id='my_dag',
    start_date=datetime(2026, 2, 19),
    schedule_interval='@daily',
    catchup=False,
) as dag:
    
    task = PythonOperator(
        task_id='my_task',
        python_callable=my_function,
    )
```

### Schedule Intervals

```python
'@once'               # Run once
'@hourly'             # Every hour
'@daily'              # Midnight daily
'@weekly'             # Sunday midnight
'@monthly'            # 1st of month
'0 0 * * *'           # Cron: midnight daily
'*/15 * * * *'        # Cron: every 15 min
None                  # Manual trigger only
```

---

## 🔗 Task Dependencies

```python
# Method 1: Bitshift operators
task1 >> task2        # task1 then task2
task1 << task2        # task2 then task1

# Method 2: set_upstream/downstream
task2.set_upstream(task1)
task1.set_downstream(task2)

# Parallel tasks
task1 >> [task2, task3] >> task4

# Complex
[task1, task2] >> task3 >> [task4, task5]
```

---

## 📊 Common Operators

### PythonOperator
```python
from airflow.operators.python import PythonOperator

def my_func(**context):
    print(context['ds'])  # Execution date
    return "result"

task = PythonOperator(
    task_id='python_task',
    python_callable=my_func,
    provide_context=True,
)
```

### BashOperator
```python
from airflow.operators.bash import BashOperator

task = BashOperator(
    task_id='bash_task',
    bash_command='echo "Hello" && date',
)
```

### HttpOperator
```python
from airflow.providers.http.operators.http import SimpleHttpOperator

task = SimpleHttpOperator(
    task_id='http_task',
    http_conn_id='my_api',
    endpoint='/api/endpoint',
    method='GET',
    headers={"Authorization": "Bearer token"},
)
```

---

## 🔄 XComs (Cross-Task Communication)

### Push data
```python
def task1(**context):
    context['task_instance'].xcom_push(key='my_key', value='my_value')
    # Or just return:
    return "my_value"  # Auto-pushed with key='return_value'
```

### Pull data
```python
def task2(**context):
    ti = context['task_instance']
    value = ti.xcom_pull(task_ids='task1', key='my_key')
    # Or pull return value:
    value = ti.xcom_pull(task_ids='task1')  # Gets 'return_value'
```

---

## 🛠️ Debugging

### Test a DAG
```powershell
# Syntax check
astro dev run dags list-import-errors

# Test entire DAG
astro dev run dags test my_dag 2026-02-19

# Test single task
astro dev run tasks test my_dag my_task 2026-02-19
```

### View Task Logs
```python
# In Airflow UI: Click task → "Log" button

# Via CLI:
astro dev logs scheduler | grep my_task
```

### Common Issues

**DAG not showing:**
- Check syntax: `python dags/my_dag.py`
- Check import errors: `astro dev run dags list-import-errors`

**Task failing:**
- Click task → View logs
- Check XCom values: Admin → XComs
- Test task individually: `astro dev run tasks test ...`

---

## 🔧 Configuration

### Environment Variables (.env)
```bash
AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8080
AIRFLOW__CORE__LOAD_EXAMPLES=False
AIRFLOW__CORE__PARALLELISM=16
```

### Airflow Variables
```python
from airflow.models import Variable

# Set in UI: Admin → Variables
api_key = Variable.get("my_api_key")
api_key = Variable.get("my_api_key", default_var="default_value")
```

### Connections
```python
from airflow.hooks.base import BaseHook

# Set in UI: Admin → Connections
conn = BaseHook.get_connection('my_conn_id')
url = f"{conn.schema}://{conn.host}:{conn.port}"
```

---

## 📅 Date Macros

```python
# In bash_command or templates
{{ ds }}                 # 2026-02-19
{{ ds_nodash }}          # 20260219
{{ execution_date }}     # Full datetime
{{ next_ds }}            # Next day
{{ prev_ds }}            # Previous day
{{ macros.ds_add(ds, 7) }}  # Add 7 days
```

---

## 🎨 Best Practices

✅ **Do:**
- Use meaningful task IDs
- Set retries and timeouts
- Use XComs sparingly (small data only)
- Tag your DAGs
- Document with docstrings
- Make tasks idempotent

❌ **Don't:**
- Use top-level code (runs on import)
- Store large data in XComs (use external storage)
- Create complex Python in DAG file
- Hard-code credentials
- Use dynamic start_date

---

## 📚 Resources

- **Docs:** https://airflow.apache.org/docs/
- **Astronomer:** https://docs.astronomer.io/
- **Slack:** https://apache-airflow-slack.herokuapp.com/
- **Examples:** https://github.com/apache/airflow/tree/main/airflow/example_dags

---

**Quick Reference by Yang Li - 2026-02-19**
