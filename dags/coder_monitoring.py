"""
Coder Workspace Monitoring DAG

This DAG monitors Coder workspace and user usage, collecting metrics every 15 minutes.

Learning objectives:
- HTTP operators for API calls
- Python operators for data processing
- XComs for passing data between tasks
- Dynamic task generation
- Error handling and retries
- Email/Slack alerts (optional)

Author: Yang Li
Created: 2026-02-19
"""

from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.models import Variable
from airflow.hooks.base import BaseHook
import json
import logging
from pathlib import Path

# ============================================================================
# CONFIGURATION
# ============================================================================

# Coder API Configuration
# Option 1: Use Airflow Variables (set in UI: Admin → Variables)
# CODER_URL = Variable.get("coder_url", default_var="https://coder.example.com")
# CODER_TOKEN = Variable.get("coder_token")

# Option 2: Use Airflow Connections (set in UI: Admin → Connections, conn_id='coder_api')
# The DAG will fetch from connection if available

# Option 3: Hardcode for testing (NOT recommended for production)
CODER_URL = "https://your-coder-instance.com"  # Change this!
CODER_TOKEN = "your-api-token-here"  # Change this!

# Monitoring Settings
CHECK_INTERVAL = "*/15 * * * *"  # Every 15 minutes
ALERT_THRESHOLD_WORKSPACES = 50  # Alert if more than 50 active workspaces
ALERT_THRESHOLD_CPU = 80  # Alert if avg CPU > 80%
DATA_DIR = "/tmp/coder_metrics"  # Where to store metric data

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def get_coder_credentials():
    """
    Fetch Coder API credentials from Airflow Connection or Variables.
    
    Priority:
    1. Airflow Connection (conn_id='coder_api')
    2. Airflow Variables
    3. Hardcoded values (for testing)
    """
    try:
        # Try to get from Airflow Connection
        conn = BaseHook.get_connection('coder_api')
        
        # Handle cases where host already includes protocol (https://...)
        if conn.host and (conn.host.startswith('http://') or conn.host.startswith('https://')):
            url = conn.host
        elif conn.schema and conn.host:
            url = f"{conn.schema}://{conn.host}"
            if conn.port:
                url = f"{url}:{conn.port}"
        else:
            # Fallback if schema is None but host exists
            url = f"https://{conn.host}" if conn.host else None
            if url and conn.port:
                url = f"{url}:{conn.port}"
        
        token = conn.extra_dejson.get('token') or conn.password
        logging.info(f"Using Coder credentials from Airflow Connection: {url}")
        return url, token
    except Exception as e:
        logging.warning(f"Could not fetch from Connection: {e}")
    
    try:
        # Try Airflow Variables
        url = Variable.get("coder_url")
        token = Variable.get("coder_token")
        logging.info(f"Using Coder credentials from Airflow Variables: {url}")
        return url, token
    except Exception as e:
        logging.warning(f"Could not fetch from Variables: {e}")
    
    # Fall back to hardcoded (for initial testing)
    logging.warning("Using hardcoded Coder credentials - update for production!")
    return CODER_URL, CODER_TOKEN


def fetch_workspaces(**context):
    """
    Fetch all workspaces from Coder API.
    
    Returns workspace data and pushes to XCom for downstream tasks.
    """
    import requests
    
    url, token = get_coder_credentials()
    
    headers = {
        "Coder-Session-Token": token,
        "Accept": "application/json"
    }
    
    logging.info(f"Fetching workspaces from {url}/api/v2/workspaces")
    
    try:
        response = requests.get(
            f"{url}/api/v2/workspaces",
            headers=headers,
            timeout=30
        )
        response.raise_for_status()
        
        workspaces = response.json()
        workspace_count = len(workspaces.get('workspaces', []))
        
        logging.info(f"✅ Fetched {workspace_count} workspaces")
        
        # Push to XCom for next tasks
        context['task_instance'].xcom_push(key='workspaces', value=workspaces)
        context['task_instance'].xcom_push(key='workspace_count', value=workspace_count)
        
        return workspaces
        
    except requests.exceptions.RequestException as e:
        logging.error(f"❌ Failed to fetch workspaces: {e}")
        raise


def fetch_users(**context):
    """
    Fetch all users from Coder API.
    """
    import requests
    
    url, token = get_coder_credentials()
    
    headers = {
        "Coder-Session-Token": token,
        "Accept": "application/json"
    }
    
    logging.info(f"Fetching users from {url}/api/v2/users")
    
    try:
        response = requests.get(
            f"{url}/api/v2/users",
            headers=headers,
            timeout=30
        )
        response.raise_for_status()
        
        users = response.json()
        user_count = len(users.get('users', []))
        
        logging.info(f"✅ Fetched {user_count} users")
        
        # Push to XCom
        context['task_instance'].xcom_push(key='users', value=users)
        context['task_instance'].xcom_push(key='user_count', value=user_count)
        
        return users
        
    except requests.exceptions.RequestException as e:
        logging.error(f"❌ Failed to fetch users: {e}")
        raise


def calculate_metrics(**context):
    """
    Calculate aggregate metrics from workspace and user data.
    
    Pulls data from XCom, processes it, and returns summary metrics.
    """
    import pandas as pd
    
    # Pull data from XCom (pushed by previous tasks)
    ti = context['task_instance']
    workspaces_data = ti.xcom_pull(task_ids='fetch_workspaces', key='workspaces')
    users_data = ti.xcom_pull(task_ids='fetch_users', key='users')
    
    workspaces = workspaces_data.get('workspaces', [])
    users = users_data.get('users', [])
    
    # Calculate metrics
    metrics = {
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'total_workspaces': len(workspaces),
        'total_users': len(users),
        'active_workspaces': sum(1 for ws in workspaces if ws.get('latest_build', {}).get('status') == 'running'),
        'stopped_workspaces': sum(1 for ws in workspaces if ws.get('latest_build', {}).get('status') == 'stopped'),
        'failed_workspaces': sum(1 for ws in workspaces if ws.get('latest_build', {}).get('status') == 'failed'),
    }
    
    # User activity metrics
    active_users = [u for u in users if u.get('status') == 'active']
    metrics['active_users'] = len(active_users)
    metrics['suspended_users'] = len(users) - len(active_users)
    
    # Workspace age analysis
    if workspaces:
        workspace_ages = []
        for ws in workspaces:
            created_at = ws.get('created_at')
            if created_at:
                age_days = (datetime.now(timezone.utc) - datetime.fromisoformat(created_at.replace('Z', '+00:00'))).days
                workspace_ages.append(age_days)
        
        if workspace_ages:
            metrics['avg_workspace_age_days'] = sum(workspace_ages) / len(workspace_ages)
            metrics['oldest_workspace_days'] = max(workspace_ages)
    
    logging.info(f"📊 Calculated metrics: {json.dumps(metrics, indent=2)}")
    
    # Push to XCom
    ti.xcom_push(key='metrics', value=metrics)
    
    return metrics


def save_metrics(**context):
    """
    Save metrics to disk for historical analysis.
    
    Saves both JSON (for detailed data) and CSV (for easy analysis).
    """
    import os
    import csv
    
    ti = context['task_instance']
    metrics = ti.xcom_pull(task_ids='calculate_metrics', key='metrics')
    
    # Ensure data directory exists
    os.makedirs(DATA_DIR, exist_ok=True)
    
    # Save JSON snapshot
    timestamp = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
    json_file = f"{DATA_DIR}/metrics_{timestamp}.json"
    
    with open(json_file, 'w') as f:
        json.dump(metrics, f, indent=2)
    
    logging.info(f"💾 Saved JSON metrics to {json_file}")
    
    # Append to CSV for time-series analysis
    csv_file = f"{DATA_DIR}/metrics_timeseries.csv"
    file_exists = os.path.exists(csv_file)
    
    with open(csv_file, 'a', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=metrics.keys())
        
        if not file_exists:
            writer.writeheader()
        
        writer.writerow(metrics)
    
    logging.info(f"💾 Appended metrics to {csv_file}")
    
    return json_file


def check_thresholds(**context):
    """
    Check if any metrics exceed defined thresholds.
    
    Returns alert status for downstream alerting tasks.
    """
    ti = context['task_instance']
    metrics = ti.xcom_pull(task_ids='calculate_metrics', key='metrics')
    
    alerts = []
    
    # Check workspace threshold
    if metrics.get('active_workspaces', 0) > ALERT_THRESHOLD_WORKSPACES:
        alert = f"⚠️ High workspace count: {metrics['active_workspaces']} (threshold: {ALERT_THRESHOLD_WORKSPACES})"
        alerts.append(alert)
        logging.warning(alert)
    
    # Check failed workspaces
    if metrics.get('failed_workspaces', 0) > 0:
        alert = f"❌ Failed workspaces detected: {metrics['failed_workspaces']}"
        alerts.append(alert)
        logging.warning(alert)
    
    # Check old workspaces (>90 days)
    if metrics.get('oldest_workspace_days', 0) > 90:
        alert = f"🗓️ Very old workspace detected: {metrics['oldest_workspace_days']} days"
        alerts.append(alert)
        logging.warning(alert)
    
    if alerts:
        logging.info(f"🚨 {len(alerts)} alerts triggered")
        ti.xcom_push(key='alerts', value=alerts)
    else:
        logging.info("✅ All metrics within normal thresholds")
    
    return alerts


def send_alert(**context):
    """
    Send alerts via email/Slack if thresholds exceeded.
    
    To enable:
    1. Configure Email: Admin → Connections → smtp_default
    2. Configure Slack: Admin → Connections → slack_default
    3. Uncomment the EmailOperator/SlackOperator in DAG
    """
    ti = context['task_instance']
    alerts = ti.xcom_pull(task_ids='check_thresholds', key='alerts')
    
    if not alerts:
        logging.info("No alerts to send")
        return
    
    alert_message = "\n".join(alerts)
    
    logging.info(f"📧 Would send alert:\n{alert_message}")
    
    # TODO: Implement actual email/Slack sending
    # Use EmailOperator or SlackOperator
    
    return alert_message


# ============================================================================
# DAG DEFINITION
# ============================================================================

# Default arguments for all tasks
default_args = {
    'owner': 'yang',
    'depends_on_past': False,
    'email': ['your-email@example.com'],  # Change this!
    'email_on_failure': False,  # Enable when email configured
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=10),
}

# Create the DAG
with DAG(
    'coder_monitoring',
    default_args=default_args,
    description='Monitor Coder workspace and user usage metrics',
    schedule=CHECK_INTERVAL,  # Every 15 minutes
    start_date=datetime(2026, 2, 19),
    catchup=False,  # Don't backfill historical runs
    tags=['coder', 'monitoring', 'metrics'],
    doc_md=__doc__,  # Use module docstring as DAG docs
) as dag:
    
    # ========================================================================
    # TASK 1: Health Check
    # ========================================================================
    # Optional: Check if Coder API is reachable before proceeding
    # Uncomment if using Airflow Connection
    """
    health_check = HttpSensor(
        task_id='health_check',
        http_conn_id='coder_api',
        endpoint='/api/v2/buildinfo',
        request_params={},
        poke_interval=30,
        timeout=120,
    )
    """
    
    # ========================================================================
    # TASK 2: Fetch Workspaces
    # ========================================================================
    fetch_workspaces_task = PythonOperator(
        task_id='fetch_workspaces',
        python_callable=fetch_workspaces,
    )
    
    # ========================================================================
    # TASK 3: Fetch Users
    # ========================================================================
    fetch_users_task = PythonOperator(
        task_id='fetch_users',
        python_callable=fetch_users,
    )
    
    # ========================================================================
    # TASK 4: Calculate Metrics
    # ========================================================================
    calculate_metrics_task = PythonOperator(
        task_id='calculate_metrics',
        python_callable=calculate_metrics,
    )
    
    # ========================================================================
    # TASK 5: Save Metrics
    # ========================================================================
    save_metrics_task = PythonOperator(
        task_id='save_metrics',
        python_callable=save_metrics,
    )
    
    # ========================================================================
    # TASK 6: Check Thresholds
    # ========================================================================
    check_thresholds_task = PythonOperator(
        task_id='check_thresholds',
        python_callable=check_thresholds,
    )
    
    # ========================================================================
    # TASK 7: Send Alert (if needed)
    # ========================================================================
    send_alert_task = PythonOperator(
        task_id='send_alert',
        python_callable=send_alert,
    )
    
    # ========================================================================
    # TASK DEPENDENCIES
    # ========================================================================
    # Define the workflow order
    
    # Fetch data in parallel
    [fetch_workspaces_task, fetch_users_task] >> calculate_metrics_task
    
    # Process metrics
    calculate_metrics_task >> [save_metrics_task, check_thresholds_task]
    
    # Alert if needed
    check_thresholds_task >> send_alert_task
    
    # Visualization:
    #
    #  fetch_workspaces ─┐
    #                    ├─> calculate_metrics ─┬─> save_metrics
    #  fetch_users ──────┘                      │
    #                                           └─> check_thresholds ─> send_alert
