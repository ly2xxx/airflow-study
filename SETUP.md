# Setup Instructions

## Step-by-Step Guide

### 1. Install Astro CLI

```powershell
# Check if already installed
astro version

# If not installed:
winget install Astronomer.Astro
```

After installation, **restart your terminal** to refresh PATH.

### 2. Initialize Airflow Project

```powershell
cd C:\code\airflow-study

# Initialize Astro project (this creates additional files)
astro dev init
```

This command will create:
- `.astro/` - Astro CLI configuration
- `Dockerfile` - Custom Airflow image
- `airflow_settings.yaml` - Airflow connections/variables
- `.env` - Environment variables
- `.dockerignore` - Docker ignore rules

**Note:** The DAGs and requirements.txt are already created for you!

### 3. Configure Coder API

**Option A: Edit the DAG directly (quick testing)**

Edit `dags/coder_monitoring.py`:
```python
CODER_URL = "https://your-coder-instance.com"
CODER_TOKEN = "your-api-token-here"
```

**Option B: Use Airflow Connections (recommended)**

After starting Airflow:
1. Go to http://localhost:8080
2. Login with `admin`/`admin`
3. Navigate to Admin → Connections
4. Click the `+` button
5. Fill in:
   - **Conn ID:** `coder_api`
   - **Conn Type:** `HTTP` (requires apache-airflow-providers-http>=4.0.0 in requirements.txt, then `astro dev restart`)
   - **Host:** `https://your-coder-instance.com`
   - **Extra:** `{"token": "your-api-token"}`
6. Save

### 4. Start Airflow

```powershell
cd C:\code\airflow-study

# Start all Airflow services
astro dev start
```

**First time?** This will:
- Download Docker images (~2GB)
- Start Postgres database
- Start Airflow webserver
- Start Airflow scheduler
- Initialize Airflow database

**Wait 2-3 minutes** for everything to start.

### 5. Access Airflow UI

Open browser: **http://localhost:8080**

**Login:**
- Username: `admin`
- Password: `admin`

You should see two DAGs:
- ✅ `coder_monitoring` - Your Coder monitoring DAG
- ✅ `example_hello_world` - Simple test DAG

### 6. Test the Setup

#### Test Hello World DAG:

1. In Airflow UI, click on `example_hello_world`
2. Click the ▶️ play button (top right)
3. Click "Trigger DAG"
4. Watch tasks turn green ✅
5. Click on tasks to see logs

#### Test Coder Monitoring DAG:

1. First, configure Coder credentials (see Step 3)
2. Click on `coder_monitoring`
3. Click the ▶️ play button
4. Click "Trigger DAG"
5. Watch the workflow:
   - `fetch_workspaces` and `fetch_users` run in parallel
   - `calculate_metrics` processes the data
   - `save_metrics` and `check_thresholds` run
   - `send_alert` sends notifications if needed

### 7. View Logs

**In Airflow UI:**
- Click on a task square → Click "Log" button

**In Terminal:**
```powershell
# All logs
astro dev logs

# Follow logs (live)
astro dev logs -f

# Specific service
astro dev logs scheduler
astro dev logs webserver
```

### 8. Make Changes

When you edit DAG files:

```powershell
# Airflow auto-detects changes (wait 30-60 seconds)
# Or force refresh:
astro dev restart
```

**No restart needed for:**
- DAG code changes (auto-reload)
- Adding new DAG files

**Restart required for:**
- `requirements.txt` changes
- `Dockerfile` changes
- Environment variable changes

---

## Common Commands

```powershell
# Start Airflow
astro dev start

# Stop Airflow
astro dev stop

# Restart Airflow
astro dev restart

# View logs
astro dev logs

# Access scheduler shell
astro dev bash -s

# Run Airflow CLI
astro dev run dags list
astro dev run dags test coder_monitoring 2026-02-19

# Check Docker containers
docker ps

# Clean up everything
astro dev stop
docker system prune -a
```

---

## Troubleshooting

### "astro: command not found"
- Restart terminal after installation
- Check PATH: `echo $env:PATH` (PowerShell)
- Reinstall: `winget uninstall Astronomer.Astro && winget install Astronomer.Astro`

### "Docker daemon not running"
- Start Docker Desktop
- Verify: `docker ps`

### "Port 8080 already in use"
```powershell
# Find what's using port 8080
netstat -ano | findstr :8080

# Kill the process
taskkill /PID <PID> /F

# Or change Airflow port in .env:
AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8081
```

### DAG not showing in UI
- Wait 30-60 seconds (refresh interval)
- Check syntax: `astro dev run dags test <dag_id>`
- Check logs: `astro dev logs scheduler`
- Verify file is in `dags/` folder

### Import errors in DAG
```powershell
# Add missing package to requirements.txt
echo "package-name==version" >> requirements.txt

# Restart Airflow
astro dev restart
```

### Viewing saved metrics (`/tmp/coder_metrics`)

Metrics are written **inside the scheduler container**, not on your Windows machine.

```powershell
# Find the container name (look for the scheduler or worker)
docker ps
# Shell into it
docker exec -it <container-name> bash

# Then inside the container:
ls /tmp/coder_metrics/
cat /tmp/coder_metrics/metrics_timeseries.csv
```

> ⚠️ `/tmp` is ephemeral — data is lost on `astro dev restart`. To persist metrics, change `DATA_DIR` in the DAG to a mounted volume path.

### Coder API connection fails
- Verify CODER_URL is correct
- Verify CODER_TOKEN is valid
- Check firewall/network access
- View task logs for detailed error

---

## Next Steps

✅ Setup complete!

**Now you can:**
1. 📊 Run the Coder monitoring DAG regularly
2. 🎓 Study the DAG code to learn Airflow patterns
3. 🛠️ Modify the DAG (add more metrics, change schedule)
4. 🚀 Create your own DAGs!

**Learning resources:**
- [Airflow Tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html)
- [Astronomer Learn](https://docs.astronomer.io/learn/)
- [DAG Examples](https://github.com/astronomer/airflow-guides)

---

**Happy Learning! 🚀**
