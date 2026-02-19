# Airflow Study Guide - Coder Workspace Monitoring

Complete Apache Airflow learning environment using Astronomer's Astro CLI with a real-world DAG for monitoring Coder workspaces.

## 🚀 Quick Start

### 1. Install Astro CLI

```powershell
# Option A: Using winget (recommended)
winget install Astronomer.Astro

# Option B: Using Chocolatey
choco install astro

# Option C: Manual download
# Visit: https://docs.astronomer.io/astro/cli/install-cli
```

Verify installation:
```powershell
astro version
```

### 2. Initialize Airflow Project

```powershell
cd C:\code\airflow-study

# Initialize Astro project (creates dags/, plugins/, etc.)
astro dev init

# Start local Airflow
astro dev start
```

This will:
- Pull Docker images (Airflow, Postgres, etc.)
- Start Airflow webserver on http://localhost:8080
- Start scheduler, triggerer, and database

**Default credentials:**
- Username: `admin`
- Password: `admin`

### 3. Access Airflow UI

Open browser: http://localhost:8080

You should see the Coder monitoring DAG automatically loaded!

---

## 📁 Project Structure

```
airflow-study/
├── dags/                       # Your DAG files go here
│   ├── coder_monitoring.py     # Coder workspace monitoring DAG
│   └── examples/               # Example DAGs for learning
├── plugins/                    # Custom operators, hooks, sensors
├── include/                    # Helper scripts, SQL, configs
├── requirements.txt            # Python dependencies
├── packages.txt                # System-level dependencies
├── Dockerfile                  # Custom Airflow Docker image
├── .astro/                     # Astro CLI config
└── README.md                   # This file
```

---

## 🎓 Learning Path

### Week 1: Fundamentals
1. **Understand DAGs** - Directed Acyclic Graphs
2. **Tasks & Operators** - Python, Bash, HTTP, Sensors
3. **Scheduling** - Cron expressions, intervals
4. **Dependencies** - `>>`, `<<`, `set_upstream()`

### Week 2: Intermediate
1. **XComs** - Cross-task communication
2. **TaskGroups** - Organize complex DAGs
3. **Sensors** - Wait for conditions
4. **Hooks** - Connect to external systems

### Week 3: Advanced
1. **Custom Operators** - Build reusable components
2. **Dynamic DAGs** - Generate tasks programmatically
3. **Datasets** - Data-aware scheduling
4. **Error Handling** - Retries, callbacks, SLAs

### Week 4: Production
1. **Monitoring & Alerting** - Slack, email notifications
2. **CI/CD** - Deploy DAGs safely
3. **Performance** - Parallelism, pools, queues
4. **Best Practices** - Idempotency, testing, documentation

---

## 🛠️ Useful Commands

```powershell
# Start Airflow
astro dev start

# Stop Airflow
astro dev stop

# Restart (after code changes)
astro dev restart

# View logs
astro dev logs

# Run Airflow CLI commands
astro dev run dags list
astro dev run tasks test coder_monitoring fetch_workspaces 2026-02-19

# Access Airflow scheduler container
astro dev bash -s

# Access Postgres database
astro dev run psql
```

---

## 📊 Coder Monitoring DAG

### What it does:
1. **Fetches workspace data** from Coder API every 15 minutes
2. **Calculates metrics:**
   - Active workspaces
   - Total users
   - CPU/Memory usage
   - Workspace age
3. **Stores data** in CSV/JSON for analysis
4. **Sends alerts** if thresholds exceeded

### Configuration:

Edit `dags/coder_monitoring.py`:

```python
# Coder API settings
CODER_URL = "https://your-coder-instance.com"
CODER_TOKEN = "your-api-token"  # Or use Airflow Connections

# Monitoring settings
CHECK_INTERVAL = "*/15 * * * *"  # Every 15 minutes
ALERT_THRESHOLD_WORKSPACES = 50   # Alert if >50 workspaces
```

### Setup Coder Connection:

**Option 1: Airflow UI**
1. Go to Admin → Connections
2. Add new connection:
   - Conn ID: `coder_api`
   - Conn Type: `HTTP`
   - Host: `https://your-coder-instance.com`
   - Extra: `{"token": "your-api-token"}`

**Option 2: Environment Variable**
```powershell
# In .env file
CODER_URL=https://your-coder-instance.com
CODER_TOKEN=your-api-token
```

---

## 📚 Resources

### Official Docs
- [Airflow Docs](https://airflow.apache.org/docs/)
- [Astronomer Docs](https://docs.astronomer.io/)
- [Astro CLI Reference](https://docs.astronomer.io/astro/cli/reference)

### Learning
- [Airflow Tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html)
- [ETL Best Practices](https://docs.astronomer.io/learn/category/airflow-101)
- [DAG Writing Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)

### Community
- [Airflow Slack](https://apache-airflow-slack.herokuapp.com/)
- [Stack Overflow](https://stackoverflow.com/questions/tagged/airflow)
- [GitHub Issues](https://github.com/apache/airflow/issues)

---

## 🐛 Troubleshooting

### Docker not running
```powershell
# Start Docker Desktop
# Or via CLI:
Start-Service docker
```

### Port 8080 already in use
```powershell
# Check what's using port 8080
netstat -ano | findstr :8080

# Kill the process (replace PID)
taskkill /PID <PID> /F

# Or change Airflow port in .env:
AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8081
```

### DAG not appearing
1. Check `dags/` folder - file must be there
2. Check Airflow logs: `astro dev logs`
3. Verify syntax: `astro dev run dags test coder_monitoring`
4. Refresh UI: Click refresh button or wait 30 seconds

### DAG import errors
```powershell
# Check Python dependencies
astro dev bash
pip list | grep requests

# Add to requirements.txt if missing
echo "requests==2.31.0" >> requirements.txt
astro dev restart
```

---

## 🎯 Next Steps

1. ✅ Install Astro CLI
2. ✅ Initialize project: `astro dev init`
3. ✅ Start Airflow: `astro dev start`
4. 🔧 Configure Coder API credentials
5. 🚀 Trigger `coder_monitoring` DAG manually
6. 📊 View results in Airflow logs/UI
7. 🎓 Explore example DAGs
8. 🛠️ Build your own DAGs!

---

**Happy Airflow Learning! 🚀**
