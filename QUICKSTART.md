# ⚡ Quick Start - 5 Minutes to Running Airflow!

## Prerequisites
- ✅ Docker Desktop installed and running
- ✅ PowerShell terminal

## Step 1: Install Astro CLI (1 minute)
```powershell
winget install Astronomer.Astro
```

**Restart your terminal** after installation!

## Step 2: Initialize Project (30 seconds)
```powershell
cd C:\code\airflow-study
astro dev init
```

Press Enter through all prompts (accept defaults).

## Step 3: Configure Coder API (30 seconds)
Edit `dags\coder_monitoring.py`:

```python
# Line 31-32, change these:
CODER_URL = "https://your-coder-instance.com"  # Your Coder URL
CODER_TOKEN = "your-api-token-here"            # Your Coder API token
```

## Step 4: Start Airflow (2 minutes)
```powershell
astro dev start
```

Wait for "Airflow is ready!" message.

## Step 5: Open Airflow UI (10 seconds)
1. Open browser: **http://localhost:8080**
2. Login: `admin` / `admin`
3. You should see 2 DAGs:
   - `coder_monitoring` - Monitors your Coder workspaces
   - `example_hello_world` - Simple test DAG

## Step 6: Test It! (30 seconds)
1. Click on `example_hello_world`
2. Click the ▶️ play button (top right)
3. Click "Trigger DAG"
4. Watch tasks turn green! ✅

## Step 7: Monitor Coder (30 seconds)
1. Click on `coder_monitoring`
2. Click the ▶️ play button
3. Click "Trigger DAG"
4. Watch it fetch workspace data!

---

## ✅ Done!

You now have:
- ✅ Airflow running locally
- ✅ Coder monitoring DAG collecting metrics every 15 minutes
- ✅ Example DAG for learning

## Next Steps
- 📖 Read `README.md` for full learning guide
- 📋 Check `CHEATSHEET.md` for quick reference
- 🛠️ Modify `coder_monitoring.py` to add more metrics
- 🚀 Create your own DAGs!

## Common Commands
```powershell
astro dev start     # Start Airflow
astro dev stop      # Stop Airflow
astro dev logs      # View logs
astro dev restart   # Restart after changes
```

---

**Need help?** Check `SETUP.md` for detailed troubleshooting.
