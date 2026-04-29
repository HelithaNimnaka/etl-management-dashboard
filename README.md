## 🎯 File Structure

```
c:\Projects\30 - ETL\
├── docker-compose.yml          ← Orchestrates both containers
├── Dockerfile.web              ← Web app container setup
├── requirements.txt            ← Python dependencies
├── .env                        ← Database credentials
├── entrypoint.sh              ← Container startup script
├── setup_mssql.py             ← Initialize MSSQL + tables
├── etl_service.py             ← ETL business logic
└── web_app.py                 ← FastAPI web UI + API
```

## 🚀 Quick Start

**1. Start all services:**
```powershell
docker-compose up --build
```

**2. Access the Web UI:**
```
http://localhost:8000
```

## 🎨 Web UI Features

✅ **Left Panel (MSSQL Tables)** - Click to view & edit  
✅ **Right Panel (PostgreSQL Tables)** - View only  
✅ **Add Row Form** - Insert data to MSSQL tables  
✅ **Run ETL Now** - Execute immediately  
✅ **ETL Schedule** - Set daily run time  
✅ **Live Logs** - Monitor all ETL executions  

## 🔧 Architecture

```
MSSQL Container (1433)
├── Creates: sample_orders, ETL_Jobs, ETL_Logs, ETL_Data_Transfer
└── Runs: Python ETL service

PostgreSQL Container (5432)
└── Receives: Data replicated from MSSQL

FastAPI Web UI (8000)
├── API endpoints for data CRUD
├── HTML dashboard
└── ETL control & monitoring
```

## 📋 Key Features

| Feature | Status |
|---------|--------|
| View MSSQL tables | ✅ Full access |
| Add rows to MSSQL | ✅ Full access |
| View PostgreSQL tables | ✅ Read-only |
| View ETL logs | ✅ Read-only |
| Run ETL immediately | ✅ One-click button |
| Schedule ETL | ✅ Time picker |
| Real-time logs | ✅ Auto-refresh |

## 🔑 Credentials (Docker)

Credentials are stored in `.env` file. Copy `.env.example` to `.env` and update with your own values:

```powershell
cp .env.example .env
```

Do **not** commit `.env` to version control. See `.gitignore` for ignored files.

## 🛑 Stop Services

```powershell
docker-compose down
```

## 🛑 Stop Services and Delete Stored Data

```powershell
docker-compose down -v
```