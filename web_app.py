import os
import pymssql
import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from datetime import datetime
from typing import List, Dict, Any
import logging
from apscheduler.schedulers.background import BackgroundScheduler
from etl_service import etl_service
import atexit

# Setup logging
os.makedirs('/app/logs', exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/app/logs/web_app.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Initialize FastAPI
app = FastAPI(title="ETL Management Dashboard")

# Initialize scheduler
scheduler = BackgroundScheduler()
scheduler.start()

# Shutdown scheduler on exit
atexit.register(lambda: scheduler.shutdown())

# Pydantic models
class NewRow(BaseModel):
    data: Dict[str, Any]

class ScheduleRequest(BaseModel):
    enabled: bool
    hour: int
    minute: int

# Database connection helpers
def get_mssql_connection():
    try:
        # Use pymssql for direct connection (no ODBC drivers needed)
        conn = pymssql.connect(
            server=os.getenv('MSSQL_SERVER', 'localhost'),
            port=int(os.getenv('MSSQL_PORT', '1433')),
            user=os.getenv('MSSQL_USER', 'sa'),
            password=os.getenv('MSSQL_PASSWORD'),
            database=os.getenv('MSSQL_DATABASE', 'ETL_db'),
            timeout=30
        )
        return conn
    except Exception as e:
        logger.error(f"MSSQL connection error: {e}")
        raise

def get_postgres_connection():
    try:
        return psycopg2.connect(
            host=os.getenv('POSTGRES_HOST', 'postgres'),
            port=os.getenv('POSTGRES_PORT', '5432'),
            user=os.getenv('POSTGRES_USER'),
            password=os.getenv('POSTGRES_PASSWORD'),
            database=os.getenv('POSTGRES_DB', 'ETL_db'),
            connect_timeout=30
        )
    except Exception as e:
        logger.error(f"PostgreSQL connection error: {e}")
        raise

# API Endpoints
@app.get("/")
async def root():
    """Serve main dashboard HTML"""
    return HTMLResponse(get_dashboard_html())

@app.get("/api/tables/mssql")
async def get_mssql_tables():
    """Get list of MSSQL tables"""
    try:
        conn = get_mssql_connection()
        cursor = conn.cursor()
        cursor.execute("""
            SELECT TABLE_NAME 
            FROM INFORMATION_SCHEMA.TABLES 
            WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA = 'dbo'
        """)
        tables = [row[0] for row in cursor.fetchall()]
        cursor.close()
        conn.close()
        return {"status": "success", "tables": tables}
    except Exception as e:
        logger.error(f"Error fetching MSSQL tables: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/tables/postgres")
async def get_postgres_tables():
    """Get list of PostgreSQL tables"""
    try:
        conn = get_postgres_connection()
        cursor = conn.cursor()
        cursor.execute("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
        """)
        tables = [row[0] for row in cursor.fetchall()]
        cursor.close()
        conn.close()
        return {"status": "success", "tables": tables}
    except Exception as e:
        logger.error(f"Error fetching PostgreSQL tables: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/data/{server}/{table}")
async def get_table_data(server: str, table: str):
    """Get data from specific table"""
    try:
        if server.lower() == "mssql":
            conn = get_mssql_connection()
            cursor = conn.cursor()
            cursor.execute(f"SELECT * FROM [{table}]")
        elif server.lower() == "postgres":
            conn = get_postgres_connection()
            cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            cursor.execute(f'SELECT * FROM "{table}"')
        else:
            raise HTTPException(status_code=400, detail="Invalid server")
        
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
        
        # Convert rows to list of dicts
        data = []
        for row in rows:
            if isinstance(row, dict):
                data.append(row)
            else:
                data.append(dict(zip(columns, row)))
        
        cursor.close()
        conn.close()
        
        return {
            "status": "success",
            "table": table,
            "columns": columns,
            "rows": data,
            "count": len(data)
        }
    except Exception as e:
        logger.error(f"Error fetching table data: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/data/{table}")
async def add_row_to_mssql(table: str, row: NewRow):
    """Add new row to MSSQL table"""
    try:
        conn = get_mssql_connection()
        cursor = conn.cursor()
        
        # Use only the columns provided in the request data (skip auto-increment IDs)
        columns = [col for col in row.data.keys() if col and not col.endswith('_ID')]
        
        # Prepare insert with only provided columns (use %s for pymssql)
        values = tuple([row.data.get(col) for col in columns])  # Convert to tuple for pymssql
        placeholders = ','.join(['%s' for _ in columns])  # pymssql uses %s, not ?
        col_names = ','.join([f'[{col}]' for col in columns])  # Bracket each column name
        
        insert_sql = f"INSERT INTO [{table}] ({col_names}) VALUES ({placeholders})"
        cursor.execute(insert_sql, values)
        conn.commit()
        
        cursor.close()
        conn.close()
        
        logger.info(f"Added row to MSSQL table {table}: {row.data}")
        return {"status": "success", "message": f"Row added to {table}"}
    except Exception as e:
        logger.error(f"Error adding row: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/etl/run")
async def run_etl(background_tasks: BackgroundTasks):
    """Run ETL immediately"""
    try:
        background_tasks.add_task(etl_service.run_etl)
        logger.info("ETL run initiated from web UI")
        return {"status": "success", "message": "ETL started in background"}
    except Exception as e:
        logger.error(f"Error running ETL: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/etl/schedule")
async def schedule_etl(schedule: ScheduleRequest):
    """Schedule ETL to run at specific time"""
    try:
        # Remove existing job if any
        if scheduler.get_job('etl_scheduled_job'):
            scheduler.remove_job('etl_scheduled_job')
        
        if schedule.enabled:
            scheduler.add_job(
                etl_service.run_etl,
                'cron',
                hour=schedule.hour,
                minute=schedule.minute,
                id='etl_scheduled_job',
                name='Scheduled ETL Job'
            )
            logger.info(f"ETL scheduled for {schedule.hour:02d}:{schedule.minute:02d} daily")
            return {"status": "success", "message": f"ETL scheduled for {schedule.hour:02d}:{schedule.minute:02d}"}
        else:
            logger.info("ETL schedule disabled")
            return {"status": "success", "message": "ETL schedule disabled"}
    except Exception as e:
        logger.error(f"Error scheduling ETL: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/etl/logs")
async def get_etl_logs():
    """Get recent ETL execution logs"""
    try:
        log_file = '/app/logs/etl_service.log'
        logs = []
        
        # Read last 50 lines from log file
        try:
            with open(log_file, 'r') as f:
                all_lines = f.readlines()
                recent_lines = all_lines[-50:] if len(all_lines) > 50 else all_lines
                
                for line in recent_lines:
                    line = line.strip()
                    if line:
                        logs.append({"message": line})
        except FileNotFoundError:
            logs.append({"message": "No logs found yet"})
        
        return {"status": "success", "logs": logs}
    except Exception as e:
        logger.error(f"Error fetching logs: {e}")
        return {"status": "error", "message": str(e), "logs": []}

@app.get("/api/etl/status")
async def get_etl_status():
    """Get ETL logs and schedule status"""
    try:
        conn = get_mssql_connection()
        cursor = conn.cursor()
        
        # Get recent logs
        cursor.execute("""
            SELECT TOP 20 
                log_id, job_id, log_level, message, rows_processed, 
                status, created_at
            FROM dbo.ETL_Logs
            ORDER BY created_at DESC
        """)
        
        logs = []
        for row in cursor.fetchall():
            logs.append({
                "log_id": row[0],
                "job_id": row[1],
                "level": row[2],
                "message": row[3],
                "rows": row[4],
                "status": row[5],
                "timestamp": str(row[6])
            })
        
        cursor.close()
        conn.close()
        
        # Get schedule status
        job = scheduler.get_job('etl_scheduled_job')
        schedule_info = None
        if job:
            trigger = job.trigger
            schedule_info = {
                "enabled": True,
                "schedule": str(trigger)
            }
        
        return {
            "status": "success",
            "logs": logs,
            "schedule": schedule_info
        }
    except Exception as e:
        logger.error(f"Error getting ETL status: {e}")
        raise HTTPException(status_code=500, detail=str(e))

def get_dashboard_html():
    """Return dashboard HTML"""
    return """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>ETL Management Dashboard</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        
        body {
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 20px;
        }
        
        .container {
            max-width: 1400px;
            margin: 0 auto;
        }
        
        header {
            background: white;
            padding: 20px;
            border-radius: 8px;
            margin-bottom: 20px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
        }
        
        h1 {
            color: #333;
            margin-bottom: 10px;
        }
        
        .status-badge {
            display: inline-block;
            padding: 5px 15px;
            border-radius: 20px;
            font-size: 12px;
            font-weight: bold;
            background: #10b981;
            color: white;
        }
        
        .dashboard-grid {
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 20px;
            margin-bottom: 20px;
        }
        
        .panel {
            background: white;
            border-radius: 8px;
            padding: 20px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
        }
        
        .panel h2 {
            color: #333;
            margin-bottom: 15px;
            font-size: 18px;
            border-bottom: 2px solid #667eea;
            padding-bottom: 10px;
        }
        
        .table-list {
            max-height: 300px;
            overflow-y: auto;
        }
        
        .table-item {
            padding: 10px;
            margin: 5px 0;
            background: #f5f5f5;
            border-radius: 4px;
            cursor: pointer;
            border-left: 4px solid transparent;
            transition: all 0.3s ease;
        }
        
        .table-item:hover {
            background: #e8e8e8;
            border-left-color: #667eea;
            transform: translateX(5px);
        }
        
        .table-item.active {
            background: #667eea;
            color: white;
            border-left-color: #764ba2;
        }
        
        .etl-controls {
            display: flex;
            gap: 10px;
            margin-bottom: 20px;
        }
        
        button {
            padding: 10px 20px;
            border: none;
            border-radius: 4px;
            cursor: pointer;
            font-size: 14px;
            font-weight: bold;
            transition: all 0.3s ease;
        }
        
        .btn-primary {
            background: #667eea;
            color: white;
        }
        
        .btn-primary:hover {
            background: #764ba2;
            transform: translateY(-2px);
            box-shadow: 0 4px 12px rgba(102, 126, 234, 0.4);
        }
        
        .btn-success {
            background: #10b981;
            color: white;
        }
        
        .btn-success:hover {
            background: #059669;
            transform: translateY(-2px);
            box-shadow: 0 4px 12px rgba(16, 185, 129, 0.4);
        }
        
        .btn-secondary {
            background: #6b7280;
            color: white;
        }
        
        .btn-secondary:hover {
            background: #4b5563;
        }
        
        .data-view {
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 20px;
            margin-top: 20px;
        }
        
        .table-container {
            background: white;
            border-radius: 8px;
            padding: 20px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
        }
        
        .table-container h3 {
            color: #333;
            margin-bottom: 15px;
            font-size: 16px;
        }
        
        table {
            width: 100%;
            border-collapse: collapse;
            font-size: 13px;
        }
        
        th {
            background: #667eea;
            color: white;
            padding: 10px;
            text-align: left;
            font-weight: bold;
        }
        
        td {
            padding: 10px;
            border-bottom: 1px solid #e5e7eb;
        }
        
        tr:hover {
            background: #f9fafb;
        }
        
        .form-container {
            background: white;
            border-radius: 8px;
            padding: 20px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
            margin-top: 20px;
        }
        
        .form-group {
            margin-bottom: 15px;
        }
        
        label {
            display: block;
            color: #333;
            font-weight: bold;
            margin-bottom: 5px;
        }
        
        input, select {
            width: 100%;
            padding: 10px;
            border: 1px solid #ddd;
            border-radius: 4px;
            font-size: 14px;
        }
        
        input:focus, select:focus {
            outline: none;
            border-color: #667eea;
            box-shadow: 0 0 0 3px rgba(102, 126, 234, 0.1);
        }
        
        .schedule-section {
            background: white;
            border-radius: 8px;
            padding: 20px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
            margin-top: 20px;
        }
        
        .toggle-switch {
            display: flex;
            align-items: center;
            gap: 10px;
        }
        
        .switch {
            position: relative;
            display: inline-block;
            width: 50px;
            height: 24px;
        }
        
        .switch input {
            opacity: 0;
            width: 0;
            height: 0;
        }
        
        .slider {
            position: absolute;
            cursor: pointer;
            top: 0;
            left: 0;
            right: 0;
            bottom: 0;
            background-color: #ccc;
            transition: 0.4s;
            border-radius: 24px;
        }
        
        .slider:before {
            position: absolute;
            content: "";
            height: 18px;
            width: 18px;
            left: 3px;
            bottom: 3px;
            background-color: white;
            transition: 0.4s;
            border-radius: 50%;
        }
        
        input:checked + .slider {
            background-color: #10b981;
        }
        
        input:checked + .slider:before {
            transform: translateX(26px);
        }
        
        .logs-section {
            background: #f5f5f5;
            border-radius: 8px;
            padding: 20px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
            margin-top: 20px;
        }
        
        #etl-logs {
            background: white;
            border: 1px solid #ddd;
            border-radius: 4px;
            padding: 15px;
            max-height: 500px;
            overflow-y: auto;
            font-family: 'Courier New', monospace;
            font-size: 13px;
            line-height: 1.6;
            word-wrap: break-word;
            white-space: pre-wrap;
        }
        
        #etl-logs div {
            margin: 3px 0;
        }
        
        .log-entry {
            padding: 10px;
            margin: 5px 0;
            border-left: 4px solid #ddd;
            border-radius: 4px;
            font-size: 13px;
        }
        
        .log-entry.info {
            border-left-color: #3b82f6;
            background: #eff6ff;
        }
        
        .log-entry.error {
            border-left-color: #ef4444;
            background: #fef2f2;
        }
        
        .log-entry.success {
            border-left-color: #10b981;
            background: #f0fdf4;
        }
        
        .loading {
            display: inline-block;
            width: 12px;
            height: 12px;
            border: 2px solid #f3f3f3;
            border-top: 2px solid #667eea;
            border-radius: 50%;
            animation: spin 1s linear infinite;
            margin-right: 8px;
        }
        
        @keyframes spin {
            0% { transform: rotate(0deg); }
            100% { transform: rotate(360deg); }
        }
        
        .message {
            padding: 10px 15px;
            border-radius: 4px;
            margin-bottom: 15px;
            display: none;
        }
        
        .message.success {
            background: #d1fae5;
            color: #065f46;
            border-left: 4px solid #10b981;
            display: block;
        }
        
        .message.error {
            background: #fee2e2;
            color: #7f1d1d;
            border-left: 4px solid #ef4444;
            display: block;
        }
        
        @media (max-width: 1024px) {
            .dashboard-grid, .data-view {
                grid-template-columns: 1fr;
            }
        }
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1> ETL Management Dashboard</h1>
            <span class="status-badge">● System Online</span>
        </header>
        
        <div class="etl-controls">
            <button class="btn-success" onclick="runETLNow()">▶ Run ETL Now</button>
            <button class="btn-primary" onclick="refreshAll()">🔄 Refresh All</button>
        </div>
        
        <div id="message" class="message"></div>
        
        <div class="dashboard-grid">
            <!-- MSSQL Tables -->
            <div class="panel">
                <h2> MSSQL Tables</h2>
                <div id="mssql-tables" class="table-list">
                    <p style="color: #999; font-size: 13px;">Loading...</p>
                </div>
            </div>
            
            <!-- PostgreSQL Tables -->
            <div class="panel">
                <h2> PostgreSQL Tables</h2>
                <div id="postgres-tables" class="table-list">
                    <p style="color: #999; font-size: 13px;">Loading...</p>
                </div>
            </div>
        </div>
        
        <!-- Data View -->
        <div class="data-view">
            <div class="table-container">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; gap: 15px;">
                    <h3 id="mssql-table-title" style="margin: 0;">Select a MSSQL table...</h3>
                    <button class="btn-success" id="add-row-btn" onclick="showAddRowForm()" style="white-space: nowrap; flex-shrink: 0;">➕ Add Row</button>
                </div>
                <table id="mssql-table">
                    <thead>
                        <tr><th>No data</th></tr>
                    </thead>
                    <tbody></tbody>
                </table>
            </div>
            
            <div class="table-container">
                <h3 id="postgres-table-title">Select a PostgreSQL table...</h3>
                <table id="postgres-table">
                    <thead>
                        <tr><th>No data</th></tr>
                    </thead>
                    <tbody></tbody>
                </table>
            </div>
        </div>
        
        <!-- Add Row Form -->
        <div id="add-row-form" class="form-container" style="display: none;">
            <h3>➕ Add Row to MSSQL Table</h3>
            <div id="form-fields"></div>
            <button class="btn-success" onclick="submitRow()">Save Row</button>
            <button class="btn-secondary" onclick="closeAddRowForm()">Cancel</button>
        </div>
        
        <!-- ETL Schedule -->
        <div class="schedule-section">
            <h3> ETL Schedule</h3>
            <div class="form-group">
                <label>Enable Automatic ETL Execution</label>
                <div class="toggle-switch">
                    <label class="switch">
                        <input type="checkbox" id="schedule-enabled" onchange="updateSchedule()">
                        <span class="slider"></span>
                    </label>
                    <span id="schedule-status">Disabled</span>
                </div>
            </div>
            <div id="schedule-time" style="display: none;">
                <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 10px;">
                    <div class="form-group">
                        <label>Hour (0-23)</label>
                        <input type="number" id="schedule-hour" min="0" max="23" value="2">
                    </div>
                    <div class="form-group">
                        <label>Minute (0-59)</label>
                        <input type="number" id="schedule-minute" min="0" max="59" value="0">
                    </div>
                </div>
                <button class="btn-success" onclick="updateSchedule()">Update Schedule</button>
            </div>
        </div>
        
        <!-- ETL Logs -->
        <div class="logs-section">
            <h3> ETL Execution Logs</h3>
            <div id="etl-logs"></div>
        </div>
    </div>

    <script>
        let selectedMSSQLTable = null;
        let selectedPostgresTable = null;
        let currentTableColumns = [];

        async function loadMSSQLTables() {
            try {
                const response = await fetch('/api/tables/mssql');
                const data = await response.json();
                const container = document.getElementById('mssql-tables');
                container.innerHTML = '';
                
                data.tables.forEach(table => {
                    const div = document.createElement('div');
                    div.className = 'table-item';
                    div.textContent = table;
                    div.onclick = () => loadMSSQLTableData(table);
                    container.appendChild(div);
                });
            } catch (error) {
                showMessage('Error loading MSSQL tables: ' + error.message, 'error');
            }
        }

        async function loadPostgresTables() {
            try {
                const response = await fetch('/api/tables/postgres');
                const data = await response.json();
                const container = document.getElementById('postgres-tables');
                container.innerHTML = '';
                
                data.tables.forEach(table => {
                    const div = document.createElement('div');
                    div.className = 'table-item';
                    div.textContent = table;
                    div.onclick = () => loadPostgresTableData(table);
                    container.appendChild(div);
                });
            } catch (error) {
                showMessage('Error loading PostgreSQL tables: ' + error.message, 'error');
            }
        }

        async function loadMSSQLTableData(table) {
            try {
                selectedMSSQLTable = table;
                
                const response = await fetch(`/api/data/mssql/${table}`);
                const data = await response.json();
                displayTableData('mssql-table', 'mssql-table-title', data);
                
                // Set columns from response
                currentTableColumns = data.columns || [];
                console.log('Loaded columns:', currentTableColumns);
                
                // Make sure button is visible for MSSQL tables
                const addBtn = document.getElementById('add-row-btn');
                addBtn.style.visibility = 'visible';
                addBtn.style.display = 'inline-block';
                
                // Highlight selected table
                document.querySelectorAll('#mssql-tables .table-item').forEach(item => {
                    item.classList.remove('active');
                    if (item.textContent === table) item.classList.add('active');
                });
                
                console.log('Button should be visible now');
            } catch (error) {
                showMessage('Error loading MSSQL table data: ' + error.message, 'error');
            }
        }

        async function loadPostgresTableData(table) {
            try {
                selectedPostgresTable = table;
                const response = await fetch(`/api/data/postgres/${table}`);
                const data = await response.json();
                displayTableData('postgres-table', 'postgres-table-title', data);
                
                // Highlight selected table
                document.querySelectorAll('#postgres-tables .table-item').forEach(item => {
                    item.classList.remove('active');
                    if (item.textContent === table) item.classList.add('active');
                });
            } catch (error) {
                showMessage('Error loading PostgreSQL table data: ' + error.message, 'error');
            }
        }

        function displayTableData(tableId, titleId, data) {
            document.getElementById(titleId).textContent = `${data.table} (${data.count} rows)`;
            const table = document.getElementById(tableId);
            const thead = table.querySelector('thead');
            const tbody = table.querySelector('tbody');
            
            // Clear existing content
            thead.innerHTML = '';
            tbody.innerHTML = '';
            
            if (data.columns.length === 0) {
                thead.innerHTML = '<tr><th>No columns</th></tr>';
                return;
            }
            
            // Create header
            const headerRow = document.createElement('tr');
            data.columns.forEach(col => {
                const th = document.createElement('th');
                th.textContent = col;
                headerRow.appendChild(th);
            });
            thead.appendChild(headerRow);
            
            // Create body
            data.rows.forEach(row => {
                const tr = document.createElement('tr');
                data.columns.forEach(col => {
                    const td = document.createElement('td');
                    td.textContent = row[col] || '';
                    tr.appendChild(td);
                });
                tbody.appendChild(tr);
            });
        }

        function showAddRowButton(table) {
            // Show button for any user table that can be edited
            const tableName = table.toLowerCase();
            
            // Only hide for true system tables
            const isSystemTable = tableName === 'etl_jobs' || 
                                  tableName === 'etl_data_transfer' ||
                                  tableName === 'sys_config' ||
                                  tableName === 'information_schema';
            
            const addBtn = document.getElementById('add-row-btn');
            
            if (!isSystemTable) {
                addBtn.style.display = 'inline-block';
                console.log('Add button shown for table:', table);
            } else {
                addBtn.style.display = 'none';
                console.log('Add button hidden for system table:', table);
            }
        }

        function showAddRowForm() {
            const form = document.getElementById('add-row-form');
            const fieldsContainer = document.getElementById('form-fields');
            
            // Make sure we have columns
            if (!currentTableColumns || currentTableColumns.length === 0) {
                showMessage('No table selected. Please click on a MSSQL table first.', 'error');
                return;
            }
            
            // Create input fields for each column (excluding auto-increment ID fields)
            fieldsContainer.innerHTML = '';
            currentTableColumns.forEach(col => {
                // Skip auto-increment ID columns
                if (col === 'ETL_ID' || col.endsWith('_ID') && col === col.toUpperCase()) {
                    return;
                }
                
                const div = document.createElement('div');
                div.className = 'form-group';
                
                // Create dropdown for Status field, text input for others
                if (col === 'Status') {
                    div.innerHTML = `
                        <label>${col}</label>
                        <select id="field-${col}" required>
                            <option value="">-- Select Status --</option>
                            <option value="Completed">Completed</option>
                            <option value="Pending">Pending</option>
                        </select>
                    `;
                } else {
                    div.innerHTML = `
                        <label>${col}</label>
                        <input type="text" id="field-${col}" placeholder="Enter ${col}" required>
                    `;
                }
                fieldsContainer.appendChild(div);
            });
            
            // Show the form
            form.style.display = 'block';
            form.style.visibility = 'visible';
            console.log('Form displayed with columns (excluding auto-increment fields):', currentTableColumns);
            
            // Scroll to form
            setTimeout(() => {
                form.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
            }, 100);
        }

        function closeAddRowForm() {
            document.getElementById('add-row-form').style.display = 'none';
        }

        async function submitRow() {
            try {
                if (!selectedMSSQLTable) {
                    showMessage('Error: No table selected', 'error');
                    return;
                }
                
                const data = {};
                currentTableColumns.forEach(col => {
                    // Skip auto-increment ID columns
                    if (col === 'ETL_ID' || (col.endsWith('_ID') && col === col.toUpperCase())) {
                        return;
                    }
                    
                    const field = document.getElementById(`field-${col}`);
                    if (field) {
                        data[col] = field.value || null;
                    } else {
                        showMessage(`Error: Field not found for column ${col}`, 'error');
                        throw new Error(`Field not found for column ${col}`);
                    }
                });
                
                const response = await fetch(`/api/data/${selectedMSSQLTable}`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ data })
                });
                
                if (response.ok) {
                    showMessage('Row added successfully!', 'success');
                    loadMSSQLTableData(selectedMSSQLTable);
                    closeAddRowForm();
                } else {
                    const error = await response.json();
                    showMessage('Error: ' + error.detail, 'error');
                }
            } catch (error) {
                showMessage('Error adding row: ' + error.message, 'error');
            }
        }

        let etlRunning = false;
        
        async function runETLNow() {
            const btn = event.target;
            btn.disabled = true;
            btn.innerHTML = '<span class="loading"></span>Running...';
            
            try {
                // Clear previous logs
                const logsDiv = document.getElementById('etl-logs');
                logsDiv.innerHTML = '<div style="color: #0066cc;">ETL execution started...</div>';
                
                // Submit ETL request
                const response = await fetch('/api/etl/run', { method: 'POST' });
                const data = await response.json();
                
                if (!response.ok) {
                    showMessage('Error: ' + data.detail, 'error');
                    btn.disabled = false;
                    btn.innerHTML = '▶ Run ETL Now';
                    return;
                }
                
                showMessage('ETL started in background - monitoring logs...', 'success');
                
                // Poll for completion for up to 5 minutes
                let pollCount = 0;
                const maxPolls = 300; // 5 minutes with 1s intervals
                let completionFound = false;
                
                while (pollCount < maxPolls) {
                    await new Promise(resolve => setTimeout(resolve, 1000)); // Wait 1 second between polls
                    
                    // Fetch and display logs
                    try {
                        const logsResponse = await fetch('/api/etl/logs');
                        const logsData = await logsResponse.json();
                        
                        if (logsResponse.ok && logsData.logs && logsData.logs.length > 0) {
                            // Display logs
                            const logsHtml = logsData.logs
                                .map(log => {
                                    let color = '#333';
                                    if (log.message.includes('FAILED') || log.message.includes('Error')) {
                                        color = '#dc3545';
                                    } else if (log.message.includes('✓') || log.message.includes('SUCCESS')) {
                                        color = '#10b981';
                                    } else if (log.message.includes('===')) {
                                        color = '#0066cc';
                                        return `<div style="color: ${color}; font-weight: bold; margin-top: 10px;">${escapeHtml(log.message)}</div>`;
                                    }
                                    return `<div style="color: ${color};">${escapeHtml(log.message)}</div>`;
                                })
                                .join('');
                            
                            logsDiv.innerHTML = logsHtml;
                            logsDiv.scrollTop = logsDiv.scrollHeight; // Auto-scroll to bottom
                            
                            // Check if ETL completed or failed
                            const lastLog = logsData.logs[logsData.logs.length - 1].message;
                            if (lastLog.includes('ETL COMPLETED')) {
                                completionFound = true;
                                showMessage('ETL execution completed successfully!', 'success');
                                break;
                            } else if (lastLog.includes('ETL FAILED')) {
                                completionFound = true;
                                showMessage('ETL execution failed - see logs above', 'error');
                                break;
                            }
                        }
                    } catch (logError) {
                        console.error('Error loading logs:', logError);
                    }
                    
                    pollCount++;
                }
                
                if (!completionFound) {
                    showMessage('ETL execution timed out - check logs for details', 'warning');
                }
                
            } catch (error) {
                showMessage('Error running ETL: ' + error.message, 'error');
            } finally {
                // Always reset button at the end
                btn.disabled = false;
                btn.innerHTML = '▶ Run ETL Now';
            }
        }
        
        async function loadETLLogs() {
            try {
                const response = await fetch('/api/etl/logs');
                const data = await response.json();
                
                if (response.ok && data.logs) {
                    const logsDiv = document.getElementById('etl-logs');
                    const logsHtml = data.logs
                        .map(log => {
                            let color = '#333';
                            if (log.message.includes('FAILED') || log.message.includes('Error')) {
                                color = '#dc3545';
                            } else if (log.message.includes('✓') || log.message.includes('SUCCESS')) {
                                color = '#10b981';
                            } else if (log.message.includes('===')) {
                                color = '#0066cc';
                                return `<div style="color: ${color}; font-weight: bold; margin-top: 10px;">${escapeHtml(log.message)}</div>`;
                            }
                            return `<div style="color: ${color};">${escapeHtml(log.message)}</div>`;
                        })
                        .join('');
                    
                    logsDiv.innerHTML = logsHtml;
                    logsDiv.scrollTop = logsDiv.scrollHeight; // Auto-scroll to bottom
                    
                    // Check if ETL completed
                    const completedMatch = data.logs.some(log => 
                        log.message.includes('ETL COMPLETED') || 
                        log.message.includes('ETL FAILED')
                    );
                    
                    if (completedMatch) {
                        etlRunning = false;
                        const isFailed = data.logs.some(log => log.message.includes('ETL FAILED'));
                        showMessage(
                            isFailed ? 'ETL execution failed - see logs above' : 'ETL execution completed successfully!',
                            isFailed ? 'error' : 'success'
                        );
                    }
                }
            } catch (error) {
                console.error('Error loading ETL logs:', error);
            }
        }
        
        function escapeHtml(text) {
            const div = document.createElement('div');
            div.textContent = text;
            return div.innerHTML;
        }

        async function updateSchedule() {
            try {
                const enabled = document.getElementById('schedule-enabled').checked;
                const hour = parseInt(document.getElementById('schedule-hour').value);
                const minute = parseInt(document.getElementById('schedule-minute').value);
                
                if (enabled && (hour < 0 || hour > 23 || minute < 0 || minute > 59)) {
                    showMessage('Invalid time values!', 'error');
                    return;
                }
                
                const response = await fetch('/api/etl/schedule', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ enabled, hour, minute })
                });
                
                if (response.ok) {
                    document.getElementById('schedule-time').style.display = enabled ? 'block' : 'none';
                    document.getElementById('schedule-status').textContent = enabled ? 
                        `Scheduled for ${hour.toString().padStart(2, '0')}:${minute.toString().padStart(2, '0')}` : 
                        'Disabled';
                    showMessage('Schedule updated!', 'success');
                } else {
                    const error = await response.json();
                    showMessage('Error: ' + error.detail, 'error');
                }
            } catch (error) {
                showMessage('Error updating schedule: ' + error.message, 'error');
            }
        }

        async function loadETLStatus() {
            try {
                const response = await fetch('/api/etl/status');
                const data = await response.json();
                
                const logsContainer = document.getElementById('etl-logs');
                logsContainer.innerHTML = '';
                
                data.logs.forEach(log => {
                    const div = document.createElement('div');
                    div.className = `log-entry ${log.level.toLowerCase()}`;
                    div.innerHTML = `
                        <strong>${log.status}</strong> - ${log.message}<br>
                        <small>${log.timestamp} (Rows: ${log.rows})</small>
                    `;
                    logsContainer.appendChild(div);
                });
                
                if (data.schedule) {
                    document.getElementById('schedule-enabled').checked = true;
                    document.getElementById('schedule-time').style.display = 'block';
                }
            } catch (error) {
                console.error('Error loading ETL status:', error);
            }
        }

        function showMessage(message, type) {
            const msgDiv = document.getElementById('message');
            msgDiv.textContent = message;
            msgDiv.className = `message ${type}`;
            setTimeout(() => msgDiv.className = 'message', 5000);
        }

        async function refreshAll() {
            await loadMSSQLTables();
            await loadPostgresTables();
            await loadETLStatus();
            showMessage('All data refreshed!', 'success');
        }

        // Initial load
        window.onload = async () => {
            await loadMSSQLTables();
            await loadPostgresTables();
            await loadETLStatus();
        };
    </script>
</body>
</html>
"""

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
