import os
import pymssql
import psycopg2
import psycopg2.extras
from datetime import datetime
import logging

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/app/logs/etl_service.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class ETLService:
    def __init__(self):
        self.mssql_server = os.getenv('MSSQL_SERVER', 'localhost')
        self.mssql_port = int(os.getenv('MSSQL_PORT', '1433'))
        self.mssql_user = os.getenv('MSSQL_USER', 'sa')
        self.mssql_password = os.getenv('MSSQL_PASSWORD')
        self.mssql_database = os.getenv('MSSQL_DATABASE', 'ETL_db')
        
        self.postgres_host = os.getenv('POSTGRES_HOST', 'localhost')
        self.postgres_port = int(os.getenv('POSTGRES_PORT', '5432'))
        self.postgres_user = os.getenv('POSTGRES_USER')
        self.postgres_password = os.getenv('POSTGRES_PASSWORD')
        self.postgres_db = os.getenv('POSTGRES_DB', 'ETL_db')

    def connect_mssql(self):
        """Connect to MSSQL Server"""
        try:
            conn = pymssql.connect(
                server=self.mssql_server,
                port=self.mssql_port,
                user=self.mssql_user,
                password=self.mssql_password,
                database=self.mssql_database,
                timeout=30
            )
            logger.info("Connected to MSSQL Server")
            return conn
        except pymssql.Error as e:
            logger.error(f"MSSQL Connection failed: {e}")
            raise

    def connect_postgres(self):
        """Connect to PostgreSQL"""
        try:
            conn = psycopg2.connect(
                host=self.postgres_host,
                port=self.postgres_port,
                user=self.postgres_user,
                password=self.postgres_password,
                database=self.postgres_db,
                connect_timeout=30
            )
            logger.info("Connected to PostgreSQL")
            return conn
        except psycopg2.Error as e:
            logger.error(f"PostgreSQL Connection failed: {e}")
            raise

    def get_table_data(self, mssql_conn, table_name):
        """Get all data from MSSQL table"""
        cursor = mssql_conn.cursor()
        cursor.execute(f"SELECT * FROM {table_name}")
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
        cursor.close()
        return columns, rows

    def create_target_table(self, pg_conn, table_name, columns, rows):
        """Create or recreate table in PostgreSQL"""
        cursor = pg_conn.cursor()
        
        # Drop table if exists
        cursor.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE")
        
        # Infer column types from first row
        column_defs = []
        if rows:
            for col, val in zip(columns, rows[0]):
                if isinstance(val, int):
                    col_type = "INTEGER"
                elif isinstance(val, float):
                    col_type = "FLOAT"
                elif isinstance(val, bool):
                    col_type = "BOOLEAN"
                else:
                    col_type = "TEXT"
                column_defs.append(f"{col} {col_type}")
        else:
            column_defs = [f"{col} TEXT" for col in columns]
        
        create_sql = f"CREATE TABLE {table_name} ({', '.join(column_defs)})"
        cursor.execute(create_sql)
        pg_conn.commit()
        logger.info(f"Created PostgreSQL table: {table_name}")
        cursor.close()

    def insert_data(self, pg_conn, table_name, columns, rows, batch_size=1000):
        """Insert data into PostgreSQL"""
        cursor = pg_conn.cursor()
        
        placeholders = ','.join(['%s'] * len(columns))
        insert_sql = f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES ({placeholders})"
        
        inserted = 0
        for i in range(0, len(rows), batch_size):
            batch = rows[i:i + batch_size]
            cursor.executemany(insert_sql, batch)
            inserted += len(batch)
        
        pg_conn.commit()
        logger.info(f"Inserted {inserted} rows into PostgreSQL table: {table_name}")
        cursor.close()
        return inserted

    def log_etl_job(self, mssql_conn, job_name, status, rows_processed=0, error_msg=None):
        """Log ETL job execution"""
        cursor = mssql_conn.cursor()
        execution_time_ms = int((datetime.now().timestamp() * 1000) % 1000000)
        
        insert_sql = """
        INSERT INTO dbo.ETL_Logs (job_id, log_level, message, rows_processed, status, error_details, created_at)
        VALUES (
            (SELECT job_id FROM dbo.ETL_Jobs WHERE job_name = ?),
            ?,
            ?,
            ?,
            ?,
            ?,
            GETDATE()
        )
        """
        
        log_level = 'ERROR' if status == 'FAILED' else 'INFO'
        message = error_msg if error_msg else f"ETL job {job_name} completed successfully"
        
        cursor.execute(insert_sql, (log_level, message, rows_processed, status, error_msg))
        mssql_conn.commit()
        cursor.close()
        logger.info(f"Logged ETL job: {job_name} - {status}")

    def run_etl(self, source_table='ETL_Log', target_table='etl_log'):
        """Execute full ETL process"""
        try:
            logger.info(f"=== ETL START: {source_table} -> {target_table} ===")
            start_time = datetime.now()
            
            # Connect to both databases
            logger.info("Connecting to MSSQL...")
            mssql_conn = self.connect_mssql()
            logger.info("✓ MSSQL connected")
            
            logger.info("Connecting to PostgreSQL...")
            pg_conn = self.connect_postgres()
            logger.info("✓ PostgreSQL connected")
            
            # Get source data
            logger.info(f"Fetching data from MSSQL table: {source_table}")
            columns, rows = self.get_table_data(mssql_conn, source_table)
            logger.info(f"✓ Read {len(rows)} rows from MSSQL table")
            
            if not rows:
                logger.warning("No rows found in source table - skipping transfer")
                mssql_conn.close()
                pg_conn.close()
                return {
                    "status": "success",
                    "rows_processed": 0,
                    "message": "No data to transfer",
                    "source_table": source_table,
                    "target_table": target_table
                }
            
            # Create target table
            logger.info(f"Creating PostgreSQL table: {target_table}")
            self.create_target_table(pg_conn, target_table, columns, rows)
            logger.info(f"✓ PostgreSQL table created")
            
            # Insert data
            logger.info(f"Inserting {len(rows)} rows into PostgreSQL...")
            inserted = self.insert_data(pg_conn, target_table, columns, rows)
            logger.info(f"✓ Inserted {inserted} rows")
            
            # Close connections
            mssql_conn.close()
            pg_conn.close()
            logger.info("✓ Connections closed")
            
            elapsed = (datetime.now() - start_time).total_seconds()
            logger.info(f"=== ETL COMPLETED: {inserted} rows in {elapsed:.2f}s ===")
            
            return {
                "status": "success",
                "rows_processed": inserted,
                "source_table": source_table,
                "target_table": target_table,
                "elapsed_seconds": elapsed
            }
            
        except Exception as e:
            logger.error(f"=== ETL FAILED: {str(e)} ===")
            try:
                if mssql_conn:
                    mssql_conn.close()
            except:
                pass
            try:
                if pg_conn:
                    pg_conn.close()
            except:
                pass
            return {
                "status": "failed",
                "error": str(e)
            }


# Global ETL service instance
etl_service = ETLService()
