import os
import logging
import time
import socket
import pymssql

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def wait_for_mssql(max_retries=120):
    """Wait for MSSQL server to be listening on port"""
    retries = 0
    mssql_server = os.getenv("MSSQL_SERVER", "localhost")
    mssql_port = int(os.getenv("MSSQL_PORT", "1433"))
    
    while retries < max_retries:
        try:
            # Simple socket connection check
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2)
            result = sock.connect_ex((mssql_server, mssql_port))
            sock.close()
            
            if result == 0:
                logger.info("✓ MSSQL Server is listening on port")
                time.sleep(3)  # Wait for it to fully initialize
                return True
            else:
                raise Exception("Port not open yet")
        except Exception:
            retries += 1
            if retries % 20 == 0:  # Log every 20 retries to reduce spam
                logger.info(f"Waiting for MSSQL... ({retries}/{max_retries})")
            time.sleep(1)
    
    logger.error("✗ MSSQL Server timeout - port never opened")
    return False


def create_database():
    """Create the ETL_db database and infrastructure if it doesn't exist"""
    try:
        mssql_server = os.getenv("MSSQL_SERVER", "localhost")
        mssql_port = int(os.getenv("MSSQL_PORT", "1433"))
        mssql_user = os.getenv("MSSQL_USER", "sa")
        mssql_password = os.getenv("MSSQL_PASSWORD")
        mssql_database = os.getenv("MSSQL_DATABASE", "ETL_db")
        
        # Connect without specifying database - use autocommit mode for CREATE DATABASE
        conn = pymssql.connect(
            server=mssql_server,
            port=mssql_port,
            user=mssql_user,
            password=mssql_password,
            timeout=30,
            autocommit=True
        )
        cursor = conn.cursor()
        
        # Check if database exists
        cursor.execute(f"SELECT name FROM sys.databases WHERE name = '{mssql_database}'")
        db_exists = cursor.fetchone() is not None
        
        if not db_exists:
            cursor.execute(f"CREATE DATABASE [{mssql_database}]")
            logger.info(f"✓ Database '{mssql_database}' created")
        else:
            logger.info(f"✓ Database '{mssql_database}' already exists")
        
        cursor.close()
        conn.close()
        
        # Now connect to the created database to create tables
        conn = pymssql.connect(
            server=mssql_server,
            port=mssql_port,
            user=mssql_user,
            password=mssql_password,
            database=mssql_database,
            timeout=30
        )
        cursor = conn.cursor()
        
        # Create ETL infrastructure table for tracking
        cursor.execute("""
            IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'ETL_Log')
            CREATE TABLE ETL_Log (
                ETL_ID INT PRIMARY KEY IDENTITY(1,1),
                Name VARCHAR(255),
                Designation VARCHAR(255),
                Contact_Number VARCHAR(20),
                Status VARCHAR(50)
            )
        """)
        conn.commit()
        logger.info("✓ ETL_Log table ready")
        
        cursor.close()
        conn.close()
        return True
    except Exception as e:
        logger.error(f"✗ Failed to create database: {e}")
        return False


if __name__ == "__main__":
    logger.info("Waiting for MSSQL Server to be ready...")
    if wait_for_mssql():
        logger.info("✓ MSSQL Server is ready.")
        time.sleep(2)
        if create_database():
            logger.info("✓ Setup complete! MSSQL is ready.")
            exit(0)
        else:
            logger.error("✗ Failed to setup database")
            exit(1)
    else:
        logger.error("✗ Failed to connect to MSSQL")
        exit(1)
