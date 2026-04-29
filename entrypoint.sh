#!/bin/bash
# Wait for services to be ready and initialize database

echo "Waiting for MSSQL to be ready..."
python setup_mssql_simple.py

if [ $? -eq 0 ]; then
    echo "Starting web application..."
    python web_app.py
else
    echo "Setup failed!"
    exit 1
fi
