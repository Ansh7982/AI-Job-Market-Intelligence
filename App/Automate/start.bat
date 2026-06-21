@echo off
echo Starting AI Job Market Intelligence Platform...

:: Step 1 - Activate venv
call .venv\Scripts\activate.bat

:: Step 2 - Set Hadoop
set HADOOP_HOME=C:\hadoop
set PATH=%PATH%;C:\hadoop\bin

:: Step 3 - Start Docker containers
echo Starting Docker containers...
docker-compose up -d
timeout /t 15 /nobreak

:: Step 4 - Start Producer in new terminal
echo Starting Kafka Producer...
start "Producer" cmd /k ".venv\Scripts\python.exe App/producer/job_producer.py"

:: Step 5 - Wait for producer to connect
timeout /t 5 /nobreak

:: Step 6 - Start Spark in new terminal
echo Starting Spark Streaming...
start "Spark" cmd /k ".venv\Scripts\python.exe App/spark/streaming_job.py"

:: Step 7 - Wait for Spark to initialize
timeout /t 30 /nobreak

:: Step 8 - Start Streamlit in new terminal
echo Starting Streamlit...
start "Streamlit" cmd /k ".venv\Scripts\python.exe -m streamlit run App/streamlit/app.py"

echo.
echo ✓ All services started!
echo ✓ Airflow UI  → http://localhost:8080
echo ✓ Streamlit   → http://localhost:8501
echo.
pause