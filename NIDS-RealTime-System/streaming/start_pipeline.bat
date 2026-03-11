@echo off
REM =====================================================
REM NIDS Streaming Pipeline - Start Script
REM =====================================================

echo.
echo ========================================
echo   NIDS Streaming Pipeline
echo ========================================
echo.

REM Check if virtual environment exists
if exist "..\.venv\Scripts\activate.bat" (
    call ..\.venv\Scripts\activate.bat
) else (
    echo [WARNING] Virtual environment not found at ..\.venv
)

REM Change to project directory
cd /d "%~dp0.."

echo Select mode:
echo   1. Run Full Pipeline (Producer + Consumer)
echo   2. Run Producer only (CSV to Kafka)
echo   3. Run Consumer only (Kafka to AI Model)
echo   4. Run Simulator (Generate synthetic data)
echo   5. Exit
echo.

set /p choice="Enter choice (1-5): "

if "%choice%"=="1" (
    echo.
    echo Starting Full Pipeline...
    python -m streaming.run_pipeline --mode both --duration 120
) else if "%choice%"=="2" (
    echo.
    echo Starting Producer...
    python -m streaming.run_producer --rate 10 --duration 60
) else if "%choice%"=="3" (
    echo.
    echo Starting Consumer...
    python -m streaming.run_consumer
) else if "%choice%"=="4" (
    echo.
    echo Starting Simulator...
    python -m streaming.run_simulator --mode test --count 10
) else if "%choice%"=="5" (
    exit /b 0
) else (
    echo Invalid choice
    pause
    exit /b 1
)

echo.
pause
