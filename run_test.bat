@echo off
chcp 65001 > nul
title LAB 5 - TWO-PHASE COMMIT SIMULATOR (2PC + WAL)
cd /d "%~dp0"
echo ====================================================================
echo   DANG CHAY DEMO 2PC (COORDINATOR + 3 PARTICIPANT + WAL)
echo ====================================================================
echo.
python run_demo.py
echo.
echo ====================================================================
echo   DANG CHAY BO KIEM THU TU DONG (32 TEST CASES)
echo ====================================================================
echo.
python test_scenario.py
echo.
echo ====================================================================
echo   HOAN TAT. NHAN PHIM BAT KY DE DONG CUA SO.
echo ====================================================================
pause > nul
