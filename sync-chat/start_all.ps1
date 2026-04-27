$peers = "http://localhost:8001,http://localhost:8002,http://localhost:8003"

Write-Host "Starting Node 1 (Port 8001)..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-Title 'Node1' -NoExit -Command `"cd `'$PWD`'; .\venv\Scripts\activate; python backend/main.py --port 8001 --id Node1 --peers $peers`""

Write-Host "Starting Node 2 (Port 8002)..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-Title 'Node2' -NoExit -Command `"cd `'$PWD`'; .\venv\Scripts\activate; python backend/main.py --port 8002 --id Node2 --peers $peers`""

Write-Host "Starting Node 3 (Port 8003)..." -ForegroundColor Cyan
Start-Process powershell -ArgumentList "-Title 'Node3' -NoExit -Command `"cd `'$PWD`'; .\venv\Scripts\activate; python backend/main.py --port 8003 --id Node3 --peers $peers`""

Write-Host "✅ All 3 nodes launched in separate windows!" -ForegroundColor Green