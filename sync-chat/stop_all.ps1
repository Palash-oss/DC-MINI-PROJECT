try {
    $portPids = (Get-NetTCPConnection -LocalPort 8001,8002,8003 -ErrorAction SilentlyContinue |
        Select-Object -ExpandProperty OwningProcess -Unique |
        Where-Object { $_ -gt 4 })

    $processes = @()
    if ($portPids) {
        $processes += Get-Process -Id $portPids -ErrorAction SilentlyContinue
    }

    # Also stop stale parent watchers (e.g., uvicorn --reload) that may respawn children.
    $extra = Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
        Where-Object {
            $_.Name -match 'python(\.exe)?' -and (
                $_.CommandLine -match 'backend\\main\.py' -or
                $_.CommandLine -match 'backend\.main' -or
                $_.CommandLine -match 'uvicorn\s+backend\.main:app'
            )
        } |
        Select-Object -ExpandProperty ProcessId -Unique

    if ($extra) {
        $processes += Get-Process -Id $extra -ErrorAction SilentlyContinue
    }

    $processes = $processes | Where-Object { $_ } | Sort-Object Id -Unique

    if ($processes.Count -gt 0) {
        $processes | Stop-Process -Force
        Write-Host "Stopped all nodes and cleared ports/processes!" -ForegroundColor Red
    } else {
        Write-Host "No nodes were running." -ForegroundColor Yellow
    }
} catch {
    Write-Host "Ports are already clear." -ForegroundColor Yellow
}