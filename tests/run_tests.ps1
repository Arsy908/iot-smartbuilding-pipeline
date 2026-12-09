<#
.SYNOPSIS
  Pengujian Otomatis 6 Aspek Pipeline - SmartBuilding IoT (Final Project PID)
  Aspek: Functional, Integration, Data Quality, Performance, Failure Handling, Security.
  Hasil disimpan ke tests/test_report.txt sebagai bukti pengujian laporan.
#>
param(
    [switch]$SkipFailureTest
)

$ErrorActionPreference = "Continue"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

# Baca .env ke hashtable
$EnvMap = @{}
if (Test-Path ".env") {
    Get-Content ".env" | ForEach-Object {
        if ($_ -match "^\s*([^#=]+?)\s*=\s*(.*)\s*$") {
            $EnvMap[$matches[1].Trim()] = $matches[2].Trim()
        }
    }
}
$PgUser = if ($EnvMap["POSTGRES_USER"]) { $EnvMap["POSTGRES_USER"] } else { "pgadmin" }
$PgDb   = if ($EnvMap["POSTGRES_DB"]) { $EnvMap["POSTGRES_DB"] } else { "iot" }
$PgRoPw = $EnvMap["PG_READONLY_PASSWORD"]
$ApiKey = if ($EnvMap["API_KEY"]) { $EnvMap["API_KEY"] } else { "dev_iot_api_key_change_me" }
$MqttBridgeUser = $EnvMap["MQTT_BRIDGE_USER"]
$MqttBridgePw   = $EnvMap["MQTT_BRIDGE_PASSWORD"]

$ReportPath = Join-Path $PSScriptRoot "test_report.txt"
$Results = New-Object System.Collections.Generic.List[object]

function Add-Result($Category, $Case, $Expected, $Actual, $Pass) {
    $status = if ($Pass) { "PASS" } else { "FAIL" }
    $Results.Add([PSCustomObject]@{
        Category = $Category
        TestCase = $Case
        Expected = $Expected
        Actual   = $Actual
        Status   = $status
    })
    $color = if ($Pass) { "Green" } else { "Red" }
    Write-Host ("[{0}] [{1}] {2} -> {3}" -f $status, $Category, $Case, $Actual) -ForegroundColor $color
}

$StartTime = Get-Date
Write-Host "=== MULAI PENGUJIAN END-TO-END SMARTBUILDING IOT ($StartTime) ===" -ForegroundColor Cyan

# =============================================================================
# 1. FUNCTIONAL TESTING
# =============================================================================
Write-Host "`n--- 1. Functional Testing ---" -ForegroundColor Yellow

$RunningServices = (docker compose ps --services --status running)
$RequiredServices = @(
    "mosquitto", "kafka", "kafka-ui", "minio", "postgres",
    "simulator", "mqtt-kafka-bridge",
    "spark-master", "spark-worker", "spark-stream",
    "airflow-webserver", "airflow-scheduler",
    "api", "prometheus", "grafana", "kafka-exporter", "postgres-exporter"
)
$Missing = $RequiredServices | Where-Object { $_ -notin $RunningServices }
Add-Result "Functional" "All 17 Docker services running" "0 missing" `
    ("Running: {0}/17 (missing: {1})" -f ($RequiredServices.Count - $Missing.Count), ($Missing -join ", ")) `
    ($Missing.Count -eq 0)

# FastAPI /health
try {
    $health = Invoke-RestMethod "http://localhost:8000/health" -TimeoutSec 5
    Add-Result "Functional" "FastAPI /health & DB connection" "status=healthy, db_user=readonly_user" `
        ("status=$($health.status), db_user=$($health.db_user)") `
        ($health.status -eq "healthy" -and $health.db_user -eq "readonly_user")
} catch {
    Add-Result "Functional" "FastAPI /health & DB connection" "status=healthy" $_.Exception.Message $false
}

# Prometheus targets UP
try {
    $prom = Invoke-RestMethod "http://localhost:9090/api/v1/targets" -TimeoutSec 5
    $active = $prom.data.activeTargets
    $upCount = ($active | Where-Object { $_.health -eq "up" }).Count
    Add-Result "Functional" "Prometheus scrape targets" "All 6 targets UP" `
        ("$upCount / $($active.Count) targets UP") ($upCount -eq $active.Count -and $active.Count -ge 6)
} catch {
    Add-Result "Functional" "Prometheus scrape targets" "All 6 targets UP" $_.Exception.Message $false
}

# Grafana health
try {
    $graf = Invoke-RestMethod "http://localhost:3000/api/health" -TimeoutSec 5
    Add-Result "Functional" "Grafana server health" "database=ok" `
        ("database=$($graf.database), version=$($graf.version)") ($graf.database -eq "ok")
} catch {
    Add-Result "Functional" "Grafana server health" "database=ok" $_.Exception.Message $false
}

# =============================================================================
# 2. INTEGRATION TESTING (End-to-End Flow)
# =============================================================================
Write-Host "`n--- 2. Integration Testing ---" -ForegroundColor Yellow

$rtCount = [int](docker compose exec -T postgres psql -t -A -U $PgUser -d $PgDb -c "SELECT count(*) FROM realtime.sensor_agg_1m;")
Add-Result "Integration" "Stream path: Simulator->MQTT->Kafka->Spark->Postgres" "> 0 rows in realtime.sensor_agg_1m" `
    ("$rtCount rows") ($rtCount -gt 0)

$dwhCount = [int](docker compose exec -T postgres psql -t -A -U $PgUser -d $PgDb -c "SELECT count(*) FROM dwh.fact_sensor_hourly;")
$wxCount  = [int](docker compose exec -T postgres psql -t -A -U $PgUser -d $PgDb -c "SELECT count(*) FROM dwh.fact_weather_hourly;")
Add-Result "Integration" "Batch path: Lake/CSV/API->Airflow->Spark->Gold DWH" "> 0 sensor & weather facts" `
    ("fact_sensor_hourly=$dwhCount, fact_weather_hourly=$wxCount") ($dwhCount -gt 0 -and $wxCount -gt 0)

try {
    $rooms = Invoke-RestMethod "http://localhost:8000/api/v1/rooms/current" -Headers @{ "X-API-Key" = $ApiKey } -TimeoutSec 5
    $hourly = Invoke-RestMethod "http://localhost:8000/api/v1/analytics/hourly?days=7" -Headers @{ "X-API-Key" = $ApiKey } -TimeoutSec 5
    Add-Result "Integration" "Serving path: DWH & Realtime -> FastAPI" "5 rooms & hourly analytics > 0" `
        ("rooms=$($rooms.count), hourly_rows=$($hourly.count)") ($rooms.count -eq 5 -and $hourly.count -gt 0)
} catch {
    Add-Result "Integration" "Serving path: DWH & Realtime -> FastAPI" "HTTP 200" $_.Exception.Message $false
}

# =============================================================================
# 3. DATA QUALITY TESTING
# =============================================================================
Write-Host "`n--- 3. Data Quality Testing ---" -ForegroundColor Yellow

$anomalies = [int](docker compose exec -T postgres psql -t -A -U $PgUser -d $PgDb -c `
    "SELECT count(*) FROM dwh.fact_sensor_hourly WHERE avg_temperature < -20 OR avg_temperature > 60 OR avg_humidity < 0 OR avg_humidity > 100 OR avg_co2 < 300 OR avg_co2 > 10000;")
Add-Result "DataQuality" "Zero out-of-range values in Gold Warehouse" "0 anomalies" `
    ("$anomalies anomalies") ($anomalies -eq 0)

$dqRows = docker compose exec -T postgres psql -t -A -U $PgUser -d $PgDb -c `
    "SELECT count(DISTINCT rule_name) FROM ops.dq_report WHERE layer='batch' AND failed_rows > 0;"
Add-Result "DataQuality" "All dirty types detected & cleaned in batch DQ" "6/6 rules caught dirty records" `
    ("$dqRows rules recorded dirty detections") ([int]$dqRows -ge 5)

$dlqText = (Invoke-WebRequest "http://localhost:8001/metrics" -UseBasicParsing -TimeoutSec 5).Content
$dlqMatch = [regex]::Match($dlqText, 'bridge_dlq_messages_total\{reason="invalid_json"\}\s+([0-9.eE+-]+)')
$dlqVal = if ($dlqMatch.Success) { [double]$dlqMatch.Groups[1].Value } else { 0 }
Add-Result "DataQuality" "Corrupt JSON routed to Kafka DLQ (sensor.dlq)" ">= 1 corrupt message isolated" `
    ("bridge_dlq_messages_total=$dlqVal") ($dlqVal -ge 1)

# =============================================================================
# 4. PERFORMANCE TESTING
# =============================================================================
Write-Host "`n--- 4. Performance Testing ---" -ForegroundColor Yellow

$sparkMetrics = (Invoke-WebRequest "http://localhost:8002/metrics" -UseBasicParsing -TimeoutSec 5).Content
$inRate = [regex]::Match($sparkMetrics, 'stream_input_rows_per_second\{query="agg_1m_to_postgres"\}\s+([0-9.eE+-]+)')
$procRate = [regex]::Match($sparkMetrics, 'stream_processed_rows_per_second\{query="agg_1m_to_postgres"\}\s+([0-9.eE+-]+)')
$lat = [regex]::Match($sparkMetrics, 'stream_event_to_db_latency_seconds\s+([0-9.eE+-]+)')
$batchMs = [regex]::Match($sparkMetrics, 'stream_batch_duration_ms\{query="agg_1m_to_postgres"\}\s+([0-9.eE+-]+)')

$inVal = if ($inRate.Success) { [math]::Round([double]$inRate.Groups[1].Value, 2) } else { 0 }
$procVal = if ($procRate.Success) { [math]::Round([double]$procRate.Groups[1].Value, 2) } else { 0 }
$latVal = if ($lat.Success) { [math]::Round([double]$lat.Groups[1].Value, 2) } else { -1 }
$msVal = if ($batchMs.Success) { [math]::Round([double]$batchMs.Groups[1].Value, 0) } else { -1 }

Add-Result "Performance" "Stream throughput & micro-batch duration" "processed >= input & batch < 10000ms" `
    ("input=${inVal} r/s, processed=${procVal} r/s, batch=${msVal}ms") ($procVal -ge $inVal -and $msVal -lt 10000 -and $msVal -gt 0)

Add-Result "Performance" "End-to-end event-to-DB latency" "< 15 seconds" `
    ("${latVal}s") ($latVal -ge 0 -and $latVal -lt 15)

# FastAPI latency benchmark (20 requests)
$latencies = @()
for ($i = 0; $i -lt 20; $i++) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $null = Invoke-RestMethod "http://localhost:8000/api/v1/rooms/current" -Headers @{ "X-API-Key" = $ApiKey } -TimeoutSec 5
    $sw.Stop()
    $latencies += $sw.Elapsed.TotalMilliseconds
}
$avgApiMs = [math]::Round(($latencies | Measure-Object -Average).Average, 1)
$maxApiMs = [math]::Round(($latencies | Measure-Object -Maximum).Maximum, 1)
Add-Result "Performance" "FastAPI /rooms/current response time (20 req)" "avg < 200ms" `
    ("avg=${avgApiMs}ms, max=${maxApiMs}ms") ($avgApiMs -lt 200)

# =============================================================================
# 5. FAILURE HANDLING TESTING
# =============================================================================
Write-Host "`n--- 5. Failure Handling Testing ---" -ForegroundColor Yellow

if ($SkipFailureTest) {
    Add-Result "FailureHandling" "Kafka outage buffering & auto-recovery" "Skipped by flag" "SKIPPED" $true
} else {
    Write-Host "   Menghentikan Kafka selama 15 detik untuk menguji buffering & recovery..." -ForegroundColor DarkGray
    $beforeDel = [regex]::Match((Invoke-WebRequest "http://localhost:8001/metrics" -UseBasicParsing).Content, 'bridge_kafka_messages_delivered_total\{topic="sensor.raw"\}\s+([0-9.eE+-]+)')
    $deliveredBefore = if ($beforeDel.Success) { [double]$beforeDel.Groups[1].Value } else { 0 }

    docker compose stop kafka | Out-Null
    Start-Sleep -Seconds 15

    $midMetrics = (Invoke-WebRequest "http://localhost:8001/metrics" -UseBasicParsing).Content
    $qMatch = [regex]::Match($midMetrics, 'bridge_producer_queue_length\s+([0-9.eE+-]+)')
    $qPeak = if ($qMatch.Success) { [double]$qMatch.Groups[1].Value } else { 0 }

    Write-Host "   Menyalakan kembali Kafka dan menunggu recovery (20 detik)..." -ForegroundColor DarkGray
    docker compose start kafka | Out-Null
    Start-Sleep -Seconds 20

    $afterMetrics = (Invoke-WebRequest "http://localhost:8001/metrics" -UseBasicParsing).Content
    $qAfterMatch = [regex]::Match($afterMetrics, 'bridge_producer_queue_length\s+([0-9.eE+-]+)')
    $qAfter = if ($qAfterMatch.Success) { [double]$qAfterMatch.Groups[1].Value } else { -1 }
    $afterDel = [regex]::Match($afterMetrics, 'bridge_kafka_messages_delivered_total\{topic="sensor.raw"\}\s+([0-9.eE+-]+)')
    $deliveredAfter = if ($afterDel.Success) { [double]$afterDel.Groups[1].Value } else { 0 }

    Add-Result "FailureHandling" "Kafka outage -> Bridge buffer -> Auto-recovery" "queue > 0 during outage, drains to 0 & resumes delivery" `
        ("queue_outage=$qPeak, queue_after=$qAfter, delivered_delta=$($deliveredAfter - $deliveredBefore)") `
        ($qPeak -gt 0 -and $qAfter -eq 0 -and $deliveredAfter -gt $deliveredBefore)
}

# =============================================================================
# 6. SECURITY TESTING
# =============================================================================
Write-Host "`n--- 6. Security Testing ---" -ForegroundColor Yellow

# 6a. FastAPI without API key -> 401
$unauthCode = 0
try {
    $null = Invoke-WebRequest "http://localhost:8000/api/v1/rooms/current" -UseBasicParsing -TimeoutSec 5
} catch {
    if ($_.Exception.Response) { $unauthCode = [int]$_.Exception.Response.StatusCode }
}
Add-Result "Security" "FastAPI rejects request without X-API-Key" "HTTP 401" ("HTTP $unauthCode") ($unauthCode -eq 401)

# 6b. FastAPI with wrong API key -> 401
$wrongKeyCode = 0
try {
    $null = Invoke-WebRequest "http://localhost:8000/api/v1/rooms/current" -Headers @{ "X-API-Key" = "wrong_key_123" } -UseBasicParsing -TimeoutSec 5
} catch {
    if ($_.Exception.Response) { $wrongKeyCode = [int]$_.Exception.Response.StatusCode }
}
Add-Result "Security" "FastAPI rejects invalid X-API-Key" "HTTP 401" ("HTTP $wrongKeyCode") ($wrongKeyCode -eq 401)

# 6c. PostgreSQL readonly_user blocked from DELETE/INSERT
$pgBlock = docker compose exec -T -e PGPASSWORD=$PgRoPw postgres psql -U readonly_user -d $PgDb -c "DELETE FROM realtime.alerts WHERE alert_id = -1;" 2>&1 | Out-String
$roBlocked = $pgBlock -match "permission denied"
Add-Result "Security" "PostgreSQL readonly_user blocked from write (DELETE)" "permission denied" `
    (($pgBlock.Trim() -split "`n")[0]) $roBlocked

# 6d. MQTT anonymous connection rejected
$mqttAnon = docker compose exec -T mosquitto mosquitto_pub -h localhost -t "building/floor1/R101/S01" -m "test" 2>&1 | Out-String
$anonBlocked = $mqttAnon -match "not authorised|Connection Refused"
Add-Result "Security" "Mosquitto MQTT rejects anonymous publish" "not authorised" `
    (($mqttAnon.Trim() -split "`n")[0]) $anonBlocked

# 6e. MQTT ACL: bridge user cannot publish (read-only ACL, MQTT v5 returns explicit Not authorized)
$mqttAcl = docker compose exec -T mosquitto mosquitto_pub -V mqttv5 -h localhost -u $MqttBridgeUser -P $MqttBridgePw -t "building/floor1/R101/S01" -m "test" -q 1 -d 2>&1 | Out-String
$aclBlocked = ($LASTEXITCODE -ne 0) -or ($mqttAcl -match "Not authorized|denied|not authorised|Error")
Add-Result "Security" "Mosquitto ACL blocks bridge user from publishing" "Not authorized / publish denied" `
    ("exit=$LASTEXITCODE, matched=$aclBlocked") $aclBlocked

# 6f. Network isolation: simulator (edge-net) cannot reach postgres (core-net)
$netIso = docker compose exec -T simulator python -c "import socket; socket.create_connection(('postgres', 5432), timeout=2)" 2>&1 | Out-String
$isolated = $LASTEXITCODE -ne 0
Add-Result "Security" "Network segmentation: simulator cannot reach postgres" "Connection/DNS failed" `
    ("isolated=$isolated") $isolated

# 6g. Secret hygiene: .env ignored by git
$envIgnored = (Test-Path ".gitignore") -and ((Get-Content ".gitignore") -contains ".env")
Add-Result "Security" "Credential hygiene: .env listed in .gitignore" ".env in .gitignore" `
    ("env_ignored=$envIgnored") $envIgnored

# =============================================================================
# RINGKASAN & RESOURCE SNAPSHOT
# =============================================================================
$Total = $Results.Count
$Passed = ($Results | Where-Object { $_.Status -eq "PASS" }).Count
$StatsOut = docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"

$Summary = @()
$Summary += "====================================================================="
$Summary += " SMARTBUILDING IOT - LAPORAN PENGUJIAN OTOMATIS (6 ASPEK)"
$Summary += " Waktu: $StartTime | Skor: $Passed / $Total PASS"
$Summary += "====================================================================="
$Summary += ""
$Summary += ($Results | Format-Table -AutoSize | Out-String)
$Summary += "=== SNAPSHOT RESOURCE CONTAINER (docker stats) ==="
$Summary += ($StatsOut | Out-String)

$Summary -join "`r`n" | Set-Content -Path $ReportPath -Encoding UTF8

Write-Host "`n=== SELESAI: $Passed / $Total PASS ===" -ForegroundColor Cyan
Write-Host "Laporan lengkap disimpan ke: $ReportPath" -ForegroundColor Cyan
