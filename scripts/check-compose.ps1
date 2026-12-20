param([string]$ProjectName = 'vyshmarket-check')

$ErrorActionPreference = 'Stop'
$utf8 = [Text.UTF8Encoding]::new($false)
[Console]::OutputEncoding = $utf8
$OutputEncoding = $utf8
$projectDir = Split-Path $PSScriptRoot -Parent
$resultDir = Join-Path $projectDir 'data\docker-check'
New-Item -ItemType Directory -Force -Path $resultDir | Out-Null
$dockerCommand = Get-Command docker.exe -ErrorAction SilentlyContinue
if ($dockerCommand) { $dockerPath = $dockerCommand.Source } else {
    $dockerPath = @(
        (Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop\resources\bin\docker.exe'),
        (Join-Path $env:ProgramFiles 'Docker\Docker\resources\bin\docker.exe')
    ) | Where-Object { Test-Path -LiteralPath $_ } | Select-Object -First 1
}
$composeArgs = @('compose','--project-name',$ProjectName,'--project-directory',$projectDir,'-f',(Join-Path $projectDir 'docker-compose.yml'))
$result = [ordered]@{ passed=$false; checks=@(); error=$null; finished_at=$null }
$checks = New-Object 'System.Collections.Generic.List[string]'
$http = $null
$userID = 'docker-' + [Guid]::NewGuid().ToString()
$transcriptStarted = $false

function Compose {
    param([string[]]$Arguments)
    Write-Host ('docker compose ' + ($Arguments -join ' '))
    $previous = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        & $dockerPath @composeArgs @Arguments 2>&1 | ForEach-Object { Write-Host $_ }
        $code = $LASTEXITCODE
    } finally { $ErrorActionPreference = $previous }
    if ($code -ne 0) { throw ('Команда Docker завершилась с кодом ' + $code) }
}

function API {
    param([string]$Method,[string]$Path,[int[]]$Expected,$Body=$null)
    $request = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::new($Method),'http://localhost:8084'+$Path)
    $request.Headers.Add('X-User-ID',$userID)
    $request.Headers.Add('Idempotency-Key',[Guid]::NewGuid().ToString())
    $response = $null
    try {
        if ($null -ne $Body) { $request.Content = [System.Net.Http.StringContent]::new(($Body | ConvertTo-Json -Compress),[Text.Encoding]::UTF8,'application/json') }
        $response = $http.SendAsync($request).GetAwaiter().GetResult()
        $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        Write-Host ($Method+' '+$Path+' -> '+[int]$response.StatusCode)
        if ([int]$response.StatusCode -notin $Expected) { throw ('Ожидался HTTP '+($Expected -join ' или ')+': '+$text) }
        return ConvertFrom-Json -InputObject $text
    } finally {
        if ($response) { $response.Dispose() }
        $request.Dispose()
    }
}

function Await-Order {
    param([string]$ID)
    $deadline = (Get-Date).AddSeconds(60)
    do {
        $order = API 'GET' ('/orders/'+$ID) 200
        if ($order.status -eq 'FINISHED') { return }
        if ($order.status -ne 'NEW') { throw ('Неожиданный статус: '+$order.status) }
        Start-Sleep -Milliseconds 500
    } while ((Get-Date) -lt $deadline)
    throw 'Не дождались оплаты заказа'
}

function Passed {
    param([string]$Name)
    $checks.Add($Name)
    Write-Host ('ПРОЙДЕНО: '+$Name) -ForegroundColor Green
}

try {
    Start-Transcript -Path (Join-Path $resultDir 'transcript.log') -Force | Out-Null
    $transcriptStarted = $true
    if (-not $dockerPath) { throw 'Не найден Docker CLI. Установите и запустите Docker Desktop.' }
    if ($ProjectName -notmatch '^[a-z0-9][a-z0-9_-]*$') { throw 'Некорректное имя проекта Compose' }
    Add-Type -AssemblyName System.Net.Http
    $http = [System.Net.Http.HttpClient]::new()
    $http.Timeout = [TimeSpan]::FromSeconds(15)
    Compose -Arguments @('config','--quiet')
    Compose -Arguments @('up','--build','-d','--wait','--wait-timeout','180')
    Passed 'Сборка образов и запуск контейнеров'
    Compose -Arguments @('--profile','tools','run','--rm','--build','check')
    Passed 'Полный HTTP-сценарий, повторы запросов и параллельные пополнения'

    API 'POST' '/accounts' 201 | Out-Null
    API 'POST' '/accounts/topups' 200 @{amount=10000} | Out-Null
    Compose -Arguments @('stop','payments')
    $order = API 'POST' '/orders' 202 @{amount=3000;description='Заказ при выключенном Payments'}
    $pending = API 'GET' ('/orders/'+$order.id) 200
    if ($pending.status -ne 'NEW') { throw 'Заказ не остался в NEW' }
    $unavailable = API 'GET' '/accounts/balance' @(503,504)
    if ($unavailable.code -notin @('service_unavailable','service_timeout')) { throw 'Ожидалась ошибка недоступности Payments' }
    Compose -Arguments @('up','-d','--wait','--wait-timeout','180','payments')
    Await-Order $order.id
    Passed 'Заказ при отказе Payments и восстановление оплаты'

    Compose -Arguments @('stop','nats')
    $order = API 'POST' '/orders' 202 @{amount=1000;description='Заказ при выключенном брокере'}
    $pending = API 'GET' ('/orders/'+$order.id) 200
    if ($pending.status -ne 'NEW') { throw 'Заказ не сохранился при отказе брокера' }
    Compose -Arguments @('up','-d','--wait','--wait-timeout','180','nats')
    Await-Order $order.id
    Passed 'Сохранение Outbox при отказе NATS и восстановление доставки'

    Compose -Arguments @('restart')
    Compose -Arguments @('up','-d','--wait','--wait-timeout','180')
    $balance = API 'GET' '/accounts/balance' 200
    $restored = API 'GET' ('/orders/'+$order.id) 200
    if ($balance.balance -ne 6000 -or $restored.status -ne 'FINISHED') { throw 'Данные не сохранились после перезапуска' }
    Passed 'Баланс и заказы сохраняются после перезапуска'
    Compose -Arguments @('ps')
    $result.passed = $true
    Write-Host 'ВСЕ ПРОВЕРКИ ПРОЙДЕНЫ' -ForegroundColor Green
} catch {
    $result.error = $_.Exception.Message
    Write-Host ('ОШИБКА: '+$result.error) -ForegroundColor Red
    if ($dockerPath) {
        try { Compose -Arguments @('logs','--no-color','--tail','100') } catch { }
        try { Compose -Arguments @('start') } catch { }
    }
} finally {
    if ($http) { $http.Dispose() }
    $result.checks = @($checks.ToArray())
    $result.finished_at = (Get-Date).ToString('o')
    $result | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $resultDir 'result.json') -Encoding UTF8
    Write-Host ('Результат: '+(Join-Path $resultDir 'result.json'))
    if ($transcriptStarted) { Stop-Transcript | Out-Null }
}
if (-not $result.passed) { exit 1 }
