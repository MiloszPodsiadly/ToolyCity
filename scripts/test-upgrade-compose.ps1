$ErrorActionPreference = 'Stop'

$scriptPath = Join-Path $PSScriptRoot 'upgrade-compose.ps1'
$composeFile = Join-Path $PSScriptRoot '..\compose.yaml'
$envFile = Join-Path ([IO.Path]::GetTempPath()) ("toolycity-upgrade-test-" + [Guid]::NewGuid().ToString('N') + '.env')
Set-Content -LiteralPath $envFile -Value 'TEST_VALUE=unused' -Encoding Ascii
$removeEnvFile = $true

$global:UpgradeMockCalls = [System.Collections.Generic.List[string]]::new()
$global:UpgradeMockFailure = ''
$global:UpgradeMockBackendRunning = $false
$global:UpgradeMockRunningChecks = 0

function global:docker {
    $argumentsText = ($args -join ' ')
    $global:UpgradeMockCalls.Add($argumentsText)
    $global:LASTEXITCODE = 0

    if ($global:UpgradeMockFailure -eq 'stop' -and $argumentsText -match '\bstop\b') {
        $global:LASTEXITCODE = 17
        return
    }
    if ($global:UpgradeMockFailure -eq 'migration' -and $argumentsText -match '\brun\b.*\bmigrate\b') {
        $global:LASTEXITCODE = 18
        return
    }
    if ($argumentsText -match '\bstop\b') {
        $global:UpgradeMockBackendRunning = $false
    }
    if ($argumentsText -match '\bup\b.*\bbackend\b') {
        $global:UpgradeMockBackendRunning = $true
    }
    if ($argumentsText -match '\bconfig --services\b') {
        return @('postgres', 'kafka', 'redis', 'migrate', 'backend')
    }
    if ($argumentsText -match '\bps --status running --quiet backend\b') {
        $global:UpgradeMockRunningChecks++
        if ($global:UpgradeMockRunningChecks -eq 1) {
            if ($global:UpgradeMockBackendRunning) { return 'old-backend-id' }
            return
        }
        return 'new-backend-id'
    }
}

function Reset-Mock {
    $global:UpgradeMockCalls.Clear()
    $global:UpgradeMockFailure = ''
    $global:UpgradeMockBackendRunning = $false
    $global:UpgradeMockRunningChecks = 0
}

function Find-CallIndex {
    param([string]$Pattern)
    for ($index = 0; $index -lt $global:UpgradeMockCalls.Count; $index++) {
        if ($global:UpgradeMockCalls[$index] -match $Pattern) { return $index }
    }
    return -1
}

function Invoke-Upgrade {
    & $scriptPath -ProjectName 'toolycity-test' -EnvFile $envFile -ComposeFile $composeFile
}

try {
    Reset-Mock
    $global:UpgradeMockBackendRunning = $true
    Invoke-Upgrade | Out-Null
    $stopIndex = Find-CallIndex '\bstop\b'
    $migrationIndex = Find-CallIndex '\brun\b.*\bmigrate\b'
    $startIndex = Find-CallIndex '\bup\b.*\bbackend\b'
    if ($stopIndex -lt 0 -or $migrationIndex -le $stopIndex -or $startIndex -le $migrationIndex) {
        throw 'Successful upgrade did not stop, migrate, and start in order.'
    }
    if ($global:UpgradeMockCalls -match '\bdown\b|\bvolume\b|flushall|offset.*reset') {
        throw 'Upgrade attempted a destructive volume, Redis, or Kafka action.'
    }

    Reset-Mock
    $global:UpgradeMockFailure = 'stop'
    try { Invoke-Upgrade | Out-Null } catch { }
    if ($global:UpgradeMockCalls -match '\brun\b.*\bmigrate\b|\bup\b.*\bbackend\b') {
        throw 'A failed stop did not block migration and backend start.'
    }

    Reset-Mock
    $global:UpgradeMockFailure = 'migration'
    try { Invoke-Upgrade | Out-Null } catch { }
    if ($global:UpgradeMockCalls -match '\bup\b.*\bbackend\b') {
        throw 'A failed migration did not block backend start.'
    }

    Reset-Mock
    Invoke-Upgrade | Out-Null
    if ((Find-CallIndex '\brun\b.*\bmigrate\b') -lt 0 -or (Find-CallIndex '\bup\b.*\bbackend\b') -lt 0) {
        throw 'A fresh project did not migrate and start its backend.'
    }

    Write-Output 'Compose upgrade ordering, failure blocking, fresh deployment, and non-destructive command checks passed.'
} finally {
    Remove-Item Function:\global:docker -ErrorAction SilentlyContinue
    Remove-Variable UpgradeMockCalls, UpgradeMockFailure, UpgradeMockBackendRunning, UpgradeMockRunningChecks -Scope Global -ErrorAction SilentlyContinue
    if ($removeEnvFile) {
        Remove-Item -LiteralPath $envFile -ErrorAction SilentlyContinue
    }
}
