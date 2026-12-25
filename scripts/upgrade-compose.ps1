[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^[a-z0-9][a-z0-9_-]*$')]
    [string]$ProjectName,

    [Parameter(Mandatory = $true)]
    [ValidateNotNullOrEmpty()]
    [string[]]$EnvFile,

    [string]$ComposeFile = (Join-Path $PSScriptRoot '..\compose.yaml')
)

$ErrorActionPreference = 'Stop'

try {
    $resolvedComposeFile = (Resolve-Path -LiteralPath $ComposeFile).Path
} catch {
    throw "Compose file does not exist: $ComposeFile"
}

$resolvedEnvFiles = foreach ($path in $EnvFile) {
    try {
        (Resolve-Path -LiteralPath $path).Path
    } catch {
        throw "Compose environment file does not exist: $path"
    }
}

$composeArgs = @('compose', '--project-name', $ProjectName)
foreach ($path in $resolvedEnvFiles) {
    $composeArgs += @('--env-file', $path)
}
$composeArgs += @('--file', $resolvedComposeFile)

function Invoke-Compose {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Stage,

        [Parameter(Mandatory = $true)]
        [string[]]$Arguments
    )

    & docker @composeArgs @Arguments
    $exitCode = $LASTEXITCODE
    if ($exitCode -ne 0) {
        throw "Docker Compose $Stage failed with exit code $exitCode."
    }
}

try {
    $services = @(Invoke-Compose -Stage 'configuration preflight' -Arguments @('config', '--services'))
    if ($LASTEXITCODE -ne 0) {
        throw 'Docker Compose configuration preflight failed.'
    }
    foreach ($requiredService in @('postgres', 'kafka', 'redis', 'migrate', 'backend')) {
        if ($services -notcontains $requiredService) {
            throw "Compose project is missing required service '$requiredService'."
        }
    }

    Invoke-Compose -Stage 'image build' -Arguments @('build', 'migrate', 'backend')
    Invoke-Compose -Stage 'dependency readiness' -Arguments @(
        'up', '-d', '--wait', '--wait-timeout', '120', 'postgres', 'kafka', 'redis'
    )

    Invoke-Compose -Stage 'backend stop' -Arguments @('stop', '--timeout', '30', 'backend')
    $runningBeforeMigration = @(
        Invoke-Compose -Stage 'stopped-backend verification' -Arguments @(
            'ps', '--status', 'running', '--quiet', 'backend'
        )
    ) | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }
    if ($runningBeforeMigration.Count -ne 0) {
        throw 'A backend container is still running; migration was not started.'
    }

    Invoke-Compose -Stage 'one-shot migration' -Arguments @('run', '--rm', '--no-deps', 'migrate')
    Invoke-Compose -Stage 'backend startup and readiness' -Arguments @(
        'up', '-d', '--no-deps', '--force-recreate', '--scale', 'backend=1',
        '--wait', '--wait-timeout', '120', 'backend'
    )

    $runningBackend = @(
        Invoke-Compose -Stage 'final backend verification' -Arguments @(
            'ps', '--status', 'running', '--quiet', 'backend'
        )
    ) | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }
    if ($runningBackend.Count -ne 1) {
        throw "Expected one healthy backend container, found $($runningBackend.Count)."
    }

    Write-Output "Compose upgrade complete for project '$ProjectName': migration succeeded and one backend is healthy."
} catch {
    $message = $_.Exception.Message
    if ($message -like '*one-shot migration*') {
        throw "$message The backend remains stopped. Inspect the migration failure, fix it, then rerun this script; do not start an old image against the upgraded schema."
    }
    if ($message -like '*backend startup and readiness*' -or $message -like '*final backend verification*') {
        throw "$message The backend is stopped or unhealthy after migration. Inspect the new backend and dependency health, then rerun after fixing the cause."
    }
    throw $message
}
