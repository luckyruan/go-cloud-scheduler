$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Push-Location -LiteralPath $root
try {
    docker compose --profile reports up -d --build
    if ($LASTEXITCODE -ne 0) { throw 'Compose failed to start the report stack.' }

    docker compose --profile reports wait report-verify
    $verificationExit = $LASTEXITCODE
    docker compose --profile reports logs report-verify
    if ($verificationExit -ne 0) { throw "Report verification failed with exit code $verificationExit." }
} finally {
    Pop-Location
}
