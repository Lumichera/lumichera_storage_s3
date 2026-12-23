param(
    [string[]]$Targets = @('windows/amd64', 'linux/amd64', 'linux/arm64')
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
Push-Location $PSScriptRoot

$previousCGO = $env:CGO_ENABLED
$previousGOOS = $env:GOOS
$previousGOARCH = $env:GOARCH

try {
    $resolvedTargets = @()
    foreach ($entry in $Targets) {
        foreach ($part in ($entry -split ',')) {
            $trimmed = $part.Trim()
            if (-not [string]::IsNullOrWhiteSpace($trimmed)) {
                $resolvedTargets += $trimmed
            }
        }
    }
    if ($resolvedTargets.Count -eq 0) {
        throw 'At least one build target (<os>/<arch>) is required.'
    }
    $targetsArg = $resolvedTargets -join ','

    $hostOS = (go env GOHOSTOS).Trim()
    $hostArch = (go env GOHOSTARCH).Trim()

    $manifest = Get-Content .\manifest.json -Raw -Encoding UTF8 | ConvertFrom-Json
    $baseCmd = [string]$manifest.runtime.command
    if ($baseCmd.ToLowerInvariant().EndsWith('.exe')) {
        $baseCmd = $baseCmd.Substring(0, $baseCmd.Length - 4)
    }

    $dist = New-Item -ItemType Directory -Force -Path .\dist
    $stagingRoot = New-Item -ItemType Directory -Force -Path (Join-Path $dist.FullName 'staging')

    # Clean stale top-level binary from legacy single-platform builds if present.
    $legacyExe = Join-Path $dist.FullName ($baseCmd + '.exe')
    if (Test-Path -LiteralPath $legacyExe) {
        Remove-Item -LiteralPath $legacyExe -Force
    }

    $env:CGO_ENABLED = '0'
    $env:GOOS = $hostOS
    $env:GOARCH = $hostArch

    go test -mod=vendor -count=1 .\internal\... .\cmd\...
    if ($LASTEXITCODE) { throw 'Driver, SDK, and packager tests failed' }

    go run -mod=vendor .\cmd\pack -mode stage -manifest .\manifest.json -dist $dist.FullName -staging $stagingRoot.FullName -targets $targetsArg
    if ($LASTEXITCODE) { throw 'Manifest and schema staging validation failed' }

    $expectedCheck = "ok plugin=$($manifest.id) version=$($manifest.version) storage_protocol=1 transport=grpc/1/mtls config_schema_version=1"

    foreach ($target in $resolvedTargets) {
        $parts = $target.Split('/')
        if ($parts.Count -ne 2) {
            throw "Invalid target '$target': expected <os>/<arch>"
        }
        $targetOS = $parts[0].Trim().ToLowerInvariant()
        $targetArch = $parts[1].Trim().ToLowerInvariant()
        $stageDir = Join-Path $stagingRoot.FullName "$targetOS-$targetArch"
        $binName = if ($targetOS -eq 'windows') { "$baseCmd.exe" } else { $baseCmd }
        $binPath = Join-Path $stageDir $binName

        $env:CGO_ENABLED = '0'
        $env:GOOS = $targetOS
        $env:GOARCH = $targetArch
        go build -mod=vendor -trimpath -ldflags '-s -w' -o $binPath .
        if ($LASTEXITCODE) { throw "Build failed for $targetOS/$targetArch" }

        if ($targetOS -eq $hostOS -and $targetArch -eq $hostArch) {
            $env:GOOS = $hostOS
            $env:GOARCH = $hostArch

            $checkOut = & $binPath --check 2>&1
            if ($LASTEXITCODE -ne 0) { throw "Executable --check failed for ${targetOS}/${targetArch}: $checkOut" }
            if (($checkOut | Out-String).Trim() -ne $expectedCheck) {
                throw "Executable --check mismatch for ${targetOS}/${targetArch}: $checkOut"
            }

            go test -mod=vendor -count=1 . -args -binary-dir $stageDir
            if ($LASTEXITCODE) { throw "Plugin subprocess verification failed for $targetOS/$targetArch" }
        }
    }

    $env:CGO_ENABLED = '0'
    $env:GOOS = $hostOS
    $env:GOARCH = $hostArch
    go run -mod=vendor .\cmd\pack -mode package -manifest .\manifest.json -dist $dist.FullName -staging $stagingRoot.FullName -targets $targetsArg
    if ($LASTEXITCODE) { throw 'Packaging and verification failed' }
} finally {
    $env:CGO_ENABLED = $previousCGO
    if ($null -eq $previousGOOS) { Remove-Item Env:GOOS -ErrorAction SilentlyContinue } else { $env:GOOS = $previousGOOS }
    if ($null -eq $previousGOARCH) { Remove-Item Env:GOARCH -ErrorAction SilentlyContinue } else { $env:GOARCH = $previousGOARCH }
    Pop-Location
}
