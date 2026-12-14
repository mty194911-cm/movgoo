[CmdletBinding()]
param(
    [Parameter(Mandatory)] [string] $Go,
    [Parameter(Mandatory)] [string] $Directory,
    [switch] $WindowsClock
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Push-Location $root
try {
    $module = & $Go list -m -f '{{.Dir}}' github.com/quic-go/quic-go
    if ($LASTEXITCODE -ne 0 -or -not $module) { throw 'Cannot obtain the pinned quic-go module.' }

    New-Item -ItemType Directory -Path $Directory -Force | Out-Null
    $Directory = (Resolve-Path -LiteralPath $Directory).Path
    $fork = Join-Path $Directory 'quic-go'
    if (Test-Path -LiteralPath $fork) { throw "Build directory is already in use: $Directory" }
    Copy-Item -LiteralPath $module -Destination $fork -Recurse
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'quic_datagram.go.txt') -Destination (Join-Path $fork 'movgoo_datagram.go')
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'quic_h3_datagram.go.txt') -Destination (Join-Path $fork 'http3/movgoo_datagram.go')
    if ($WindowsClock) {
        $clock = Join-Path $fork 'internal/monotime/time.go'
        $old = 'return Time(time.Since(start).Nanoseconds())'
        $contents = [IO.File]::ReadAllText($clock)
        if ([regex]::Matches($contents, [regex]::Escape($old)).Count -ne 1) { throw 'The pinned quic-go clock source has changed.' }
        [IO.File]::SetAttributes($clock, [IO.FileAttributes]::Normal)
        [IO.File]::WriteAllText($clock, $contents.Replace($old, 'return movgooPreciseNow()'), [Text.UTF8Encoding]::new($false))
        Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'quic_clock_windows.go.txt') -Destination (Join-Path $fork 'internal/monotime/movgoo_clock_windows.go')
    }

    $mod = Join-Path $Directory 'movgoo.mod'
    Copy-Item -LiteralPath (Join-Path $root 'go.mod') -Destination $mod
    Copy-Item -LiteralPath (Join-Path $root 'go.sum') -Destination (Join-Path $Directory 'movgoo.sum')
    & $Go mod edit "-modfile=$mod" "-replace=github.com/quic-go/quic-go=$($fork.Replace('\', '/'))"
    if ($LASTEXITCODE -ne 0) { throw 'Cannot select the isolated quic-go source.' }
    $mod
} finally {
    Pop-Location
}
