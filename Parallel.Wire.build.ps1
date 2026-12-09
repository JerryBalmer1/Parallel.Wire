<#
.SYNOPSIS
    Invoke-Build script for Parallel.Wire. All Go work happens in a container.
.EXAMPLE
    Invoke-Build Test
    Invoke-Build Test -TestArgs '-run','TestName','-v'
    Invoke-Build Build
    Invoke-Build Clean -Purge
#>
param(
    # podman or docker; default: $env:WIRE_CONTAINER_RUNTIME, else podman, else docker.
    [string]$Runtime = $env:WIRE_CONTAINER_RUNTIME,
    # Extra arguments appended to `go test ./...` (e.g. '-run','TestX','-v').
    [string[]]$TestArgs = @(),
    # Clean only: also remove the Go cache volumes.
    [switch]$Purge
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$Root     = $BuildRoot
$Image    = 'parallel-wire-build:go1.26'
$ModVol   = 'wire-gomod'
$CacheVol = 'wire-gocache'
$Targets  = @(
    @{ OS = 'linux';   Arch = 'amd64'; Exe = 'wire' }
    @{ OS = 'linux';   Arch = 'arm64'; Exe = 'wire' }
    @{ OS = 'windows'; Arch = 'amd64'; Exe = 'wire.exe' }
    @{ OS = 'darwin';  Arch = 'arm64'; Exe = 'wire' }
)

function Get-Runtime {
    if ($script:Runtime) {
        if (-not (Get-Command $script:Runtime -ErrorAction SilentlyContinue)) {
            throw "Container runtime '$($script:Runtime)' not found on PATH."
        }
        return $script:Runtime
    }
    foreach ($c in 'podman', 'docker') {
        if (Get-Command $c -ErrorAction SilentlyContinue) { return $c }
    }
    throw 'No container runtime found: install podman or docker (or set WIRE_CONTAINER_RUNTIME / -Runtime).'
}

# Run the container CLI; throw on non-zero exit.
function Invoke-Container {
    param([string[]]$CliArgs)
    $rt = Get-Runtime
    & $rt @CliArgs
    if ($LASTEXITCODE -ne 0) { throw "$rt $($CliArgs -join ' ') failed with exit code $LASTEXITCODE" }
}

# Run a shell script inside the build image with the repo mounted at /src.
function Invoke-InContainer {
    param([string]$Script, [string[]]$ScriptArgs = @())
    $Script = $Script.Replace("`r", "")   # tolerate CRLF checkouts
    $rt  = Get-Runtime
    $src = $Root
    if ($IsWindows) { $src = $Root.Replace([string][char]92, '/') }   # C:/path form works for docker and podman
    # SELinux relabel (:Z) only matters for podman on Linux hosts.
    $mount = "${src}:/src"
    if ($rt -eq 'podman' -and -not $IsWindows) { $mount += ':Z' }
    $cli = @('run', '--rm',
        '-v', $mount,
        '-v', "${ModVol}:/go/pkg/mod",
        '-v', "${CacheVol}:/root/.cache/go-build",
        '-w', '/src',
        $Image, 'sh', '-c', $Script, 'wire-build') + $ScriptArgs
    Invoke-Container $cli
}

task Image {
    Invoke-Container @('build', '-t', $Image, '-f', (Join-Path $Root 'Dockerfile'), $Root)
}

task Test Image, {
    $script = @'
set -eu
bad=$(gofmt -l .)
if [ -n "$bad" ]; then echo "gofmt needed on:"; echo "$bad"; exit 1; fi
go vet ./...
go test ./... "$@"
'@
    Invoke-InContainer $script $TestArgs
}

task Build Image, {
    $version = 'dev'
    if (Get-Command git -ErrorAction SilentlyContinue) {
        $v = & git -C $Root describe --tags --always --dirty 2>$null
        if ($LASTEXITCODE -eq 0 -and $v) { $version = ("$v").Trim() -replace '[^A-Za-z0-9._+-]', '_' }
    }
    Write-Build Cyan "version: $version"
    $script = @'
set -eu
ver="$1"
for t in linux/amd64/wire linux/arm64/wire windows/amd64/wire.exe darwin/arm64/wire; do
  os=${t%%/*}; rest=${t#*/}; arch=${rest%%/*}; exe=${rest#*/}
  echo "building $os/$arch"
  mkdir -p "dist/$os-$arch"
  GOOS=$os GOARCH=$arch CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$ver" -o "dist/$os-$arch/$exe" ./cmd/wire
done
'@
    Invoke-InContainer $script @($version)
    $missing = foreach ($t in $Targets) {
        $p = Join-Path $Root "dist/$($t.OS)-$($t.Arch)/$($t.Exe)"
        if (-not (Test-Path -LiteralPath $p -PathType Leaf)) { $p }
    }
    if ($missing) { throw "Missing build outputs:`n$($missing -join "`n")" }
    foreach ($t in $Targets) { Write-Build Green "dist/$($t.OS)-$($t.Arch)/$($t.Exe)" }
}

task Clean {
    remove (Join-Path $Root 'dist')
    if ($Purge) {
        $rt = Get-Runtime
        foreach ($v in $ModVol, $CacheVol) {
            & $rt volume rm -f $v
            if ($LASTEXITCODE -ne 0) { throw "$rt volume rm $v failed ($LASTEXITCODE)" }
        }
    }
}

task . Test, Build
