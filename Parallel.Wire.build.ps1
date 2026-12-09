<#
.SYNOPSIS
    Invoke-Build script for Parallel.Wire. All Go work happens in a container.
.EXAMPLE
    Invoke-Build Test
    Invoke-Build Test -TestArgs '-run','TestName','-v'
    Invoke-Build Build
    Invoke-Build Clean -Purge
    Invoke-Build TestContainer -Runtime docker
    Invoke-Build ?          # list all tasks
#>
param(
    # podman or docker; default: $env:WIRE_CONTAINER_RUNTIME, else podman, else docker.
    # TestContainer: when given, only that runtime is tested; otherwise every runtime found.
    [string]$Runtime = $env:WIRE_CONTAINER_RUNTIME,
    # Extra arguments appended to `go test ./...` (Test and TestRace only; e.g. '-run','TestX','-v').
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

# Run a native program with an exact argument list (no shell quoting), stdin closed,
# stdout and stderr captured separately. Kills the process tree after TimeoutSec.
function Invoke-Native {
    param([string]$File, [string[]]$Arguments = @(), [int]$TimeoutSec = 60)
    $psi = [System.Diagnostics.ProcessStartInfo]::new($File)
    foreach ($a in $Arguments) { $psi.ArgumentList.Add($a) }
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError  = $true
    $psi.RedirectStandardInput  = $true
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow  = $true
    $p = [System.Diagnostics.Process]::Start($psi)
    $p.StandardInput.Close()
    $o = $p.StandardOutput.ReadToEndAsync()
    $e = $p.StandardError.ReadToEndAsync()
    $timedOut = -not $p.WaitForExit($TimeoutSec * 1000)
    if ($timedOut) { try { $p.Kill($true) } catch { } }
    $p.WaitForExit()
    [pscustomobject]@{ ExitCode = $p.ExitCode; Stdout = $o.Result; Stderr = $e.Result; TimedOut = $timedOut }
}

function Get-HostWireBinary {
    $arch = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString()
    if     ($IsWindows -and $arch -eq 'X64')   { $rel = 'dist/windows-amd64/wire.exe' }
    elseif ($IsLinux   -and $arch -eq 'X64')   { $rel = 'dist/linux-amd64/wire' }
    elseif ($IsLinux   -and $arch -eq 'Arm64') { $rel = 'dist/linux-arm64/wire' }
    elseif ($IsMacOS   -and $arch -eq 'Arm64') { $rel = 'dist/darwin-arm64/wire' }
    else { throw "TestContainer: no native wire binary for this host ($arch)." }
    $p = Join-Path $Root $rel
    if (-not (Test-Path -LiteralPath $p -PathType Leaf)) { throw "TestContainer: $rel missing; run 'Invoke-Build Build' first." }
    $p
}

# Wait until a unix socket accepts connections (or the daemon dies / time runs out).
function Wait-WireSocket {
    param([string]$Path, [System.Diagnostics.Process]$Proc, [int]$TimeoutSec = 15)
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSec)
    while ([DateTime]::UtcNow -lt $deadline) {
        if ($Proc.HasExited) { return $false }
        if (Test-Path -LiteralPath $Path) {
            $s = [System.Net.Sockets.Socket]::new([System.Net.Sockets.AddressFamily]::Unix,
                [System.Net.Sockets.SocketType]::Stream, [System.Net.Sockets.ProtocolType]::Unspecified)
            try {
                $s.Connect([System.Net.Sockets.UnixDomainSocketEndPoint]::new($Path))
                return $true
            } catch { } finally { $s.Dispose() }
        }
        Start-Sleep -Milliseconds 200
    }
    $false
}

function Test-OneRuntime {
    param([string]$Rt, [string]$HostBin)
    $check = {
        param([string]$Name, [bool]$Ok, [string]$Detail = '')
        $script:CtResults.Add([pscustomobject]@{ Runtime = $Rt; Name = $Name; Ok = $Ok })
        if ($Ok) { Write-Build Green "  PASS [$Rt] $Name" }
        else { Write-Build Red "  FAIL [$Rt] $Name $Detail" }
    }
    $alpine = 'docker.io/library/alpine:3'
    $name   = "wiretest-$Rt-$([guid]::NewGuid().ToString('N').Substring(0, 8))"
    $tmp    = Join-Path ([System.IO.Path]::GetTempPath()) "wt$([guid]::NewGuid().ToString('N').Substring(0, 8))"
    $state  = Join-Path $tmp 'state'
    $sock   = Join-Path ([System.IO.Path]::GetTempPath()) "w$([guid]::NewGuid().ToString('N').Substring(0, 8)).sock"
    $dOut   = Join-Path $tmp 'daemon.out.txt'
    $dErr   = Join-Path $tmp 'daemon.err.txt'
    $daemon = $null
    $created = $false
    $failed  = $false
    Write-Build Cyan "TestContainer: runtime $Rt, container $name"
    try {
        New-Item -ItemType Directory -Force $state | Out-Null
        if ($sock.Length -ge 100) { throw "socket path too long: $sock" }

        # (1) image
        & $Rt image inspect $alpine *> $null
        if ($LASTEXITCODE -ne 0) {
            Write-Build Cyan "pulling $alpine"
            & $Rt pull $alpine
            if ($LASTEXITCODE -ne 0) { throw "$Rt pull $alpine failed" }
        }

        # (2) linux binary matching the container architecture
        $m = Invoke-Native $Rt @('run', '--rm', $alpine, 'uname', '-m') 120
        if ($m.ExitCode -ne 0) { throw "$Rt run uname -m failed: $($m.Stderr)" }
        $carch = switch ($m.Stdout.Trim()) { 'x86_64' { 'amd64' } 'aarch64' { 'arm64' } 'arm64' { 'arm64' } default { throw "unknown container arch '$($m.Stdout.Trim())'" } }
        $linuxBin = Join-Path $Root "dist/linux-$carch/wire"
        if (-not (Test-Path -LiteralPath $linuxBin -PathType Leaf)) { throw "dist/linux-$carch/wire missing; run 'Invoke-Build Build' first." }

        # (3) container, binary bind-mounted read-only at /wire; fall back to cp
        $src = $linuxBin
        if ($IsWindows) { $src = $linuxBin.Replace([string][char]92, '/') }
        $opts = 'ro'
        if ($Rt -eq 'podman' -and -not $IsWindows) { $opts += ',Z' }
        $viaMount = $false
        $r = Invoke-Native $Rt @('run', '-d', '--name', $name, '-v', "${src}:/wire:$opts", $alpine, 'sleep', '3600') 120
        if ($r.ExitCode -eq 0) {
            $created = $true
            $v = Invoke-Native $Rt @('exec', $name, '/wire', 'version') 30
            $viaMount = ($v.ExitCode -eq 0)
        }
        if (-not $viaMount) {
            Write-Build Yellow "bind mount of /wire unusable ($($r.Stderr.Trim())); falling back to $Rt cp"
            & $Rt rm -f $name *> $null
            $created = $false
            $r = Invoke-Native $Rt @('run', '-d', '--name', $name, $alpine, 'sleep', '3600') 120
            if ($r.ExitCode -ne 0) { throw "$Rt run failed: $($r.Stderr)" }
            $created = $true
            & $Rt cp $linuxBin "${name}:/wire"
            if ($LASTEXITCODE -ne 0) { throw "$Rt cp failed" }
            & $Rt exec $name chmod +x /wire
            if ($LASTEXITCODE -ne 0) { throw "$Rt exec chmod failed" }
            $v = Invoke-Native $Rt @('exec', $name, '/wire', 'version') 30
            if ($v.ExitCode -ne 0) { throw "/wire not executable in container: $($v.Stderr)" }
        }
        Write-Build Cyan "container ready (binary via $(if ($viaMount) { 'bind mount' } else { 'cp' })): $($v.Stdout.Trim())"

        # (4) native host daemon
        $dargs = @('daemon', '--transport', 'podman', '--container', $name, '--runtime', $Rt,
            '--state-dir', "`"$state`"", '--socket', "`"$sock`"")
        $daemon = Start-Process -FilePath $HostBin -ArgumentList $dargs -PassThru -WindowStyle Hidden `
            -RedirectStandardOutput $dOut -RedirectStandardError $dErr
        $up = Wait-WireSocket $sock $daemon 15
        & $check 'daemon accepts connections' $up
        if (-not $up) { throw 'daemon did not come up' }

        # (5a) exec session: separate stdout/stderr, exit code
        $a = Invoke-Native $HostBin @('run', '--socket', $sock, '--', 'sh', '-c', 'echo out; echo err >&2; exit 3') 60
        $aId = if ($a.Stderr -match 'wire: session (\S+)') { $Matches[1] } else { $null }
        & $check 'run: stdout is exactly "out"' ($a.Stdout.TrimEnd("`r", "`n") -eq 'out') "stdout=[$($a.Stdout)]"
        & $check 'run: stderr has "err" and session line, not on stdout' (($a.Stderr -match '(?m)^err\r?$') -and $aId -and ($a.Stdout -notmatch 'err|wire: session')) "stderr=[$($a.Stderr)]"
        & $check 'run: exit code 3' ($a.ExitCode -eq 3 -and -not $a.TimedOut) "exit=$($a.ExitCode) timedOut=$($a.TimedOut)"

        # (5b) fd 3 event
        $script3 = @'
echo '{"type":"text","stream":"build","data":"hi"}' >&3
'@
        $b = Invoke-Native $HostBin @('run', '--socket', $sock, '--', 'sh', '-c', $script3.Trim()) 60
        $bId = if ($b.Stderr -match 'wire: session (\S+)') { $Matches[1] } else { $null }
        $hit = $null
        if ($bId) {
            for ($i = 0; $i -lt 10 -and -not $hit; $i++) {
                $ev = Invoke-Native $HostBin @('events', '--socket', $sock, '--from-seq', '1', $bId) 20
                foreach ($line in ($ev.Stdout -split "`r?`n")) {
                    if (-not $line.Trim()) { continue }
                    try { $o = $line | ConvertFrom-Json } catch { continue }
                    if ($o.origin -eq 'child' -and $o.type -eq 'text' -and $o.stream -eq 'build' -and $o.seq -eq 2) { $hit = $o }
                }
                if (-not $hit) { Start-Sleep -Milliseconds 500 }
            }
        }
        & $check 'events: child text/build event with seq 2' ([bool]$hit) "session=$bId"

        # (5c) pty size
        $c = Invoke-Native $HostBin @('run', '--socket', $sock, '--pty', '--cols', '100', '--rows', '30', '--', 'stty', 'size') 60
        $cId = if ($c.Stderr -match 'wire: session (\S+)') { $Matches[1] } else { $null }
        $sizeOk = [bool](($c.Stdout -split "`n") | Where-Object { $_.Trim("`r", ' ') -eq '30 100' })
        & $check 'pty: stty size prints "30 100"' $sizeOk "stdout=[$($c.Stdout)]"

        # (5d) recordings
        $want = @()
        if ($aId) { $want += 'events.ndjson', 'meta.json', 'stdout.log' | ForEach-Object { @{ Id = $aId; File = $_ } } }
        if ($cId) { $want += @{ Id = $cId; File = 'pty.cast' } }
        $missing = @($want | Where-Object { -not (Test-Path -LiteralPath (Join-Path $state "sessions/$($_.Id)/$($_.File)") -PathType Leaf) } |
            ForEach-Object { "$($_.Id)/$($_.File)" })
        & $check 'recordings: events.ndjson, meta.json, stdout.log (exec) and pty.cast (pty)' ($aId -and $cId -and $missing.Count -eq 0) "missing=[$($missing -join ', ')]"
    }
    catch {
        & $check "harness: $($_.Exception.Message)" $false
    }
    finally {
        $failed = [bool]($script:CtResults | Where-Object { $_.Runtime -eq $Rt -and -not $_.Ok })
        if ($failed) {
            Write-Build Yellow "--- diagnostics for $Rt ---"
            foreach ($f in $dOut, $dErr) {
                if (Test-Path -LiteralPath $f) { Write-Build Yellow "[$f]"; Get-Content -LiteralPath $f | Write-Host }
            }
            if ($created) { Write-Build Yellow "[$Rt logs $name]"; & $Rt logs $name 2>&1 | Write-Host }
        }
        if ($daemon -and -not $daemon.HasExited) {
            if ($IsWindows) { & taskkill /PID $daemon.Id /T /F *> $null } else { Stop-Process -Id $daemon.Id -Force -ErrorAction SilentlyContinue }
        }
        & $Rt rm -f $name *> $null
        Remove-Item -LiteralPath $sock -Force -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 300
        Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
    }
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

# Race detector needs cgo (gcc is in the golang image); everything else stays CGO_ENABLED=0.
# The e2e tests build the wire binary themselves with CGO_ENABLED=0, overriding this env.
task TestRace Image, {
    $script = @'
set -eu
CGO_ENABLED=1 go test -race ./... "$@"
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

# go vet + go test of the packages that build on Windows, with the HOST Go toolchain.
task TestWindows {
    if (-not (Get-Command go -CommandType Application -ErrorAction SilentlyContinue)) {
        throw 'TestWindows: no host Go toolchain found on PATH (install Go, or skip this task).'
    }
    $old = $env:CGO_ENABLED
    $env:CGO_ENABLED = '0'
    Push-Location $Root
    try {
        $pkgs = @(& go list -e -f '{{if .GoFiles}}{{.ImportPath}}{{end}}' ./... 2>$null | Where-Object { $_ })
        if ($LASTEXITCODE -ne 0) { throw "go list failed with exit code $LASTEXITCODE" }
        if ($pkgs.Count -eq 0) { throw 'TestWindows: go list found no packages with Go files for this platform.' }
        Write-Build Cyan "host: $(& go version)"
        Write-Build Cyan "packages: $($pkgs -join ' ')"
        & go vet @pkgs
        if ($LASTEXITCODE -ne 0) { throw "go vet failed ($LASTEXITCODE)" }
        & go test @pkgs
        if ($LASTEXITCODE -ne 0) { throw "go test failed ($LASTEXITCODE)" }
    }
    finally {
        Pop-Location
        if ($null -eq $old) { Remove-Item Env:CGO_ENABLED -ErrorAction SilentlyContinue } else { $env:CGO_ENABLED = $old }
    }
}

# Host-native daemon + container transport against every runtime found. Needs Build output in dist/.
task TestContainer {
    if (-not (Test-Path -LiteralPath (Join-Path $Root 'dist') -PathType Container)) {
        throw "TestContainer: dist/ missing; run 'Invoke-Build Build' first."
    }
    $hostBin = Get-HostWireBinary
    if ($Runtime) {
        $rts = @(Get-Runtime)
    } else {
        $rts = @('podman', 'docker' | Where-Object { Get-Command $_ -ErrorAction SilentlyContinue })
        if ($rts.Count -eq 0) { throw 'TestContainer: no container runtime found (podman or docker).' }
        foreach ($c in 'podman', 'docker') { if ($rts -notcontains $c) { Write-Build Yellow "TestContainer: $c not found on PATH, NOT tested." } }
    }
    $script:CtResults = [System.Collections.Generic.List[object]]::new()
    foreach ($rt in $rts) { Test-OneRuntime $rt $hostBin | Out-Null }
    $all = $script:CtResults
    Write-Build Cyan 'TestContainer summary:'
    foreach ($r in $all) {
        if ($r.Ok) { Write-Build Green "  PASS [$($r.Runtime)] $($r.Name)" } else { Write-Build Red "  FAIL [$($r.Runtime)] $($r.Name)" }
    }
    $bad = @($all | Where-Object { -not $_.Ok })
    if ($bad.Count) { throw "TestContainer: $($bad.Count) check(s) failed on: $((($bad | ForEach-Object Runtime) | Select-Object -Unique) -join ', ')" }
}

task . Test, TestRace, Build, TestWindows, TestContainer
