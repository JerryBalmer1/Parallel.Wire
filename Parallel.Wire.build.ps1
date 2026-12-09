<#
.SYNOPSIS
    Invoke-Build script for Parallel.Wire. All Go work happens in a container.
.EXAMPLE
    Invoke-Build Test
    Invoke-Build Test -TestArgs '-run','TestName','-v'
    Invoke-Build Build
    Invoke-Build Clean -Purge
    Invoke-Build TestContainer -Runtime docker
    Invoke-Build TestEmbed -Runtime docker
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

# Full path of a container runtime (a name such as 'podman' or an explicit path), or $null.
# Looks on PATH first, then the default Windows install locations of podman.
function Resolve-Runtime {
    param([string]$Name)
    if ($Name -match '[\\/]') {
        if (Test-Path -LiteralPath $Name -PathType Leaf) { return (Resolve-Path -LiteralPath $Name).Path }
        return $null
    }
    $c = Get-Command $Name -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($c) { return $c.Source }
    if ($IsWindows -and $Name -eq 'podman') {
        foreach ($base in $env:ProgramFiles, $env:LOCALAPPDATA) {
            if (-not $base) { continue }
            $cands = if ($base -eq $env:ProgramFiles) { @('RedHat\Podman\podman.exe', 'Podman\podman.exe') } else { @('Programs\Podman\podman.exe') }
            foreach ($rel in $cands) {
                $p = Join-Path $base $rel
                if (Test-Path -LiteralPath $p -PathType Leaf) { return $p }
            }
        }
    }
    $null
}

# Display name ('podman' / 'docker') of a runtime path or name.
function Get-RuntimeName {
    param([string]$Rt)
    [System.IO.Path]::GetFileNameWithoutExtension($Rt).ToLowerInvariant()
}

# Full path of the runtime to use (-Runtime / WIRE_CONTAINER_RUNTIME, else podman, else docker).
function Get-Runtime {
    if ($script:Runtime) {
        $p = Resolve-Runtime $script:Runtime
        if (-not $p) { throw "Container runtime '$($script:Runtime)' not found on PATH or in the default install locations." }
        return $p
    }
    foreach ($c in 'podman', 'docker') {
        $p = Resolve-Runtime $c
        if ($p) { return $p }
    }
    throw 'No container runtime found: install podman or docker (or set WIRE_CONTAINER_RUNTIME / -Runtime).'
}

# Runtimes to test: @{ Label = 'podman'|'docker'; Path = <full path> }. -Runtime restricts to one.
function Get-TestRuntimes {
    param([string]$TaskName)
    if ($script:Runtime) {
        $p = Get-Runtime
        return @(@{ Label = (Get-RuntimeName $p); Path = $p })
    }
    $list = @()
    foreach ($c in 'podman', 'docker') {
        $p = Resolve-Runtime $c
        if ($p) { $list += @{ Label = $c; Path = $p } } else { Write-Build Yellow "${TaskName}: $c not found (PATH or default install locations), NOT tested." }
    }
    if ($list.Count -eq 0) { throw "${TaskName}: no container runtime found (podman or docker)." }
    $list
}

# Run the container CLI; throw on non-zero exit.
function Invoke-Container {
    param([string[]]$CliArgs)
    $rt = Get-Runtime
    & $rt @CliArgs
    if ($LASTEXITCODE -ne 0) { throw "$(Get-RuntimeName $rt) $($CliArgs -join ' ') failed with exit code $LASTEXITCODE" }
}

# Version string used by Build and Release: git describe (sanitized), or 'dev'.
function Get-WireVersion {
    $version = 'dev'
    if (Get-Command git -ErrorAction SilentlyContinue) {
        $v = & git -C $Root describe --tags --always --dirty 2>$null
        if ($LASTEXITCODE -eq 0 -and $v) { $version = ("$v").Trim() -replace '[^A-Za-z0-9._+-]', '_' }
    }
    $version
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
    if ((Get-RuntimeName $rt) -eq 'podman' -and -not $IsWindows) { $mount += ':Z' }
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
    param([string]$File, [string[]]$Arguments = @(), [int]$TimeoutSec = 60, [string]$WorkDir = '', [hashtable]$Env = @{})
    $psi = [System.Diagnostics.ProcessStartInfo]::new($File)
    if ($WorkDir) { $psi.WorkingDirectory = $WorkDir }
    foreach ($k in $Env.Keys) { $psi.Environment[[string]$k] = [string]$Env[$k] }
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

# Image + container for one runtime: pulls alpine if needed, picks the linux binary matching the
# container architecture, starts the container with the binary bind-mounted read-only at /wire
# (falls back to `cp`) and checks `/wire version`. Throws on failure. The caller must always
# `<rt> rm -f <name>` afterwards (the container may exist even when this throws).
function Initialize-WireContainer {
    param([string]$Rt, [string]$Name, [switch]$NetworkNone)
    $alpine = 'docker.io/library/alpine:3'
    $netArgs = if ($NetworkNone) { @('--network', 'none') } else { @() }
    & $Rt image inspect $alpine *> $null
    if ($LASTEXITCODE -ne 0) {
        Write-Build Cyan "pulling $alpine"
        & $Rt pull $alpine
        if ($LASTEXITCODE -ne 0) { throw "$Rt pull $alpine failed" }
    }
    $m = Invoke-Native $Rt @('run', '--rm', $alpine, 'uname', '-m') 120
    if ($m.ExitCode -ne 0) { throw "$Rt run uname -m failed: $($m.Stderr)" }
    $carch = switch ($m.Stdout.Trim()) { 'x86_64' { 'amd64' } 'aarch64' { 'arm64' } 'arm64' { 'arm64' } default { throw "unknown container arch '$($m.Stdout.Trim())'" } }
    $linuxBin = Join-Path $Root "dist/linux-$carch/wire"
    if (-not (Test-Path -LiteralPath $linuxBin -PathType Leaf)) { throw "dist/linux-$carch/wire missing; run 'Invoke-Build Build' first." }

    $src = $linuxBin
    if ($IsWindows) { $src = $linuxBin.Replace([string][char]92, '/') }
    $opts = 'ro'
    if ((Get-RuntimeName $Rt) -eq 'podman' -and -not $IsWindows) { $opts += ',Z' }
    $viaMount = $false
    $r = Invoke-Native $Rt (@('run', '-d', '--name', $Name) + $netArgs + @('-v', "${src}:/wire:$opts", $alpine, 'sleep', '3600')) 120
    if ($r.ExitCode -eq 0) {
        $v = Invoke-Native $Rt @('exec', $Name, '/wire', 'version') 30
        $viaMount = ($v.ExitCode -eq 0)
    }
    if (-not $viaMount) {
        Write-Build Yellow "bind mount of /wire unusable ($($r.Stderr.Trim())); falling back to $Rt cp"
        & $Rt rm -f $Name *> $null
        $r = Invoke-Native $Rt (@('run', '-d', '--name', $Name) + $netArgs + @($alpine, 'sleep', '3600')) 120
        if ($r.ExitCode -ne 0) { throw "$Rt run failed: $($r.Stderr)" }
        & $Rt cp $linuxBin "${Name}:/wire"
        if ($LASTEXITCODE -ne 0) { throw "$Rt cp failed" }
        & $Rt exec $Name chmod +x /wire
        if ($LASTEXITCODE -ne 0) { throw "$Rt exec chmod failed" }
        $v = Invoke-Native $Rt @('exec', $Name, '/wire', 'version') 30
        if ($v.ExitCode -ne 0) { throw "/wire not executable in container: $($v.Stderr)" }
    }
    $version = $v.Stdout.Trim()
    Write-Build Cyan "container ready (binary via $(if ($viaMount) { 'bind mount' } else { 'cp' })): $version"
    [pscustomobject]@{ Name = $Name; ViaMount = $viaMount; Version = $version; WirePath = '/wire' }
}

# Property of a parsed JSON object, or $null when absent (StrictMode-safe).
function Get-JsonProp {
    param($Obj, [string]$Path)
    foreach ($seg in $Path.Split('.')) {
        if ($null -eq $Obj) { return $null }
        $pr = $Obj.PSObject.Properties[$seg]
        if (-not $pr) { return $null }
        $Obj = $pr.Value
    }
    $Obj
}

# Parse NDJSON lines (events output) into objects, skipping anything that is not JSON.
function ConvertFrom-Ndjson {
    param([string]$Text)
    foreach ($line in ($Text -split "`r?`n")) {
        if (-not $line.Trim()) { continue }
        try { $line | ConvertFrom-Json } catch { }
    }
}

# Start a long-running `wire run` in the background with stdout/stderr going to files.
# Arguments with spaces must be pre-quoted by the caller. Returns the process and file paths.
function Start-WireRunBg {
    param([string]$HostBin, [string[]]$RunArgs, [string]$Dir, [string]$Tag)
    $o = Join-Path $Dir "$Tag.out.txt"
    $e = Join-Path $Dir "$Tag.err.txt"
    $p = Start-Process -FilePath $HostBin -ArgumentList $RunArgs -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput $o -RedirectStandardError $e
    [pscustomobject]@{ Proc = $p; Out = $o; Err = $e }
}

function Get-BgSessionId {
    param($Bg, [int]$TimeoutSec = 20)
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSec)
    while ([DateTime]::UtcNow -lt $deadline) {
        if (Test-Path -LiteralPath $Bg.Err) {
            $t = Get-Content -LiteralPath $Bg.Err -Raw -ErrorAction SilentlyContinue
            if ($t -and $t -match 'wire: session (\S+)') { return $Matches[1] }
        }
        if ($Bg.Proc.HasExited) { break }
        Start-Sleep -Milliseconds 200
    }
    $null
}

function Stop-ProcessTree {
    param($Proc)
    if ($Proc -and -not $Proc.HasExited) {
        if ($IsWindows) { & taskkill /PID $Proc.Id /T /F *> $null } else { Stop-Process -Id $Proc.Id -Force -ErrorAction SilentlyContinue }
    }
}

# The daemon + session checks against one container, in one network mode ($Mode is the check-name prefix:
# 'net on' or 'network none'). $Label is the display name of the runtime, $Rt its full path.
function Test-DaemonChecks {
    param([string]$Label, [string]$Rt, [string]$HostBin, [string]$Mode, [switch]$NetworkNone)
    $check = {
        param([string]$Name, [bool]$Ok, [string]$Detail = '')
        $full = "[$Mode] $Name"
        $script:CtResults.Add([pscustomobject]@{ Runtime = $Label; Name = $full; Ok = $Ok })
        if ($Ok) { Write-Build Green "  PASS [$Label] $full" }
        else { Write-Build Red "  FAIL [$Label] $full $Detail" }
    }
    $nn     = if ($NetworkNone) { 'nn-' } else { '' }
    $name   = "wiretest-$Label-$nn$([guid]::NewGuid().ToString('N').Substring(0, 8))"
    $tmp    = Join-Path ([System.IO.Path]::GetTempPath()) "wt$([guid]::NewGuid().ToString('N').Substring(0, 8))"
    $state  = Join-Path $tmp 'state'
    $sock   = Join-Path ([System.IO.Path]::GetTempPath()) "w$([guid]::NewGuid().ToString('N').Substring(0, 8)).sock"
    $dOut   = Join-Path $tmp 'daemon.out.txt'
    $dErr   = Join-Path $tmp 'daemon.err.txt'
    $daemon = $null
    $sl = $null
    $mk = $null
    $created = $false
    $failed  = $false
    Write-Build Cyan "TestContainer: runtime $Label, mode '$Mode', container $name"
    try {
        New-Item -ItemType Directory -Force $state | Out-Null
        if ($sock.Length -ge 100) { throw "socket path too long: $sock" }

        # (1)-(3) alpine container with the linux wire binary at /wire
        $created = $true   # set before the call: the finally block removes the name either way
        $ctr = @(Initialize-WireContainer $Rt $name -NetworkNone:$NetworkNone)[-1]   # [-1]: Write-Build lines may share the output stream
        & $check "container binary reachable at /wire (via $(if ($ctr.ViaMount) { 'bind mount' } else { 'cp' }))" ([bool]$ctr.Version) "version=[$($ctr.Version)]"

        if ($NetworkNone) {
            $ins = Invoke-Native $Rt @('inspect', '-f', '{{.HostConfig.NetworkMode}}', $name) 30
            $nd  = Invoke-Native $Rt @('exec', $name, 'cat', '/proc/net/dev') 30
            $ifs = @(($nd.Stdout -split "`r?`n") | Select-Object -Skip 2 | Where-Object { $_.Trim() } | ForEach-Object { ($_ -split ':')[0].Trim() })
            & $check 'container has no network (--network none)' ($ins.ExitCode -eq 0 -and $ins.Stdout.Trim() -eq 'none' -and $nd.ExitCode -eq 0 -and $ifs.Count -ge 1 -and @($ifs | Where-Object { $_ -ne 'lo' }).Count -eq 0) "NetworkMode=[$($ins.Stdout.Trim())] interfaces=[$($ifs -join ',')]"
        }

        # (4) native host daemon
        $dargs = @('daemon', '--transport', 'container', '--container', $name, '--runtime', "`"$Rt`"",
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

        # (6a) wire version --json: host binary, and inside the container the same proto_version
        $hv = Invoke-Native $HostBin @('version', '--json') 30
        $hvj = $null
        try { $hvj = $hv.Stdout | ConvertFrom-Json } catch { }
        $hvOk = ($hv.ExitCode -eq 0 -and (Get-JsonProp $hvj 'proto_version') -ge 1 -and (Get-JsonProp $hvj 'os') -and (Get-JsonProp $hvj 'arch'))
        & $check 'version --json (host): proto_version, os, arch' ([bool]$hvOk) "stdout=[$($hv.Stdout)] stderr=[$($hv.Stderr)]"
        $cv = Invoke-Native $Rt @('exec', $name, '/wire', 'version', '--json') 30
        $cvj = $null
        try { $cvj = $cv.Stdout | ConvertFrom-Json } catch { }
        & $check 'version --json (container) has the same proto_version as the host' ([bool]($hvOk -and $cvj -and (Get-JsonProp $cvj 'proto_version') -eq (Get-JsonProp $hvj 'proto_version'))) "container=[$($cv.Stdout)] $($cv.Stderr)"

        # (6b) transport name in the session.started event of the pty session
        $startedOk = $false
        if ($cId) {
            $ev = Invoke-Native $HostBin @('events', '--socket', $sock, '--from-seq', '1', $cId) 8
            $st = @(ConvertFrom-Ndjson $ev.Stdout | Where-Object { (Get-JsonProp $_ 'type') -eq 'session.started' })
            $startedOk = ($st.Count -ge 1 -and (Get-JsonProp $st[0] 'transport') -eq 'container')
        }
        & $check 'events: session.started has transport "container"' $startedOk "session=$cId"

        # (6c) wire wait
        $d = Join-Path $tmp 'bg'
        New-Item -ItemType Directory -Force $d | Out-Null
        $sl = Start-WireRunBg $HostBin @('run', '--socket', "`"$sock`"", '--', 'sleep', '2') $d 'sleep'
        $slId = Get-BgSessionId $sl
        $w1 = $null
        if ($slId) { $w1 = Invoke-Native $HostBin @('wait', '--socket', $sock, '--exited', '--timeout-ms', '30000', $slId) 60 }
        & $check 'wait --exited on a running exec session returns 0' ([bool]($w1 -and $w1.ExitCode -eq 0 -and -not $w1.TimedOut)) "session=$slId exit=$($w1.ExitCode) stderr=[$($w1.Stderr)]"
        Stop-ProcessTree $sl.Proc

        $mk = Start-WireRunBg $HostBin @('run', '--socket', "`"$sock`"", '--pty', '--', 'sh', '-c', '"echo MARK_$((1+2)); sleep 30"') $d 'mark'
        $mkId = Get-BgSessionId $mk
        $w2 = $null
        if ($mkId) { $w2 = Invoke-Native $HostBin @('wait', '--socket', $sock, '--text', 'MARK_3', '--timeout-ms', '30000', $mkId) 60 }
        & $check 'wait --text MARK_3 on a pty session returns 0 and prints it' ([bool]($w2 -and $w2.ExitCode -eq 0 -and $w2.Stdout -match 'MARK_3')) "session=$mkId exit=$($w2.ExitCode) stdout=[$($w2.Stdout)] stderr=[$($w2.Stderr)]"
        $w3 = $null
        if ($mkId) { $w3 = Invoke-Native $HostBin @('wait', '--socket', $sock, '--text', 'NEVER_APPEARS_ON_SCREEN', '--timeout-ms', '500', $mkId) 30 }
        & $check 'wait --text NEVER --timeout-ms 500 exits 124' ([bool]($w3 -and $w3.ExitCode -eq 124)) "exit=$($w3.ExitCode) stderr=[$($w3.Stderr)]"
        Stop-ProcessTree $mk.Proc

        # (6d) recording options
        $r1 = Invoke-Native $HostBin @('run', '--socket', $sock, '--record-output=false', '--', 'sh', '-c', 'echo streamed-out') 60
        $r1Id = if ($r1.Stderr -match 'wire: session (\S+)') { $Matches[1] } else { $null }
        $r1Dir = if ($r1Id) { Join-Path $state "sessions/$r1Id" } else { $null }
        $m1 = $null
        for ($i = 0; $i -lt 20 -and $r1Dir; $i++) {
            $mp = Join-Path $r1Dir 'meta.json'
            if (Test-Path -LiteralPath $mp) {
                try { $m1 = Get-Content -LiteralPath $mp -Raw | ConvertFrom-Json } catch { $m1 = $null }
                if ($m1 -and (Get-JsonProp $m1 'ended') -and (Get-JsonProp $m1 'ended') -notlike '0001-*') { break }
            }
            Start-Sleep -Milliseconds 250
        }
        & $check 'record-output=false: output still streamed to the CLI' ($r1.Stdout -match 'streamed-out') "stdout=[$($r1.Stdout)]"
        & $check 'record-output=false: no stdout.log, meta.json says record.output false' ([bool]($r1Dir -and -not (Test-Path -LiteralPath (Join-Path $r1Dir 'stdout.log')) -and (Get-JsonProp $m1 'record.output') -eq $false)) "dir=$r1Dir meta=[$($m1 | ConvertTo-Json -Compress -Depth 5)]"
        $r2 = Invoke-Native $HostBin @('run', '--socket', $sock, '--pty', '--record-input=true', '--', 'sh', '-c', 'echo pty-in') 60
        $r2Id = if ($r2.Stderr -match 'wire: session (\S+)') { $Matches[1] } else { $null }
        $r2Dir = if ($r2Id) { Join-Path $state "sessions/$r2Id" } else { $null }
        $m2 = $null
        for ($i = 0; $i -lt 20 -and $r2Dir; $i++) {
            $mp = Join-Path $r2Dir 'meta.json'
            if (Test-Path -LiteralPath $mp) { try { $m2 = Get-Content -LiteralPath $mp -Raw | ConvertFrom-Json } catch { $m2 = $null } }
            if ($null -ne (Get-JsonProp $m2 'record.input')) { break }
            Start-Sleep -Milliseconds 250
        }
        & $check 'record-input=true on a pty session: pty.cast exists, meta says record.input true' ([bool]($r2Dir -and (Test-Path -LiteralPath (Join-Path $r2Dir 'pty.cast')) -and (Get-JsonProp $m2 'record.input') -eq $true)) "dir=$r2Dir"

        # (6e) tagged Go suite from the host against this container
        Write-Build Cyan "go test -tags containertest ./internal/ctest/... (container $name, mode '$Mode')"
        $gt = Invoke-Native 'go' @('test', '-tags', 'containertest', '-count=1', '-timeout', '10m', '-run', '^(TestTransportConformance|TestWaitSnapshotAndRecordOptions)$', './internal/ctest/...') 660 $Root @{
            WIRE_TEST_CONTAINER = $name; WIRE_TEST_RUNTIME = $Rt; WIRE_TEST_WIREPATH = '/wire'; CGO_ENABLED = '0' }
        $gtOk = ($gt.ExitCode -eq 0 -and -not $gt.TimedOut)
        if (-not $gtOk) { Write-Host $gt.Stdout; Write-Host $gt.Stderr } else { Write-Host $gt.Stdout }
        & $check 'go containertest (transporttest, wait, record options, snapshot subscribe)' $gtOk "exit=$($gt.ExitCode) timedOut=$($gt.TimedOut)"
    }
    catch {
        & $check "harness: $($_.Exception.Message)" $false
    }
    finally {
        $failed = [bool]($script:CtResults | Where-Object { $_.Runtime -eq $Label -and $_.Name.StartsWith("[$Mode] ") -and -not $_.Ok })
        if ($failed) {
            Write-Build Yellow "--- diagnostics for $Label [$Mode] ---"
            foreach ($f in $dOut, $dErr) {
                if (Test-Path -LiteralPath $f) { Write-Build Yellow "[$f]"; Get-Content -LiteralPath $f | Write-Host }
            }
            if ($created) { Write-Build Yellow "[$Label logs $name]"; & $Rt logs $name 2>&1 | Write-Host }
        }
        foreach ($bg in $sl, $mk) { if ($bg) { Stop-ProcessTree $bg.Proc } }
        Stop-ProcessTree $daemon
        & $Rt rm -f $name *> $null
        Remove-Item -LiteralPath $sock -Force -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 300
        Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
    }
}

# Plain alpine container (no mount, no wire inside); optionally --network none. Returns the container arch.
function New-PlainContainer {
    param([string]$Rt, [string]$Name, [switch]$NetworkNone)
    $alpine = 'docker.io/library/alpine:3'
    & $Rt image inspect $alpine *> $null
    if ($LASTEXITCODE -ne 0) {
        Write-Build Cyan "pulling $alpine"
        & $Rt pull $alpine
        if ($LASTEXITCODE -ne 0) { throw "$Rt pull $alpine failed" }
    }
    $netArgs = if ($NetworkNone) { @('--network', 'none') } else { @() }
    $r = Invoke-Native $Rt (@('run', '-d', '--name', $Name) + $netArgs + @($alpine, 'sleep', '3600')) 120
    if ($r.ExitCode -ne 0) { throw "$Rt run failed: $($r.Stderr)" }
    $m = Invoke-Native $Rt @('exec', $Name, 'uname', '-m') 30
    if ($m.ExitCode -ne 0) { throw "$Rt exec uname -m failed: $($m.Stderr)" }
    switch ($m.Stdout.Trim()) { 'x86_64' { 'amd64' } 'aarch64' { 'arm64' } 'arm64' { 'arm64' } default { throw "unknown container arch '$($m.Stdout.Trim())'" } }
}

# Start a host daemon (container transport) with extra arguments; returns @{ Proc; Up }.
function Start-TestDaemon {
    param([string]$HostBin, [string]$Rt, [string]$Container, [string]$State, [string]$Sock, [string]$Out, [string]$Err, [string[]]$Extra)
    Remove-Item -LiteralPath $Sock -Force -ErrorAction SilentlyContinue
    $dargs = @('daemon', '--transport', 'container', '--container', $Container, '--runtime', "`"$Rt`"",
        '--state-dir', "`"$State`"", '--socket', "`"$Sock`"") + $Extra
    $p = Start-Process -FilePath $HostBin -ArgumentList $dargs -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput $Out -RedirectStandardError $Err
    [pscustomobject]@{ Proc = $p; Up = (Wait-WireSocket $Sock $p 15) }
}

# push_shim end to end: the container has NO mount and no wire inside; the host daemon copies the linux binary.
function Test-PushShim {
    param([string]$Label, [string]$Rt, [string]$HostBin)
    $check = {
        param([string]$Name, [bool]$Ok, [string]$Detail = '')
        $full = "[push-shim] $Name"
        $script:CtResults.Add([pscustomobject]@{ Runtime = $Label; Name = $full; Ok = $Ok })
        if ($Ok) { Write-Build Green "  PASS [$Label] $full" }
        else { Write-Build Red "  FAIL [$Label] $full $Detail" }
    }
    $id   = [guid]::NewGuid().ToString('N').Substring(0, 8)
    $name = "wiretest-$Label-ps-$id"
    $neg  = "wiretest-$Label-psn-$id"
    $tmp  = Join-Path ([System.IO.Path]::GetTempPath()) "wp$id"
    $sock = Join-Path ([System.IO.Path]::GetTempPath()) "p$id.sock"
    $distDir  = Join-Path $Root 'dist'
    $emptyDir = Join-Path $tmp 'emptyshim'
    $dOut = Join-Path $tmp 'daemon.out.txt'
    $dErr = Join-Path $tmp 'daemon.err.txt'
    $daemon = $null
    Write-Build Cyan "TestContainer: runtime $Label, push-shim, containers $name / $neg"
    try {
        New-Item -ItemType Directory -Force (Join-Path $tmp 'state'), (Join-Path $tmp 'state2'), $emptyDir | Out-Null
        if ($sock.Length -ge 100) { throw "socket path too long: $sock" }

        # --- positive: copy into a container with no mount (no network either) ---
        $carch = @(New-PlainContainer $Rt $name -NetworkNone)[-1]   # [-1]: Write-Build lines may share the output stream
        $mnt = Invoke-Native $Rt @('inspect', '-f', '{{len .Mounts}}', $name) 30
        $pre = Invoke-Native $Rt @('exec', $name, 'sh', '-c', 'test ! -e /wire') 30
        & $check 'container starts with no mount and no /wire inside' ($mnt.ExitCode -eq 0 -and $mnt.Stdout.Trim() -eq '0' -and $pre.ExitCode -eq 0) "mounts=[$($mnt.Stdout.Trim())] test-exit=$($pre.ExitCode)"

        $extra = @('--push-shim', '--shim-dir', "`"$distDir`"", '--wire-path', '/wire')
        $d = Start-TestDaemon $HostBin $Rt $name (Join-Path $tmp 'state') $sock $dOut $dErr $extra
        $daemon = $d.Proc
        & $check 'daemon with --push-shim accepts connections' $d.Up
        if (-not $d.Up) { throw 'push-shim daemon did not come up' }

        $a = Invoke-Native $HostBin @('run', '--socket', $sock, '--', 'sh', '-c', 'echo pushed') 90
        & $check 'run through pushed shim: stdout is exactly "pushed", exit 0' ($a.ExitCode -eq 0 -and $a.Stdout.TrimEnd("`r", "`n") -eq 'pushed') "exit=$($a.ExitCode) stdout=[$($a.Stdout)] stderr=[$($a.Stderr)]"

        $hv = Invoke-Native $HostBin @('version', '--json') 30
        $hvj = $null
        try { $hvj = $hv.Stdout | ConvertFrom-Json } catch { }
        $cv = Invoke-Native $Rt @('exec', $name, '/wire', 'version', '--json') 30
        $cvj = $null
        try { $cvj = $cv.Stdout | ConvertFrom-Json } catch { }
        & $check 'pushed /wire version --json has the same proto_version as the host' ([bool]($hvj -and $cvj -and $null -ne (Get-JsonProp $hvj 'proto_version') -and (Get-JsonProp $cvj 'proto_version') -eq (Get-JsonProp $hvj 'proto_version'))) "container=[$($cv.Stdout)] $($cv.Stderr)"

        $ex = Invoke-Native $Rt @('exec', $name, 'sh', '-c', 'test -x /wire && stat -c %a /wire') 30
        & $check 'pushed /wire is executable' ($ex.ExitCode -eq 0) "mode=[$($ex.Stdout.Trim())] $($ex.Stderr)"

        $hostSha = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $distDir "linux-$carch/wire")).Hash.ToLowerInvariant()
        $sha1 = Invoke-Native $Rt @('exec', $name, 'sha256sum', '/wire') 30
        & $check "pushed /wire is byte-identical to dist/linux-$carch/wire (sha256)" ($sha1.ExitCode -eq 0 -and $sha1.Stdout.Trim().StartsWith($hostSha)) "container=[$($sha1.Stdout.Trim())] host=$hostSha"

        # --- restart: the second start must not re-copy (stat inode + mtime unchanged) ---
        $st1 = Invoke-Native $Rt @('exec', $name, 'stat', '-c', '%i %Y', '/wire') 30
        Stop-ProcessTree $daemon
        $daemon = $null
        Start-Sleep -Seconds 2   # mtime has 1 s resolution: a re-copy within the same second would go unnoticed
        $d = Start-TestDaemon $HostBin $Rt $name (Join-Path $tmp 'state') $sock $dOut $dErr $extra
        $daemon = $d.Proc
        $b = $null
        if ($d.Up) { $b = Invoke-Native $HostBin @('run', '--socket', $sock, '--', 'sh', '-c', 'echo pushed-again') 90 }
        $st2 = Invoke-Native $Rt @('exec', $name, 'stat', '-c', '%i %Y', '/wire') 30
        & $check 'daemon restart: second start works' ([bool]($d.Up -and $b -and $b.ExitCode -eq 0 -and $b.Stdout.TrimEnd("`r", "`n") -eq 'pushed-again')) "up=$($d.Up) exit=$($b.ExitCode) stderr=[$($b.Stderr)]"
        & $check 'daemon restart: /wire not re-copied (stat inode+mtime unchanged)' ($st1.ExitCode -eq 0 -and $st2.ExitCode -eq 0 -and $st1.Stdout.Trim() -and $st1.Stdout.Trim() -eq $st2.Stdout.Trim()) "before=[$($st1.Stdout.Trim())] after=[$($st2.Stdout.Trim())]"
        Stop-ProcessTree $daemon
        $daemon = $null

        # --- Go engine: remove /wire so the first engine copies, the second one skips the copy ---
        Invoke-Native $Rt @('exec', $name, 'rm', '-f', '/wire') 30 | Out-Null
        Write-Build Cyan "go test -tags containertest -run TestPushShim ./internal/ctest/... (container $name)"
        $gt = Invoke-Native 'go' @('test', '-tags', 'containertest', '-count=1', '-timeout', '10m', '-run', '^TestPushShim', './internal/ctest/...') 660 $Root @{
            WIRE_TEST_CONTAINER = $name; WIRE_TEST_PUSHCONTAINER = $name; WIRE_TEST_SHIMDIR = $distDir
            WIRE_TEST_RUNTIME = $Rt; WIRE_TEST_WIREPATH = '/wire'; CGO_ENABLED = '0' }
        $gtOk = ($gt.ExitCode -eq 0 -and -not $gt.TimedOut)
        if (-not $gtOk) { Write-Host $gt.Stdout; Write-Host $gt.Stderr } else { Write-Host $gt.Stdout }
        & $check 'go containertest push-shim (engine copies; second engine skips the copy)' $gtOk "exit=$($gt.ExitCode) timedOut=$($gt.TimedOut)"

        # --- negative: no linux binary in --shim-dir ---
        Invoke-Native $Rt @('run', '-d', '--name', $neg, '--network', 'none', 'docker.io/library/alpine:3', 'sleep', '3600') 120 | Out-Null
        $d = Start-TestDaemon $HostBin $Rt $neg (Join-Path $tmp 'state2') $sock $dOut $dErr @('--push-shim', '--shim-dir', "`"$emptyDir`"", '--wire-path', '/wire')
        $daemon = $d.Proc
        $nr = $null
        if ($d.Up) { $nr = Invoke-Native $HostBin @('run', '--socket', $sock, '--', 'sh', '-c', 'echo should-not-run') 60 }
        Start-Sleep -Milliseconds 300
        $logs = (Get-Content -LiteralPath $dOut, $dErr -Raw -ErrorAction SilentlyContinue) -join "`n"
        $text = "$($nr.Stderr)`n$($nr.Stdout)`n$logs"
        # The daemon may refuse to start instead of failing the session; either way the error must mention linux.
        $failed = if ($d.Up) { [bool]($nr -and $nr.ExitCode -ne 0 -and -not $nr.TimedOut) } else { $true }
        & $check 'empty --shim-dir: run fails (non-zero) with an error mentioning linux/architecture' ($failed -and $text -match 'linux') "up=$($d.Up) exit=$($nr.ExitCode) stderr=[$($nr.Stderr)] daemon-log=[$logs]"
    }
    catch {
        & $check "harness: $($_.Exception.Message)" $false
    }
    finally {
        if ($script:CtResults | Where-Object { $_.Runtime -eq $Label -and $_.Name.StartsWith('[push-shim] ') -and -not $_.Ok }) {
            Write-Build Yellow "--- diagnostics for $Label [push-shim] ---"
            foreach ($f in $dOut, $dErr) {
                if (Test-Path -LiteralPath $f) { Write-Build Yellow "[$f]"; Get-Content -LiteralPath $f | Write-Host }
            }
        }
        Stop-ProcessTree $daemon
        foreach ($c in $name, $neg) { & $Rt rm -f $c *> $null }
        Remove-Item -LiteralPath $sock -Force -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 300
        Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
    }
}

# Every container check for one runtime: daemon + sessions with network on, again with --network none,
# then push_shim into a container with no mount.
function Test-OneRuntime {
    param([string]$Label, [string]$Rt, [string]$HostBin)
    Test-DaemonChecks $Label $Rt $HostBin 'net on'
    Test-DaemonChecks $Label $Rt $HostBin 'network none' -NetworkNone
    Test-PushShim $Label $Rt $HostBin
}

# Go source of the embedcheck program written by TestEmbed (a separate module; no daemon, no socket).
$EmbedMain = @'
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/jerrybalmer1/parallel.wire/wire"
	"github.com/jerrybalmer1/parallel.wire/wire/engine"
)

// pipe joins a child process's stdin and stdout into one io.ReadWriteCloser.
// Close closes stdin (which ends the remote shim) and waits, killing after 5 s.
type pipe struct {
	cmd  *exec.Cmd
	in   io.WriteCloser
	out  io.ReadCloser
	once sync.Once
}

func (p *pipe) Read(b []byte) (int, error)  { return p.out.Read(b) }
func (p *pipe) Write(b []byte) (int, error) { return p.in.Write(b) }
func (p *pipe) Close() error {
	p.once.Do(func() {
		p.in.Close()
		done := make(chan struct{})
		go func() { p.cmd.Process.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			p.cmd.Process.Kill()
			<-done
		}
		p.out.Close()
	})
	return nil
}

func fail(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "embedcheck: "+format+"\n", a...)
	os.Exit(1)
}

func main() {
	if len(os.Args) != 5 {
		fail("usage: embedcheck RUNTIME CONTAINER WIREPATH STATEDIR")
	}
	rt, ctr, wirePath, stateDir := os.Args[1], os.Args[2], os.Args[3], os.Args[4]

	open := func(ctx context.Context) (io.ReadWriteCloser, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cmd := exec.Command(rt, "exec", "-i", ctr, wirePath, "shim")
		cmd.Stderr = os.Stderr
		in, err := cmd.StdinPipe()
		if err != nil {
			return nil, err
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			return nil, err
		}
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		return &pipe{cmd: cmd, in: in, out: out}, nil
	}

	eng, err := engine.New(engine.Options{StateDir: stateDir, Transport: engine.PipeTransport(open), TransportName: "container"})
	if err != nil {
		fail("engine.New: %v", err)
	}
	defer eng.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	info, err := eng.Create(ctx, wire.CreateParams{Kind: "exec", Argv: []string{"sh", "-c", "echo embed-ok"}, Paused: true})
	if err != nil {
		fail("Create: %v", err)
	}
	sub, err := eng.SubscribeStream(ctx, info.ID, "stdout")
	if err != nil {
		fail("SubscribeStream: %v", err)
	}
	if err := eng.Start(ctx, info.ID); err != nil {
		fail("Start: %v", err)
	}
	var got strings.Builder
	timeout := time.After(30 * time.Second)
loop:
	for !strings.Contains(got.String(), "embed-ok") {
		select {
		case item, ok := <-sub.C:
			if !ok {
				break loop
			}
			got.Write(item.Data)
		case <-timeout:
			break loop
		}
	}
	fmt.Printf("stdout: %q\n", got.String())
	if !strings.Contains(got.String(), "embed-ok") {
		fail("did not read embed-ok from the session")
	}
}
'@

function Test-EmbedOneRuntime {
    param([string]$Label, [string]$Rt)
    $check = {
        param([string]$Name, [bool]$Ok, [string]$Detail = '')
        $script:CtResults.Add([pscustomobject]@{ Runtime = $Label; Name = $Name; Ok = $Ok })
        if ($Ok) { Write-Build Green "  PASS [$Label] $Name" }
        else { Write-Build Red "  FAIL [$Label] $Name $Detail" }
    }
    $name = "wireembed-$Label-$([guid]::NewGuid().ToString('N').Substring(0, 8))"
    $tmp  = Join-Path ([System.IO.Path]::GetTempPath()) "we$([guid]::NewGuid().ToString('N').Substring(0, 8))"
    Write-Build Cyan "TestEmbed: runtime $Label, container $name"
    try {
        New-Item -ItemType Directory -Force (Join-Path $tmp 'state') | Out-Null
        $ctr = @(Initialize-WireContainer $Rt $name)[-1]   # [-1]: Write-Build lines may share the output stream

        # Separate module: copy the repo's go.mod/go.sum (dependency versions), rename, add require + replace.
        $rootFwd = $Root.Replace([string][char]92, '/')
        $mod = (Get-Content -LiteralPath (Join-Path $Root 'go.mod') -Raw) -replace '(?m)^module\s+\S+', 'module embedcheck'
        $mod = $mod.TrimEnd() + "`n`nrequire github.com/jerrybalmer1/parallel.wire v0.0.0`n`nreplace github.com/jerrybalmer1/parallel.wire => $rootFwd`n"
        [System.IO.File]::WriteAllText((Join-Path $tmp 'go.mod'), $mod, [System.Text.UTF8Encoding]::new($false))
        Copy-Item -LiteralPath (Join-Path $Root 'go.sum') -Destination (Join-Path $tmp 'go.sum')
        [System.IO.File]::WriteAllText((Join-Path $tmp 'main.go'), $EmbedMain.Replace("`r", ''), [System.Text.UTF8Encoding]::new($false))

        $exe = Join-Path $tmp $(if ($IsWindows) { 'embedcheck.exe' } else { 'embedcheck' })
        $goEnv = @{ GOFLAGS = '-mod=mod'; GOWORK = 'off'; CGO_ENABLED = '0' }
        $b = Invoke-Native 'go' @('build', '-o', $exe, '.') 300 $tmp $goEnv
        & $check 'embed: separate module builds against wire/engine (replace => repo)' ($b.ExitCode -eq 0 -and -not $b.TimedOut) "stdout=[$($b.Stdout)] stderr=[$($b.Stderr)]"
        if ($b.ExitCode -ne 0) { throw 'embedcheck did not build' }

        $r = Invoke-Native $exe @($Rt, $name, $ctr.WirePath, (Join-Path $tmp 'state')) 120 $tmp
        & $check 'embed: engine over a "<rt> exec -i ... shim" pipe runs a session and reads "embed-ok"' ($r.ExitCode -eq 0 -and -not $r.TimedOut -and $r.Stdout -match 'embed-ok') "exit=$($r.ExitCode) stdout=[$($r.Stdout)] stderr=[$($r.Stderr)]"
    }
    catch {
        & $check "harness: $($_.Exception.Message)" $false
    }
    finally {
        & $Rt rm -f $name *> $null
        Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
    }
}

task Test Image, {
    $script = @'
set -eu
bad=$(gofmt -l .)
if [ -n "$bad" ]; then echo "gofmt needed on:"; echo "$bad"; exit 1; fi
go vet ./...
go run ./tools/doccheck ./wire ./wire/engine ./wire/engine/transporttest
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
    $version = Get-WireVersion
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
    $rts = @(Get-TestRuntimes 'TestContainer')
    $script:CtResults = [System.Collections.Generic.List[object]]::new()
    foreach ($rt in $rts) { Test-OneRuntime $rt.Label $rt.Path $hostBin | Out-Null }
    $all = $script:CtResults
    Write-Build Cyan 'TestContainer summary:'
    foreach ($r in $all) {
        if ($r.Ok) { Write-Build Green "  PASS [$($r.Runtime)] $($r.Name)" } else { Write-Build Red "  FAIL [$($r.Runtime)] $($r.Name)" }
    }
    $bad = @($all | Where-Object { -not $_.Ok })
    if ($bad.Count) { throw "TestContainer: $($bad.Count) check(s) failed on: $((($bad | ForEach-Object Runtime) | Select-Object -Unique) -join ', ')" }
}

# The engine embedded in a separate Go module (no daemon, no socket) against a real container, per runtime.
task TestEmbed {
    if (-not (Test-Path -LiteralPath (Join-Path $Root 'dist') -PathType Container)) {
        throw "TestEmbed: dist/ missing; run 'Invoke-Build Build' first."
    }
    if (-not (Get-Command go -CommandType Application -ErrorAction SilentlyContinue)) {
        throw 'TestEmbed: no host Go toolchain found on PATH.'
    }
    $rts = @(Get-TestRuntimes 'TestEmbed')
    $script:CtResults = [System.Collections.Generic.List[object]]::new()
    foreach ($rt in $rts) { Test-EmbedOneRuntime $rt.Label $rt.Path }
    Write-Build Cyan 'TestEmbed summary:'
    foreach ($r in $script:CtResults) {
        if ($r.Ok) { Write-Build Green "  PASS [$($r.Runtime)] $($r.Name)" } else { Write-Build Red "  FAIL [$($r.Runtime)] $($r.Name)" }
    }
    $bad = @($script:CtResults | Where-Object { -not $_.Ok })
    if ($bad.Count) { throw "TestEmbed: $($bad.Count) check(s) failed on: $((($bad | ForEach-Object Runtime) | Select-Object -Unique) -join ', ')" }
}

task . Test, TestRace, Build, TestWindows, TestContainer, TestEmbed

# Release archives and checksums in dist/release (runs the full default task first; needs LICENSE).
task Release ., {
    Add-Type -AssemblyName System.IO.Compression
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $version = Get-WireVersion
    $rel = Join-Path $Root 'dist/release'
    $missing = foreach ($t in $Targets) {
        $p = Join-Path $Root "dist/$($t.OS)-$($t.Arch)/$($t.Exe)"
        if (-not (Test-Path -LiteralPath $p -PathType Leaf)) { $p }
    }
    if ($missing) { throw "Release: missing binaries:`n$($missing -join "`n")" }
    if (Test-Path -LiteralPath $rel) { Remove-Item -LiteralPath $rel -Recurse -Force }
    New-Item -ItemType Directory -Force $rel | Out-Null
    $extras = @('LICENSE', 'README.md', 'CHANGELOG.md') | Where-Object { Test-Path -LiteralPath (Join-Path $Root $_) -PathType Leaf }
    $sums = [System.Collections.Generic.List[string]]::new()
    foreach ($t in $Targets) {
        $zipName = "parallel.wire_${version}_$($t.OS)_$($t.Arch).zip"
        $zipPath = Join-Path $rel $zipName
        $fs = [System.IO.File]::Create($zipPath)
        try {
            $zip = [System.IO.Compression.ZipArchive]::new($fs, [System.IO.Compression.ZipArchiveMode]::Create)
            try {
                $items = @(@{ Src = (Join-Path $Root "dist/$($t.OS)-$($t.Arch)/$($t.Exe)"); Entry = $t.Exe; Mode = 0x81ED })   # 0100755
                foreach ($x in $extras) { $items += @{ Src = (Join-Path $Root $x); Entry = $x; Mode = 0x81A4 } }             # 0100644
                foreach ($it in $items) {
                    $e = $zip.CreateEntry($it.Entry, [System.IO.Compression.CompressionLevel]::Optimal)
                    $e.ExternalAttributes = ($it.Mode -shl 16)   # unix mode in the high 16 bits (readable by unzip)
                    $in = [System.IO.File]::OpenRead($it.Src)
                    $out = $e.Open()
                    try { $in.CopyTo($out) } finally { $out.Dispose(); $in.Dispose() }
                }
            } finally { $zip.Dispose() }
        } finally { $fs.Dispose() }
        $hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $zipPath).Hash.ToLowerInvariant()
        $sums.Add("$hash  $zipName")
        Write-Build Green "dist/release/$zipName"
    }
    $sumFile = Join-Path $rel "parallel.wire_${version}_checksums.txt"
    [System.IO.File]::WriteAllText($sumFile, (($sums -join "`n") + "`n"), [System.Text.UTF8Encoding]::new($false))
    Write-Build Green "dist/release/$([System.IO.Path]::GetFileName($sumFile))"
    if (-not (Test-Path -LiteralPath (Join-Path $Root 'LICENSE') -PathType Leaf)) { throw 'Release: LICENSE is missing from the repository root.' }
}
