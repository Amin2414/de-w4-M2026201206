# capture_shots.ps1 — terminal ekran görüntüləri (whoami + tarix + ID başlığı ilə).
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\capture_shots.ps1
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\capture_shots.ps1 -Filter git_log
#
# Hər görüntüdə birinci sətir: whoami | tarix | ID: M2026201206 · qrup: M656a2

param(
    [string]$Root = (Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)),
    [string]$Filter = "",
    [string[]]$Skip = @()
)

$ErrorActionPreference = "Stop"
Add-Type -AssemblyName System.Drawing
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
using System.Text;
public class Win32Cap {
  [StructLayout(LayoutKind.Sequential)] public struct RECT { public int Left, Top, Right, Bottom; }
  [DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr h, out RECT r);
  [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr h);
  [DllImport("user32.dll")] public static extern bool ShowWindow(IntPtr h, int c);
  [DllImport("user32.dll")] public static extern bool MoveWindow(IntPtr h, int x, int y, int w, int hh, bool repaint);
  [DllImport("user32.dll")] public static extern int GetSystemMetrics(int n);
  [DllImport("user32.dll")] public static extern bool SetProcessDPIAware();
  [DllImport("user32.dll")] public static extern bool EnumWindows(EnumProc cb, IntPtr l);
  [DllImport("user32.dll")] public static extern int GetWindowText(IntPtr h, StringBuilder s, int n);
  public delegate bool EnumProc(IntPtr h, IntPtr l);
  public static IntPtr ByTitle(string part) {
    IntPtr found = IntPtr.Zero;
    EnumWindows(delegate(IntPtr h, IntPtr l) {
      StringBuilder sb = new StringBuilder(512);
      GetWindowText(h, sb, 512);
      if (sb.ToString().Contains(part)) { found = h; return false; }
      return true;
    }, IntPtr.Zero);
    return found;
  }
}
'@
[Win32Cap]::SetProcessDPIAware() | Out-Null

# --- API serverinin idarəsi ------------------------------------------------
function Stop-Api {
    $conn = Get-NetTCPConnection -LocalPort 8000 -State Listen -ErrorAction SilentlyContinue
    foreach ($c in $conn) { Stop-Process -Id $c.OwningProcess -Force -ErrorAction SilentlyContinue }
    Start-Sleep -Milliseconds 400
}

function Start-Api {
    $log = Join-Path $env:TEMP "w4_api.log"
    Start-Process python -ArgumentList @("-u", "mock_api_w4.py", "2026201206") `
        -WorkingDirectory $Root -WindowStyle Hidden `
        -RedirectStandardOutput $log -RedirectStandardError (Join-Path $env:TEMP "w4_api.err") | Out-Null
    Start-Sleep -Seconds 2
}

$shots = @(
    @{ name = "01_whoami_date_id"; wait = 5;  desc = "Sübut: whoami + tarix + tələbə ID";
       body = "Write-Host ('Qovluq  : ' + (Get-Location)); Write-Host ''; Write-Host ('Fayllar : ' + ((Get-ChildItem -Name) -join '  ')); Write-Host ('DAG     : ' + ((Get-ChildItem dags -Name) -join '  '))" }

    @{ name = "02_api_server";     wait = 5;  desc = "1. Fərdi API serveri — şəhər və sensor sayı";
       api = $true;
       body = "python -u mock_api_w4.py 2026201206" }

    @{ name = "03_api_kəşfi";      wait = 9;  desc = "1. API kəşfi: status kodları, başlıqlar, cavab quruluşu";
       body = "1..10 | ForEach-Object { `$c = (curl.exe -s -o NUL -w '%{http_code}' 'http://localhost:8000/v1/readings?date=2026-11-01&page=1&per_page=20'); Write-Host ('sorgu ' + `$_.ToString().PadLeft(2) + ' -> ' + `$c) }; Write-Host ''; Write-Host '--- basliqlar (429 numunesi) ---'; curl.exe -s -D - -o NUL 'http://localhost:8000/v1/readings?date=2026-11-02&page=2&per_page=20'; Write-Host ''; python -c `"import json,urllib.request; d=json.load(urllib.request.urlopen('http://localhost:8000/v1/readings?date=2026-11-01&page=1&per_page=2')); print('city:',d['city'],'| items:',len(d['items'])); print(d['items'][0])`"" }

    @{ name = "04_pipeline";       wait = 75; desc = "2-3. Extract → Transform → Load (bir gün)";
       body = "python -m src.pipeline 2026-11-01 | Select-Object -Last 12" }

    @{ name = "05_idempotentlik";  wait = 95; desc = "4. İdempotentlik: eyni gün 2 defe — COUNT deyishmir";
       body = "python -m src.pipeline 2026-11-01 --repeat 2 | Select-Object -Last 16" }

    @{ name = "06_gold_cedvel";    wait = 10; desc = "3. Gold cedvel: gün × sensor aqreqatı";
       body = "python scripts\export_gold.py" }

    @{ name = "07_log_metrika";    wait = 9;  desc = "Log sübutu: METRIKA setirleri";
       body = "Select-String -Path logs\pipeline.log -Pattern 'METRIKA' | ForEach-Object { `$_.Line }" }

    @{ name = "08_hesabat";        wait = 9;  desc = "6. Hesabat reqemleri — logdan avtomatik";
       body = "python scripts\report_stats.py" }

    @{ name = "09_airflow_dags";   wait = 40; desc = "5. Airflow: DAG siyahisi (week4_...)";
       body = "wsl -d Ubuntu -- bash -lc `"source ~/airflow-venv/bin/activate; export AIRFLOW_HOME=~/airflow; export AIRFLOW__CORE__DAGS_FOLDER=/mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206/dags; airflow dags list | head -5; echo; airflow dags list-runs -d week4_M2026201206 | head -12`"" }

    @{ name = "10_airflow_log";    wait = 40; desc = "5. Airflow task logu — idempotent yükleme";
       body = "wsl -d Ubuntu -- bash -lc `"source ~/airflow-venv/bin/activate; export AIRFLOW_HOME=~/airflow; airflow tasks states-for-dag-run week4_M2026201206 manual__2026-11-03T00:00:00+00:00 2>/dev/null | head -10; echo; grep -E 'LOAD|METRIKA' /mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206/logs/pipeline.log | tail -6`"" }

    @{ name = "11_git_log";        wait = 7;  desc = "Git prosesi — commit tarixçesi";
       body = "git log --oneline; Write-Host ''; git status --short; Write-Host '(boş = her şey commit olunub)'" }
)

$outDir = Join-Path $Root "screenshots"
New-Item -ItemType Directory -Force -Path $outDir | Out-Null
$tmpDir = Join-Path $env:TEMP "de-w4-shots"
New-Item -ItemType Directory -Force -Path $tmpDir | Out-Null

$utf8Bom = New-Object System.Text.UTF8Encoding($true)
$results = @()
$apiNeeded = ($shots | Where-Object { -not $_.api }).Count -gt 0

foreach ($shot in $shots) {
    if ($Filter -and -not $shot.name.Contains($Filter)) { continue }
    if ($Skip -and ($Skip | Where-Object { $shot.name.Contains($_) })) { continue }

    if ($shot.api) {
        Stop-Api
    } elseif ($apiNeeded) {
        # API-nin işlədiyini təmin et
        if (-not (Get-NetTCPConnection -LocalPort 8000 -State Listen -ErrorAction SilentlyContinue)) {
            Start-Api
        }
    }

    $title = "de-w4-M2026201206 :: $($shot.name)"
    $script = @"
`$Host.UI.RawUI.WindowTitle = '$title'
chcp 65001 > `$null
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Clear-Host
Write-Host ('whoami : ' + (whoami) + '   |   ' + (Get-Date -Format 'dd.MM.yyyy HH:mm:ss') + '   |   ID: M2026201206 · qrup: M656a2')
Write-Host ('mövzu  : $($shot.desc)')
Write-Host ('-' * 110)
$($shot.body)
Write-Host ''
Write-Host ('[ ' + (whoami) + '  |  ' + (Get-Date -Format 'dd.MM.yyyy HH:mm') + '  |  M2026201206 ]')
"@
    $tmp = Join-Path $tmpDir "$($shot.name).ps1"
    [System.IO.File]::WriteAllText($tmp, $script, $utf8Bom)

    $p = Start-Process powershell -ArgumentList @('-NoExit', '-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', $tmp) `
        -WorkingDirectory $Root -PassThru
    Start-Sleep -Seconds $shot.wait

    $h = [IntPtr]::Zero
    for ($i = 0; $i -lt 24; $i++) {
        $h = [Win32Cap]::ByTitle($shot.name)
        if ($h -ne [IntPtr]::Zero) { break }
        Start-Sleep -Milliseconds 400
    }
    if ($h -eq [IntPtr]::Zero) { $p.Refresh(); $h = $p.MainWindowHandle }
    if ($h -eq [IntPtr]::Zero) {
        Write-Host "  XƏTA: pəncərə tapılmadı ($($shot.name))"
        Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        continue
    }
    [Win32Cap]::ShowWindow($h, 9) | Out-Null
    [Win32Cap]::SetForegroundWindow($h) | Out-Null

    Add-Type -AssemblyName System.Windows.Forms -ErrorAction SilentlyContinue
    Start-Sleep -Milliseconds 300
    [System.Windows.Forms.SendKeys]::SendWait("{ESC}")
    Start-Sleep -Milliseconds 200

    $r0 = New-Object Win32Cap+RECT
    [Win32Cap]::GetWindowRect($h, [ref]$r0) | Out-Null
    $screenH = [Win32Cap]::GetSystemMetrics(1)
    $screenW = [Win32Cap]::GetSystemMetrics(0)
    $targetH = [Math]::Min(1010, $screenH - 60)
    $targetW = [Math]::Min($screenW - 16, 1880)
    $top = $r0.Top
    if ($top + $targetH -gt $screenH - 40) { $top = [Math]::Max(0, $screenH - 40 - $targetH) }
    [Win32Cap]::MoveWindow($h, 4, $top, $targetW, $targetH, $true) | Out-Null
    Start-Sleep -Milliseconds 1300

    $r = New-Object Win32Cap+RECT
    [Win32Cap]::GetWindowRect($h, [ref]$r) | Out-Null
    $inset = 10
    $x = $r.Left + $inset; $y = $r.Top + $inset
    $w = ($r.Right - $r.Left) - 2 * $inset; $hh = ($r.Bottom - $r.Top) - 2 * $inset
    $file = Join-Path $outDir "$($shot.name).png"

    foreach ($pass in 1..2) {
        $bmp = New-Object System.Drawing.Bitmap($w, $hh)
        $g = [System.Drawing.Graphics]::FromImage($bmp)
        $g.CopyFromScreen($x, $y, 0, 0, $bmp.Size)
        $bmp.Save($file, [System.Drawing.Imaging.ImageFormat]::Png)
        $g.Dispose(); $bmp.Dispose()
        Start-Sleep -Milliseconds 450
    }
    Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue

    $kb = [math]::Round((Get-Item $file).Length / 1kb)
    Write-Host ("  OK  {0,-24} {1,4} KB  {2}x{3}" -f $shot.name, $kb, $w, $hh)
    $results += [pscustomobject]@{ fayl = "$($shot.name).png"; olcu = "${w}x${hh}"; kb = $kb }
}

if ($apiNeeded) { Start-Api }

Write-Host ""
Write-Host "Hazır: $($results.Count) görüntü -> $outDir"
