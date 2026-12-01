# 兼容 Windows PowerShell 5.1 与 PowerShell 7+（本文件已存为 UTF-8 with BOM，
# 5.1 才能正确读出中文；5.1 下若中文乱码，先 chcp 65001）
<#
.SYNOPSIS
    一键本地验收 blades-lab 网关：编译 → 起服务 → SSE → 插话 → 重启恢复。

.EXAMPLE
    .\demo.ps1
    .\demo.ps1 -Mode tool          # 观察工具波次（tool_start / tool_end）
    .\demo.ps1 -Port 18090 -DelayMs 400
#>
param(
    [int]$Port = 18080,
    [ValidateSet('echo', 'tool')][string]$Mode = 'echo',
    [int]$DelayMs = 300
)

$ErrorActionPreference = 'Stop'

# 5.1 默认按 GBK 解码子进程输出，中文会变乱码；这里统一成 UTF-8。
try {
    [Console]::OutputEncoding = [Text.Encoding]::UTF8
    $OutputEncoding = [Text.Encoding]::UTF8
} catch {
    Write-Warning "无法设置控制台编码，中文可能乱码：$_"
}

$root = $PSScriptRoot
$exe = Join-Path $root 'bin\gateway.exe'
$sessions = Join-Path $root 'demo-sessions'
$tmp = Join-Path $root 'demo-tmp'

$script:servers = @()

function Section([string]$text) {
    Write-Host ''
    Write-Host "=== $text ===" -ForegroundColor Cyan
}

function New-BodyFile([string]$json) {
    $f = Join-Path $tmp ('body-' + [guid]::NewGuid().ToString('N').Substring(0, 8) + '.json')
    [IO.File]::WriteAllText($f, $json, (New-Object System.Text.UTF8Encoding($false)))
    return $f
}

function Invoke-Api([string]$method, [string]$path, [string]$json) {
    $cargs = @('-s', '-N', '-X', $method, "http://localhost:$Port$path")
    if ($json) {
        $bodyArg = '@' + (New-BodyFile $json)
        $cargs += @('-H', 'Content-Type: application/json', '--data-binary', $bodyArg)
    }
    & curl.exe @cargs
}

function Start-Gateway {
    $env:BLADES_MOCK = if ($Mode -eq 'tool') { 'tool' } else { '1' }
    $env:BLADES_ADDR = ":$Port"
    $env:BLADES_SESSION_DIR = $sessions
    $env:BLADES_MOCK_DELAY_MS = "$DelayMs"

    $log = Join-Path $tmp ('gateway-' + [guid]::NewGuid().ToString('N').Substring(0, 6) + '.log')
    $p = Start-Process -FilePath $exe -RedirectStandardOutput $log -RedirectStandardError "$log.err" -PassThru -WindowStyle Hidden
    $script:servers += $p

    for ($i = 0; $i -lt 60; $i++) {
        try {
            Invoke-RestMethod "http://localhost:$Port/healthz" -TimeoutSec 1 | Out-Null
            Write-Host "  网关已就绪 pid=$($p.Id) 日志=$log"
            return $p
        } catch {
            Start-Sleep -Milliseconds 100
        }
    }
    throw "网关启动失败，查看 $log 与 $log.err"
}

function Stop-Gateway($p) {
    if ($p -and -not $p.HasExited) {
        Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 300
    }
}

New-Item -ItemType Directory -Force -Path $tmp, (Split-Path $exe) | Out-Null
Remove-Item -Recurse -Force $sessions -ErrorAction SilentlyContinue

try {
    Section '1/8 编译'
    Set-Location $root
    go build -o $exe ./cmd/gateway
    Write-Host "  bin\gateway.exe 已生成"

    Section ('2/8 启动（模式=' + $Mode + '，端口=' + $Port + '）')
    $srv = Start-Gateway

    Section '3/8 流式对话（SSE，逐帧输出）'
    Invoke-Api POST '/v1/sessions/demo/chat' '{"prompt":"你好，我叫GJH"}'

    Section '4/8 历史 + 磁盘上的 JSONL'
    Invoke-Api GET '/v1/sessions/demo/messages' ''
    Write-Host ''
    Get-ChildItem $sessions | ForEach-Object { Write-Host "  <$($_.Name)>"; Get-Content -Encoding UTF8 $_.FullName | ForEach-Object { Write-Host "  $_" } }

    Section '5/8 中途插话：一边 chat 一边 POST /steer'
    $chatOut = Join-Path $tmp 'chat-steer.out'
    $chatBody = New-BodyFile '{"prompt":"请用一句话介绍你自己，然后等我补充要求，先说慢一点"}'
    $chat = Start-Process -FilePath 'curl.exe' -ArgumentList @(
        '-s', '-N', '-X', 'POST', "http://localhost:$Port/v1/sessions/steer/chat",
        '-H', 'Content-Type: application/json', '--data-binary', "@$chatBody"
    ) -RedirectStandardOutput $chatOut -PassThru -WindowStyle Hidden

    # 等 run 真正起来再插话：最多重试 10 次
    $steerReply = ''
    for ($i = 0; $i -lt 10; $i++) {
        Start-Sleep -Milliseconds 200
        $steerReply = Invoke-Api POST '/v1/sessions/steer/steer' '{"text":"改用英文，只答一句"}'
        if ($steerReply -notmatch 'no active run') { break }
    }
    Write-Host "  steer 响应：$steerReply"

    $chat.WaitForExit(30000) | Out-Null
    $turns = (Get-Content $chatOut -Raw | Select-String -Pattern '"type":"turn_end"' -AllMatches).Matches.Count
    Write-Host "  chat 流里出现了 $turns 次 turn_end（插话成功应为 2：原 turn + steer 的新 turn）"

    Section '6/8 断线续传：掐掉 chat，再用 Last-Event-ID 接着推'
    $rsOut = Join-Path $tmp 'chat-resume.out'
    $rsBody = New-BodyFile '{"prompt":"请慢慢说，我要中途断线"}'
    $rs = Start-Process -FilePath 'curl.exe' -ArgumentList @(
        '-s', '-N', '-X', 'POST', "http://localhost:$Port/v1/sessions/rs/chat",
        '-H', 'Content-Type: application/json', '--data-binary', "@$rsBody"
    ) -RedirectStandardOutput $rsOut -PassThru -WindowStyle Hidden
    Start-Sleep -Milliseconds 1000
    Stop-Process -Id $rs.Id -Force -ErrorAction SilentlyContinue   # 模拟断网
    $lastIdLine = Get-Content $rsOut -ErrorAction SilentlyContinue | Where-Object { $_ -like 'id: *' } | Select-Object -Last 1
    $lastId = if ($lastIdLine) { [int]($lastIdLine -replace 'id:\s*', '') } else { 0 }
    Write-Host "  断线前最后收到的帧 id = $lastId"

    $resumed = & curl.exe -s -N --max-time 30 "http://localhost:$Port/v1/sessions/rs/stream" -H "Last-Event-ID: $lastId"
    $resumedText = ($resumed -join "`n")
    Write-Host "  续传首帧：$(($resumed | Select-Object -First 2) -join ' ')"
    if ($resumedText -match '"from":(\d+)') {
        $fromSeq = [int]$Matches[1]
        $ok = $fromSeq -eq ($lastId + 1)
        Write-Host "  from = $fromSeq（期望 $($lastId + 1)：$(if ($ok) { '断点正确' } else { '!! 不符' })）"
    } else {
        Write-Host '  !! 没拿到 meta 帧'
    }
    Write-Host "  续传是否以 done 收尾：$($resumedText -match 'event: done')"

    Section '7/8 重启恢复：杀掉进程，新进程读历史并接着聊'
    Stop-Gateway $srv
    Write-Host '  进程已结束，重新启动…'
    $srv = Start-Gateway
    Invoke-Api GET '/v1/sessions/demo/messages' ''
    Write-Host ''
    Write-Host '  重启后继续对话（模型应该看得到上一轮）：'
    Invoke-Api POST '/v1/sessions/demo/chat' '{"prompt":"我叫什么？"}'

    Section '8/8 完成'
    Write-Host '  8 项验证结束。若上面每段都有输出且没有报错，网关行为符合预期。'
}
finally {
    foreach ($p in $script:servers) { Stop-Gateway $p }
}
