<#
.SYNOPSIS
    一条命令准备好验收前提，然后把 8 段验收交给 demo.ps1。

.DESCRIPTION
    blades-lab 依赖 contrib/session/jsonl，这部分还没合并进上游，
    go.mod 用 replace 指向同级目录 ../blades，所以那个位置上必须有代码。

    本脚本只做四件事：检查工具链 -> 缺依赖就浅克隆 fork 分支 -> 编译 -> 调 demo.ps1。
    它不会删除、移动、切换任何已存在的目录。发现内容不对就报错退出，由人决定怎么处理。

.PARAMETER SkipDemo
    只准备依赖并编译，不跑 demo.ps1。

.PARAMETER Port
    传给 demo.ps1 的监听端口，默认 18080。

.PARAMETER Mode
    echo 或 tool，传给 demo.ps1，默认 echo。

.EXAMPLE
    .\verify.ps1

.EXAMPLE
    .\verify.ps1 -SkipDemo

.NOTES
    兼容 Windows PowerShell 5.1 与 PowerShell 7+。本文件存为 UTF-8 with BOM。
#>
param(
    [switch]$SkipDemo,
    [int]$Port = 18080,
    [ValidateSet('echo', 'tool')][string]$Mode = 'echo'
)

# 全程用 Continue：5.1 下原生命令往 stderr 写东西（git 的进度就是），
# 在 Stop 模式下会被当成异常抛出来，反而盖住真正的错误。所有原生命令都显式查 $LASTEXITCODE。
$ErrorActionPreference = 'Continue'

try {
    [Console]::OutputEncoding = [Text.Encoding]::UTF8
    $OutputEncoding = [Text.Encoding]::UTF8
} catch {
    Write-Warning "无法设置控制台编码，中文可能乱码：$_"
}

$root = $PSScriptRoot
$dep = Join-Path (Split-Path -Parent $root) 'blades'
$depModule = Join-Path $dep 'contrib\session\jsonl\go.mod'
$repo = 'https://github.com/LeinXbit/blades.git'
$branch = 'feat/session-jsonl'
$expectedHead = '5d698bc'   # fork feat/session-jsonl 上记录过的提交；不一致只警告

function Section([string]$text) {
    Write-Host ''
    Write-Host "=== $text ===" -ForegroundColor Cyan
}

function Fail([string]$message) {
    Write-Host ''
    Write-Host "[失败] $message" -ForegroundColor Red
    exit 1
}

function ShowLines($output, [int]$max = 12) {
    if (-not $output) { return }
    $lines = @($output)
    $lines | Select-Object -First $max | ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
    if ($lines.Count -gt $max) {
        Write-Host "    ...（共 $($lines.Count) 行，只显示前 $max 行）" -ForegroundColor DarkGray
    }
}

Write-Host "blades-lab 一键验收" -ForegroundColor Green
Write-Host "  仓库：$root"
Write-Host "  依赖：$dep"
Write-Host "  （依赖目录只读检查，不会被改名、搬走或切换分支）" -ForegroundColor DarkGray

# ---- 1. 工具链 ----
Section '1/5 检查工具链'

$goCmd = Get-Command go -ErrorAction SilentlyContinue
if (-not $goCmd) {
    Fail '找不到 go 命令。先安装 Go 1.25 或更高版本，确认新的终端里 go version 能跑。'
}
$goOut = (& go version 2>&1)
if ($LASTEXITCODE -ne 0) { Fail "go version 执行失败：$goOut" }
Write-Host "  $goOut"

if ("$goOut" -match 'go(\d+)\.(\d+)') {
    $major = [int]$Matches[1]
    $minor = [int]$Matches[2]
    if ($major -lt 1 -or ($major -eq 1 -and $minor -lt 25)) {
        Write-Warning "  Go 版本是 $major.$minor，go.mod 要求 1.25.0，编译可能失败"
    }
} else {
    Write-Warning "  无法解析 go 版本号，跳过检查"
}

# ---- 2. 依赖目录 ----
Section "2/5 检查依赖目录"

$depReady = $false
if (-not (Test-Path -LiteralPath $dep -PathType Container)) {
    Write-Host '  目录不存在，需要从 fork 浅克隆。' -ForegroundColor Yellow
    Write-Host '  大约几十 MB，1-3 分钟，请不要关窗口。' -ForegroundColor Yellow

    $gitCmd = Get-Command git -ErrorAction SilentlyContinue
    if (-not $gitCmd) {
        Fail "找不到 git 命令。请手动执行：" + "`n" +
             "    git clone --depth 1 -b $branch $repo `"$dep`""
    }

    $cloneOut = (& git -c http.version=HTTP/1.1 clone --depth 1 -b $branch $repo $dep 2>&1)
    $cloneCode = $LASTEXITCODE
    if ($cloneCode -ne 0) {
        ShowLines $cloneOut
        Fail "克隆失败（exit $cloneCode）。多半是网络：确认能打开 github.com 或配好代理后重跑本脚本。" +
             "`n    手动重试：git clone --depth 1 -b $branch $repo `"$dep`""
    }
    Write-Host '  克隆完成' -ForegroundColor Green
    $depReady = $true
} else {
    if (Test-Path -LiteralPath $depModule -PathType Leaf) {
        Write-Host '  已存在且包含 contrib/session/jsonl，直接使用' -ForegroundColor Green
        $depReady = $true
    } else {
        Fail "目录已存在，但里面没有 contrib/session/jsonl：" +
             "`n    $dep" +
             "`n    这通常意味着它是上游 main 的克隆（上游还没有这个包）。" +
             "`n    脚本不会动你的目录，请自己二选一：" +
             "`n      1) 把它挪到别处，再重跑本脚本，让脚本重新克隆；" +
             "`n      2) 在那个仓库里执行 git fetch origin feat/session-jsonl:feat/session-jsonl 后 git checkout feat/session-jsonl。"
    }
}

# ---- 3. 版本校验 ----
Section '3/5 校验依赖版本（只警告，不拦）'

if ($depReady) {
    $headOut = (& git -C $dep rev-parse --short HEAD 2>&1)
    if ($LASTEXITCODE -ne 0) {
        Write-Warning "  读不到 git 版本（可能不是 git 仓库或没有 git），跳过校验"
        ShowLines $headOut 3
    } else {
        $head = "$headOut".Trim()
        if ($head -eq $expectedHead) {
            Write-Host "  HEAD=$head，与记录的版本一致" -ForegroundColor Green
        } else {
            Write-Warning "  HEAD=$head，记录过的版本是 $expectedHead"
            Write-Warning "  分支后续有过改动属正常；如果行为对不上，先确认这个目录是哪来的"
        }
    }
}

if (-not (Test-Path -LiteralPath $depModule -PathType Leaf)) {
    Fail "依赖目录最终仍缺少 contrib/session/jsonl：$depModule"
}

# ---- 4. 编译 ----
Section '4/5 编译'

Push-Location -LiteralPath $root
try {
    $buildOut = (& go build ./... 2>&1)
    $buildCode = $LASTEXITCODE
} finally {
    Pop-Location
}
if ($buildCode -ne 0) {
    ShowLines $buildOut
    Fail "编译失败（exit $buildCode）。上面的报错里如果是 'replacement directory ... does not exist'，说明依赖路径不对；" +
         "`n    其它情况请把上面的输出发出来。"
}
Write-Host '  编译通过' -ForegroundColor Green

# ---- 5. 交棒 ----
if ($SkipDemo) {
    Section '5/5 已跳过 demo'
    Write-Host '  依赖和编译都就绪，可以自己执行：.\demo.ps1' -ForegroundColor Green
    exit 0
}

Section '5/5 交给 demo.ps1（8 段验收）'

$demo = Join-Path $root 'demo.ps1'
if (-not (Test-Path -LiteralPath $demo -PathType Leaf)) {
    Fail "找不到 demo.ps1：$demo"
}

& $demo -Port $Port -Mode $Mode
$demoCode = $LASTEXITCODE

Write-Host ''
if ($demoCode -ne 0) {
    Fail "demo.ps1 返回 $demoCode，说明有检查项没过。看上面最后几段输出，或翻 TESTING.md 的排错章节。"
}

Write-Host '全部通过：依赖就绪 + 编译通过 + 8 段验收通过' -ForegroundColor Green
exit 0
