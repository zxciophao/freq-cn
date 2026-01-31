#!/usr/bin/env bash
set -euo pipefail

# Interactive toolbox for Freqtrade (macOS / Linux)
# 交互式工具箱（支持 macOS / Linux）

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEFAULT_CONFIG="$ROOT_DIR/user_data/config_ema.json"

# Prefer venv if available
if [[ -x "$ROOT_DIR/.venv/bin/freqtrade" ]]; then
  FT_CMD="$ROOT_DIR/.venv/bin/freqtrade"
else
  FT_CMD="freqtrade"
fi

CONFIG="$DEFAULT_CONFIG"

# Color output (if tty)
if [[ -t 1 ]]; then
  BOLD=$'\033[1m'
  DIM=$'\033[2m'
  RED=$'\033[0;31m'
  GREEN=$'\033[0;32m'
  YELLOW=$'\033[0;33m'
  BLUE=$'\033[0;34m'
  NC=$'\033[0m'
else
  BOLD=""; DIM=""; RED=""; GREEN=""; YELLOW=""; BLUE=""; NC=""
fi

print_header() {
  echo ""
  echo "============================================================"
  echo "${BOLD}Freqtrade 交互工具箱 (macOS / Linux)${NC}"
  echo "当前配置文件: ${CONFIG}"
  echo "快捷键: [b]回测 [h]优化 [m]机器学习 [d]数据 [s]策略 [p]市场 [r]风险 [c]配置 [q]退出"
  echo "============================================================"
  echo ""
}

pause() {
  echo ""
  read -r -p "按回车继续..." _
}

ask_config() {
  read -r -p "输入配置文件路径 (默认: $CONFIG): " input
  if [[ -n "$input" ]]; then
    CONFIG="$input"
  fi
  if [[ ! -f "$CONFIG" ]]; then
    echo "${RED}配置文件不存在：$CONFIG${NC}"
    pause
  fi
}

# Read a value from config via python
get_config_value() {
  local key="$1"
  KEY="$key" CONFIG="$CONFIG" python - <<'PY'
import json, os
cfg = json.load(open(os.environ['CONFIG']))
key = os.environ['KEY']
if key == 'timeframe':
    print(cfg.get('timeframe',''))
elif key == 'exchange':
    print(cfg.get('exchange', {}).get('name',''))
elif key == 'pair_whitelist':
    print(','.join(cfg.get('exchange', {}).get('pair_whitelist', [])))
elif key == 'datadir':
    print(cfg.get('data_directory') or cfg.get('datadir') or '')
elif key == 'strategy':
    print(cfg.get('strategy',''))
else:
    print('')
PY
}

# Detect timeframes from strategy file (timeframe / informative / @informative)
detect_timeframes() {
  local strat="$1"
  STRATEGY="$strat" CONFIG="$CONFIG" ROOT_DIR="$ROOT_DIR" python - <<'PY'
import json, os, re, pathlib
cfg = json.load(open(os.environ['CONFIG']))
root = os.environ['ROOT_DIR']
strat = os.environ['STRATEGY']

# strategy_path may be str or list
sp = cfg.get('strategy_path')
if not sp:
    strategy_paths = [os.path.join(root, 'user_data', 'strategies')]
elif isinstance(sp, str):
    strategy_paths = [sp]
else:
    strategy_paths = list(sp)

# resolve to absolute paths
resolved = []
for p in strategy_paths:
    pth = pathlib.Path(p)
    if not pth.is_absolute():
        pth = pathlib.Path(root) / pth
    resolved.append(pth)

# try to locate file
target = None
for p in resolved:
    candidate = p / f"{strat}.py"
    if candidate.exists():
        target = candidate
        break

# if not found, search for class definition
if target is None:
    for p in resolved:
        if not p.exists():
            continue
        for f in p.rglob('*.py'):
            try:
                txt = f.read_text(errors='ignore')
            except Exception:
                continue
            if re.search(rf"class\s+{re.escape(strat)}\b", txt):
                target = f
                break
        if target:
            break

if target is None:
    # fallback to config timeframe only
    tf = cfg.get('timeframe','')
    if tf:
        print(tf)
    else:
        print('')
    raise SystemExit(0)

text = target.read_text(errors='ignore')

# find timeframes
frames = set()
for m in re.finditer(r"\btimeframe\s*=\s*['\"]([^'\"]+)['\"]", text):
    frames.add(m.group(1))
for m in re.finditer(r"\binformative_timeframe\s*=\s*['\"]([^'\"]+)['\"]", text):
    frames.add(m.group(1))
for m in re.finditer(r"@informative\(\s*['\"]([^'\"]+)['\"]\s*\)", text):
    frames.add(m.group(1))

# also include config timeframe if none detected
if not frames:
    tf = cfg.get('timeframe','')
    if tf:
        frames.add(tf)

print(','.join(sorted(frames)))
PY
}

# Check if data exists for given timeframes & pairs
check_data() {
  local tfs_csv="$1"
  local result
  result=$(CONFIG="$CONFIG" ROOT_DIR="$ROOT_DIR" TIMEFRAMES="$tfs_csv" python - <<'PY'
import os, json, pathlib
cfg = json.load(open(os.environ['CONFIG']))
root = os.environ['ROOT_DIR']
exchange = cfg.get('exchange', {}).get('name', '')
whitelist = cfg.get('exchange', {}).get('pair_whitelist', [])

data_dir = cfg.get('data_directory') or cfg.get('datadir')
if not data_dir:
    data_dir = os.path.join(root, 'user_data', 'data', exchange)

raw_tfs = os.environ.get('TIMEFRAMES', '')
tfs = [t.strip() for t in raw_tfs.split(',') if t.strip()]

p = pathlib.Path(data_dir)
if not p.exists() or not any(p.rglob('*')):
    print(f"MISSING: 数据目录为空或不存在: {data_dir}")
    raise SystemExit(1)

exts = ('.json', '.feather', '.parquet', '.csv')
files = [f for f in p.rglob('*') if f.is_file() and f.suffix.lower() in exts]
if not files:
    print(f"MISSING: 数据目录没有数据文件: {data_dir}")
    raise SystemExit(1)

missing = []

# Normalize helper

def pair_tokens(pair: str):
    tokens = set()
    base = pair.lower()
    tokens.add(base)
    tokens.add(base.replace('/', '_'))
    tokens.add(base.replace('/', '-'))
    tokens.add(base.replace('/', ''))
    tokens.add(base.replace('/', '_').replace(':','_'))
    tokens.add(base.replace('/', '-').replace(':','-'))
    return [t for t in tokens if t]

files_l = [str(f).lower() for f in files]

for tf in tfs:
    tf_l = tf.lower()
    if not any(tf_l in name for name in files_l):
        for pair in whitelist:
            missing.append((pair, tf))
        continue
    for pair in whitelist:
        tokens = pair_tokens(pair)
        found = False
        for name in files_l:
            if tf_l in name and any(tok in name for tok in tokens):
                found = True
                break
        if not found:
            missing.append((pair, tf))

if missing:
    print("MISSING: 以下交易对/周期数据不存在：")
    for pair, tf in missing:
        print(f"  - {pair} @ {tf}")
    raise SystemExit(1)

print("OK")
PY
  )

  echo "$result"
  if [[ "$result" == OK* ]]; then
    return 0
  fi
  return 1
}

run_cmd() {
  echo ""
  echo "${YELLOW}即将执行:${NC} $*"
  read -r -p "确认执行? (y/N): " yn
  case "$yn" in
    [yY]*)
      eval "$@"
      ;;
    *)
      echo "已取消。"
      ;;
  esac
}

# Download data helper
prompt_download_data() {
  local tfs_csv="$1"
  local timerange="$2"
  local days=""

  echo ""
  echo "${YELLOW}检测到数据缺失。${NC}"
  read -r -p "是否现在下载数据? (y/N): " yn
  case "$yn" in
    [yY]*)
      if [[ -z "$timerange" ]]; then
        read -r -p "时间范围 (例如 20240101-20241231，留空则用天数): " timerange
      fi
      if [[ -z "$timerange" ]]; then
        read -r -p "下载天数 (例如 30): " days
      fi
      IFS=',' read -r -a tfs <<< "$tfs_csv"
      for tf in "${tfs[@]}"; do
        tf_trim="$(echo "$tf" | xargs)"
        if [[ -z "$tf_trim" ]]; then
          continue
        fi
        if [[ -n "$timerange" ]]; then
          run_cmd "$FT_CMD download-data --config '$CONFIG' --timeframe '$tf_trim' --timerange '$timerange'"
        else
          run_cmd "$FT_CMD download-data --config '$CONFIG' --timeframe '$tf_trim' --days '$days'"
        fi
      done
      ;;
    *)
      echo "已跳过下载。"
      ;;
  esac
}

# ----------- 子菜单：回测 -----------
menu_backtesting() {
  while true; do
    print_header
    echo "${BOLD}[回测]${NC} 请选择功能:"
    echo "  1) 运行回测"
    echo "  2) 查看回测结果列表"
    echo "  3) 回测分析"
    echo "  4) 绘制收益图"
    echo "  0) 返回主菜单"
    echo ""
    read -r -p "选择: " choice
    choice=$(echo "$choice" | tr 'A-Z' 'a-z')
    case "$choice" in
      1)
        default_strat=$(get_config_value strategy)
        read -r -p "策略名 (默认: $default_strat): " strat
        strat=${strat:-$default_strat}
        read -r -p "时间范围 (例如 20240101-20241231，留空跳过): " timerange

        # 检测策略周期
        detected_tfs=$(detect_timeframes "$strat")
        read -r -p "需要检查的数据周期(逗号分隔, 默认: ${detected_tfs}): " tfs
        if [[ -z "$tfs" ]]; then
          tfs="$detected_tfs"
        fi

        if ! check_data "$tfs"; then
          prompt_download_data "$tfs" "$timerange"
        fi

        extra=""
        if [[ -n "$timerange" ]]; then extra="--timerange $timerange"; fi
        run_cmd "$FT_CMD backtesting --config '$CONFIG' --strategy '$strat' $extra"
        pause
        ;;
      2)
        run_cmd "$FT_CMD backtesting-show --config '$CONFIG'"
        pause
        ;;
      3)
        run_cmd "$FT_CMD backtesting-analysis --config '$CONFIG'"
        pause
        ;;
      4)
        default_strat=$(get_config_value strategy)
        read -r -p "策略名 (默认: $default_strat): " strat
        strat=${strat:-$default_strat}
        run_cmd "$FT_CMD plot-profit --config '$CONFIG' --strategy '$strat'"
        pause
        ;;
      0|q) return ;;
      *) echo "无效选择"; pause ;;
    esac
  done
}

# ----------- 子菜单：参数优化 -----------
menu_hyperopt() {
  while true; do
    print_header
    echo "${BOLD}[参数优化]${NC} 请选择功能:"
    echo "  1) 运行 Hyperopt"
    echo "  2) 查看 Hyperopt 列表"
    echo "  3) 查看 Hyperopt 详情"
    echo "  0) 返回主菜单"
    echo ""
    read -r -p "选择: " choice
    choice=$(echo "$choice" | tr 'A-Z' 'a-z')
    case "$choice" in
      1)
        default_strat=$(get_config_value strategy)
        read -r -p "策略名 (默认: $default_strat): " strat
        strat=${strat:-$default_strat}
        read -r -p "优化轮数 epochs (默认 100): " epochs
        read -r -p "优化空间 spaces (默认: buy sell): " spaces
        read -r -p "损失函数 (留空使用默认): " loss
        read -r -p "时间范围 (例如 20240101-20241231，留空跳过): " timerange

        epochs=${epochs:-100}
        spaces=${spaces:-"buy sell"}

        # 检测策略周期并提示下载
        detected_tfs=$(detect_timeframes "$strat")
        if ! check_data "$detected_tfs"; then
          prompt_download_data "$detected_tfs" "$timerange"
        fi

        extra="--epochs $epochs --spaces $spaces"
        if [[ -n "$loss" ]]; then extra+=" --hyperopt-loss $loss"; fi
        if [[ -n "$timerange" ]]; then extra+=" --timerange $timerange"; fi

        run_cmd "$FT_CMD hyperopt --config '$CONFIG' --strategy '$strat' $extra"
        pause
        ;;
      2)
        run_cmd "$FT_CMD hyperopt-list --config '$CONFIG'"
        pause
        ;;
      3)
        read -r -p "Hyperopt 结果ID: " hid
        run_cmd "$FT_CMD hyperopt-show --config '$CONFIG' --hyperopt-identifier '$hid'"
        pause
        ;;
      0|q) return ;;
      *) echo "无效选择"; pause ;;
    esac
  done
}

# ----------- 子菜单：机器学习 / FreqAI -----------
menu_freqai() {
  while true; do
    print_header
    echo "${BOLD}[机器学习 / FreqAI]${NC} 请选择功能:"
    echo "  1) 列出可用 FreqAI 模型"
    echo "  2) 使用 FreqAI 回测 (需要配置支持)"
    echo "  0) 返回主菜单"
    echo ""
    read -r -p "选择: " choice
    choice=$(echo "$choice" | tr 'A-Z' 'a-z')
    case "$choice" in
      1)
        run_cmd "$FT_CMD list-freqaimodels --config '$CONFIG'"
        pause
        ;;
      2)
        read -r -p "策略名 (FreqAI 策略): " strat
        read -r -p "FreqAI 模型名: " model
        read -r -p "时间范围 (例如 20240101-20241231，留空跳过): " timerange

        detected_tfs=$(detect_timeframes "$strat")
        if ! check_data "$detected_tfs"; then
          prompt_download_data "$detected_tfs" "$timerange"
        fi

        extra=""
        if [[ -n "$timerange" ]]; then extra="--timerange $timerange"; fi
        run_cmd "$FT_CMD backtesting --config '$CONFIG' --strategy '$strat' --freqaimodel '$model' $extra"
        pause
        ;;
      0|q) return ;;
      *) echo "无效选择"; pause ;;
    esac
  done
}

# ----------- 子菜单：数据管理 -----------
menu_data() {
  while true; do
    print_header
    echo "${BOLD}[数据管理]${NC} 请选择功能:"
    echo "  1) 下载数据"
    echo "  2) 列出已下载数据"
    echo "  3) 转换 K 线数据格式"
    echo "  4) 转换成交数据格式"
    echo "  5) 成交数据转 OHLCV"
    echo "  6) 按策略自动下载（智能识别周期）"
    echo "  0) 返回主菜单"
    echo ""
    read -r -p "选择: " choice
    choice=$(echo "$choice" | tr 'A-Z' 'a-z')
    case "$choice" in
      1)
        read -r -p "时间周期(逗号分隔，如 5m,1h): " tfs
        read -r -p "时间范围 (例如 20240101-20241231，留空则用天数): " timerange
        if [[ -z "$timerange" ]]; then
          read -r -p "下载天数 (例如 30): " days
        fi
        IFS=',' read -r -a arr <<< "$tfs"
        for tf in "${arr[@]}"; do
          tf_trim="$(echo "$tf" | xargs)"
          if [[ -z "$tf_trim" ]]; then
            continue
          fi
          if [[ -n "$timerange" ]]; then
            run_cmd "$FT_CMD download-data --config '$CONFIG' --timeframe '$tf_trim' --timerange '$timerange'"
          else
            run_cmd "$FT_CMD download-data --config '$CONFIG' --timeframe '$tf_trim' --days '$days'"
          fi
        done
        pause
        ;;
      2)
        run_cmd "$FT_CMD list-data --config '$CONFIG'"
        pause
        ;;
      3)
        run_cmd "$FT_CMD convert-data --config '$CONFIG'"
        pause
        ;;
      4)
        run_cmd "$FT_CMD convert-trade-data --config '$CONFIG'"
        pause
        ;;
      5)
        run_cmd "$FT_CMD trades-to-ohlcv --config '$CONFIG'"
        pause
        ;;
      6)
        default_strat=$(get_config_value strategy)
        read -r -p "策略名 (默认: $default_strat): " strat
        strat=${strat:-$default_strat}
        detected_tfs=$(detect_timeframes "$strat")
        echo "检测到策略周期: ${detected_tfs}"
        read -r -p "时间范围 (例如 20240101-20241231，留空则用天数): " timerange
        if [[ -z "$timerange" ]]; then
          read -r -p "下载天数 (例如 30): " days
        fi
        IFS=',' read -r -a arr <<< "$detected_tfs"
        for tf in "${arr[@]}"; do
          tf_trim="$(echo "$tf" | xargs)"
          if [[ -z "$tf_trim" ]]; then
            continue
          fi
          if [[ -n "$timerange" ]]; then
            run_cmd "$FT_CMD download-data --config '$CONFIG' --timeframe '$tf_trim' --timerange '$timerange'"
          else
            run_cmd "$FT_CMD download-data --config '$CONFIG' --timeframe '$tf_trim' --days '$days'"
          fi
        done
        pause
        ;;
      0|q) return ;;
      *) echo "无效选择"; pause ;;
    esac
  done
}

# ----------- 子菜单：策略管理 -----------
menu_strategy() {
  while true; do
    print_header
    echo "${BOLD}[策略管理]${NC} 请选择功能:"
    echo "  1) 新建策略"
    echo "  2) 列出策略"
    echo "  3) 策略更新器"
    echo "  0) 返回主菜单"
    echo ""
    read -r -p "选择: " choice
    choice=$(echo "$choice" | tr 'A-Z' 'a-z')
    case "$choice" in
      1)
        read -r -p "新策略名: " strat
        run_cmd "$FT_CMD new-strategy --config '$CONFIG' --strategy '$strat'"
        pause
        ;;
      2)
        run_cmd "$FT_CMD list-strategies --config '$CONFIG'"
        pause
        ;;
      3)
        run_cmd "$FT_CMD strategy-updater"
        pause
        ;;
      0|q) return ;;
      *) echo "无效选择"; pause ;;
    esac
  done
}

# ----------- 子菜单：交易对 / 市场信息 -----------
menu_market() {
  while true; do
    print_header
    echo "${BOLD}[交易对/市场信息]${NC} 请选择功能:"
    echo "  1) 列出交易所"
    echo "  2) 列出市场"
    echo "  3) 列出交易对"
    echo "  4) 列出时间周期"
    echo "  0) 返回主菜单"
    echo ""
    read -r -p "选择: " choice
    choice=$(echo "$choice" | tr 'A-Z' 'a-z')
    case "$choice" in
      1)
        run_cmd "$FT_CMD list-exchanges"
        pause
        ;;
      2)
        run_cmd "$FT_CMD list-markets --config '$CONFIG'"
        pause
        ;;
      3)
        run_cmd "$FT_CMD list-pairs --config '$CONFIG'"
        pause
        ;;
      4)
        run_cmd "$FT_CMD list-timeframes"
        pause
        ;;
      0|q) return ;;
      *) echo "无效选择"; pause ;;
    esac
  done
}

# ----------- 子菜单：风险/质量分析 -----------
menu_risk() {
  while true; do
    print_header
    echo "${BOLD}[风险/质量分析]${NC} 请选择功能:"
    echo "  1) Edge 分析"
    echo "  2) Lookahead Analysis"
    echo "  3) Recursive Analysis"
    echo "  0) 返回主菜单"
    echo ""
    read -r -p "选择: " choice
    choice=$(echo "$choice" | tr 'A-Z' 'a-z')
    case "$choice" in
      1)
        run_cmd "$FT_CMD edge --config '$CONFIG'"
        pause
        ;;
      2)
        read -r -p "策略名: " strat
        run_cmd "$FT_CMD lookahead-analysis --config '$CONFIG' --strategy '$strat'"
        pause
        ;;
      3)
        read -r -p "策略名: " strat
        run_cmd "$FT_CMD recursive-analysis --config '$CONFIG' --strategy '$strat'"
        pause
        ;;
      0|q) return ;;
      *) echo "无效选择"; pause ;;
    esac
  done
}

# ---------------- 主菜单 ----------------
while true; do
  print_header
  echo "请选择功能模块:"
  echo "  1) 回测"
  echo "  2) 参数优化 (Hyperopt)"
  echo "  3) 机器学习 (FreqAI)"
  echo "  4) 数据管理"
  echo "  5) 策略管理"
  echo "  6) 交易对/市场信息"
  echo "  7) 风险/质量分析"
  echo "  8) 修改配置文件路径"
  echo "  0) 退出"
  echo ""
  read -r -p "选择: " main_choice
  main_choice=$(echo "$main_choice" | tr 'A-Z' 'a-z')
  case "$main_choice" in
    1|b) menu_backtesting ;;
    2|h) menu_hyperopt ;;
    3|m) menu_freqai ;;
    4|d) menu_data ;;
    5|s) menu_strategy ;;
    6|p) menu_market ;;
    7|r) menu_risk ;;
    8|c) ask_config ;;
    0|q) echo "Bye."; exit 0 ;;
    *) echo "无效选择"; pause ;;
  esac
 done
