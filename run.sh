#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
LOG_DIR="$SCRIPT_DIR/logs"
EXPORT_DIR="$SCRIPT_DIR/export"
HDFS_BASE="/user/${USER:-$(whoami)}/cdr_project"

WITH_PROFILE=0
EXPORT=0
for arg in "$@"; do
  case "$arg" in
    --with-profile) WITH_PROFILE=1 ;;
    --export) EXPORT=1 ;;
    -h|--help)
      echo "Использование: ./run.sh [--with-profile] [--export]"
      echo "  без флагов      шаги 03-06: очистка, признаки, датасеты, проверка"
      echo "  --with-profile  сначала профилирование 02 и 02b"
      echo "  --export        в конце выгрузить датасеты из HDFS в $EXPORT_DIR"
      exit 0 ;;
    *) echo "Неизвестный флаг: $arg (см. ./run.sh --help)"; exit 1 ;;
  esac
done

SPARK_SUBMIT=(spark-submit --master yarn --deploy-mode client
  --num-executors 4 --executor-cores 2 --executor-memory 2g --driver-memory 2g)

mkdir -p "$LOG_DIR"

run_step() {
  local script="$1"
  local name="${script%.py}"
  local start end
  start=$(date +%s)
  echo "[$(date '+%H:%M:%S')] $name ..."
  if "${SPARK_SUBMIT[@]}" "$SCRIPT_DIR/scripts/$script" > "$LOG_DIR/$name.txt" 2> "$LOG_DIR/$name.err"; then
    end=$(date +%s)
    echo "[$(date '+%H:%M:%S')] $name готово за $((end - start)) с"
  else
    echo "[$(date '+%H:%M:%S')] $name ОШИБКА, подробности: $LOG_DIR/$name.err"
    tail -n 20 "$LOG_DIR/$name.err"
    exit 1
  fi
}

hdfs dfs -test -d "$HDFS_BASE/raw" || { echo "Нет исходных данных в $HDFS_BASE/raw (см. README)"; exit 1; }

TOTAL_START=$(date +%s)

if [ "$WITH_PROFILE" -eq 1 ]; then
  run_step 02_profile.py
  run_step 02b_checks.py
fi

run_step 03_clean.py
run_step 04_features.py
run_step 05_datasets.py
run_step 06_inspect.py

if [ "$EXPORT" -eq 1 ]; then
  echo "[$(date '+%H:%M:%S')] выгрузка датасетов в $EXPORT_DIR ..."
  rm -rf "$EXPORT_DIR"
  mkdir -p "$EXPORT_DIR"
  hdfs dfs -get "$HDFS_BASE/datasets" "$EXPORT_DIR/"
  du -sh "$EXPORT_DIR"/datasets/*
fi

TOTAL_END=$(date +%s)
echo "Конвейер завершён за $(( (TOTAL_END - TOTAL_START) / 60 )) мин $(( (TOTAL_END - TOTAL_START) % 60 )) с. Логи: $LOG_DIR"
