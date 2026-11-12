#!/bin/bash

PROJECT_DIR="/root/Downloads/BTC_Algo_Bot"
PYTHON="$PROJECT_DIR/venv/bin/python"

cd "$PROJECT_DIR" || exit 1

if [ ! -x "$PYTHON" ]; then
    echo "ERROR: Virtual environment not found!"
    exit 1
fi

echo "=================================="
echo " BTC ALGO BOT"
echo "=================================="
echo "Python: $PYTHON"
echo "Starting WebSocket application..."
echo "=================================="

exec "$PYTHON" "$PROJECT_DIR/Delta_Exchange/websocket_price.py" "$@"
