#!/bin/bash
set -e

# 1. Chờ JobManager sẵn sàng
sleep 10

# 2. Submit PyFlink job tự động
python /opt/flink/code/consumer_flink.py

# 3. Giữ container chạy nếu job streaming
tail -f /dev/null
