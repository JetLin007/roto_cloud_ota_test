# 1. 启动 broker（独立进程，关窗口也活着）
python ota_simulator.py broker-start
# 输出: broker 独立运行中 (PID=xxxxx, 端口 1885)
#       → 可以关这个窗口, broker 继续活

# 2. 验证 broker 真活着
netstat -ano | findstr ":1885" | findstr LISTENING
# 应看到: TCP    0.0.0.0:1885    LISTENING    PID

# 3. publish（复用已有 broker，不重启）
python ota_simulator.py publish --version 1.0.0

# 4. publish 退出后再查 broker 还活着
netstat -ano | findstr ":1885" | findstr LISTENING
# 应该还是同一个 PID！没被杀 ✓

# 5. 用完杀掉
python ota_simulator.py broker-stop