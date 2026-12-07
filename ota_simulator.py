"""
云端 OTA 模拟器 - Mobile Sales Cart RK Platform OTA
=================================================

功能:
1. HTTP 文件服务器 - 提供 Docker 镜像 tar.gz 下载
2. MQTT 云端客户端 - 发布 OTA 指令 / 订阅 OTA 状态
3. 模拟车端 OTA 状态上报流程

协议:
- 应用层 OTA 下发: cart/{cart_id}/ota/app/version (下行)
- OTA 状态上报:   cart/{cart_id}/ota/status      (上行)

使用方式:
  python ota_simulator.py                    # 启动 HTTP + MQTT 模拟器
  python ota_simulator.py publish --version 1.0.3   # 直接发布指定版本 OTA
  python ota_simulator.py --status           # 仅订阅 OTA 状态
"""

import json
import os
import sys
import time
import uuid
import signal
import hashlib
import base64
import threading
import argparse
import socket
import errno
import subprocess
from datetime import datetime
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from pathlib import Path

import paho.mqtt.client as mqtt

# ============================================================================
# 配置区 - 根据实际环境修改
# ============================================================================

# MQTT Broker 配置
# -------------------------------------------------------
# ⚠️ 两个不同概念, 不要混淆:
#
#   MQTT_BROKER_HOST    ← 客户端连接目标 (必须是具体 IP 或 hostname)
#   BROKER_LISTEN_HOST  ← 内置 broker 监听地址 (0.0.0.0 = 所有网卡)
#
# 场景 A: 本地单机测试
#         MQTT_BROKER_HOST = "127.0.0.1"
#         BROKER_LISTEN_HOST = "0.0.0.0"
#         → 脚本自动拉起 broker, paho-mqtt 连 127.0.0.1
#
# 场景 B: 真实 RK 车端 + Windows broker
#         MQTT_BROKER_HOST = "192.168.0.80"   (Windows 本机 IP, RK 能访问)
#         BROKER_LISTEN_HOST = "0.0.0.0"
#         → broker 监听所有网卡, RK + 云端都连 192.168.0.80
#
# 场景 C: 连接 RK 上的 Mosquitto (不启动内置 broker)
#         MQTT_BROKER_HOST = "192.168.0.194"  (RK 的 IP)
#         BROKER_LISTEN_HOST = ""  (留空表示不启动内置 broker)
# -------------------------------------------------------
MQTT_BROKER_HOST = "127.0.0.1"
MQTT_BROKER_PORT = 1885
MQTT_USERNAME = None
MQTT_PASSWORD = None

# 内置 broker 监听地址 (留空 "" = 不自动启动)
BROKER_LISTEN_HOST = "0.0.0.0"
BROKER_LISTEN_PORT = 1885

# 整车标识 (RK 车端的 cart_id, 两边必须一致)
CART_ID = "cart-0000001"

# HTTP 文件服务器 (为车端提供 tar.gz 镜像下载)
# -------------------------------------------------------
# HTTP_BASE_URL 必须填 RK 能访问到的 Windows 本机 IP
# 用 ipconfig 找 WLAN 或 以太网 适配器的 IPv4
# -------------------------------------------------------
HTTP_SERVER_HOST = "0.0.0.0"          # 监听所有网卡
HTTP_SERVER_PORT = 8000
#HTTP_BASE_URL = "http://192.168.0.80:8000"  # ← 改这里：车端能访问的地址
HTTP_BASE_URL = "http://192.168.0.80:8000"



# OTA 包目录
OTA_PACKAGES_DIR = Path(__file__).parent / "ota-packages"

# MQTT 主题 (根据协议文档 v1.3)
TOPIC_APP_VERSION = f"cart/{CART_ID}/ota/app/version"      # 云端下发
TOPIC_CHASSIS_VERSION = f"cart/{CART_ID}/ota/chassis/version"
TOPIC_OTA_STATUS = f"cart/{CART_ID}/ota/status"            # 车端上报

# ============================================================================
# 日志工具
# ============================================================================

def log(level: str, msg: str):
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    colors = {"INFO": "\033[94m", "OK": "\033[92m", "WARN": "\033[93m", "ERR": "\033[91m", "OTA": "\033[95m"}
    reset = "\033[0m"
    c = colors.get(level, "")
    print(f"[{ts}] {c}[{level}]{reset} {msg}")

# ============================================================================
# 内置 MQTT Broker 检测与启动
# ============================================================================

def is_port_available(host: str, port: int) -> bool:
    """检查端口是否空闲"""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind((host, port))
        return True
    except OSError:
        return False

def is_broker_alive(host: str, port: int, timeout: float = 2.0) -> bool:
    """快速检测 broker 是否可连接 (裸 TCP connect)"""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(timeout)
            s.connect((host, port))
        return True
    except OSError:
        return False

def is_real_broker(host: str, port: int, timeout: float = 3.0) -> bool:
    """用真正的 MQTT CONNECT 包探活 — 确认对端是 MQTT broker 而不是其他服务"""
    import struct
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(timeout)
            s.connect((host, port))
            # MQTT 3.1.1 CONNECT 最小包: 固定头 + 剩余长度 + "MQTT" + 协议级别 + flags + keepalive + client_id
            connect_pkt = bytes([
                0x10,  # CONNECT 固定头
                0x10,  # 剩余长度 = 16
                0x00, 0x04, ord('M'), ord('Q'), ord('T'), ord('T'),  # Protocol Name "MQTT"
                0x04,  # Protocol Level 4 = MQTT 3.1.1
                0x02,  # Connect Flags (clean session)
                0x00, 0x3c,  # Keepalive = 60
                0x00, 0x04, ord('p'), ord('i'), ord('n'), ord('g'),  # client_id = "ping"
            ])
            s.sendall(connect_pkt)
            # 读 CONNACK (至少 2 字节)
            resp = s.recv(4)
            if len(resp) >= 2 and resp[0] == 0x20:  # CONNACK 固定头 = 0x20
                return True
    except (OSError, IndexError):
        pass
    return False

def _probe_candidates(connect_host: str, connect_port: int) -> list[tuple[str, int]]:
    """
    生成一组探活候选地址 — Windows 上本机 WLAN IP 连自己有时不稳定,
    依次尝试多个候选 (127.0.0.1 / localhost / 目标 IP)
    """
    candidates = []
    seen = set()
    for host in ["127.0.0.1", "localhost", connect_host]:
        if host not in seen:
            candidates.append((host, connect_port))
            seen.add(host)
    return candidates

def maybe_start_broker(listen_host: str, listen_port: int,
                      connect_host: str = None, connect_port: int = None,
                      force: bool = False) -> threading.Thread | None:
    """
    Broker 智能检测 + 自动启动:
    
    listen_host/port  — 内置 broker 监听地址 (如 0.0.0.0:1885)
    connect_host/port — 客户端要连接的目标 (如 192.168.0.80:1885)
                        默认=listen_host:listen_port
    force             — True = 强制启动内置 broker (debug 用), 默认 False = 尽量复用已有
    
    策略 (尽量不重启 broker):
    1. 依次在多个候选地址探活 → 任何一个确认是 MQTT broker 就复用
    2. 全部不通 → 启动内置 broker
    3. 启动后再探活确认
    
    返回: broker 线程 (仅当前进启动了的) 或 None (复用已有)
    """
    if connect_host is None:
        connect_host = listen_host
    if connect_port is None:
        connect_port = listen_port
    
    # ========== ① 多地址探活: 看看有没有 broker 在跑 ==========
    if not force:
        for host, port in _probe_candidates(connect_host, connect_port):
            if is_real_broker(host, port):
                tag = "" if (host, port) == (connect_host, connect_port) else f" (via {host})"
                log("OK", f"检测到已有 MQTT Broker 在运行: {connect_host}:{connect_port}{tag}")
                log("INFO", "→ 复用已有 broker, 不重启 ✓")
                return None
    
    # ========== ② 没找到 broker → 启动内置 ==========
    if not is_port_available(listen_host, listen_port):
        log("WARN", f"监听端口 {listen_host}:{listen_port} 被占用但确认不了是 MQTT broker")
        log("WARN", "可能是其他服务, 尝试继续连接...")
        return None
    
    log("INFO", f"启动内置 MQTT Broker 监听: {listen_host}:{listen_port}")
    
    # ====== 用 subprocess 独立启动 broker, simulator 退出不影响 ======
    broker_script = str(Path(__file__).parent / "mqtt_broker.py")
    
    # Windows DETACHED_PROCESS: 让子进程不依赖父进程 console/生命周期
    # Linux 用 start_new_session=True
    creationflags = 0
    start_new_session = False
    if sys.platform == "win32":
        # DETACHED_PROCESS (0x00000008) + CREATE_NEW_PROCESS_GROUP (0x00000200)
        creationflags = 0x00000208
    else:
        start_new_session = True
    
    try:
        proc = subprocess.Popen(
            [sys.executable, broker_script, "--host", listen_host, "--port", str(listen_port)],
            creationflags=creationflags,
            start_new_session=start_new_session,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except Exception as e:
        log("ERR", f"broker 子进程启动失败: {e}")
        return None
    
    # ========== ③ 等待内置 broker 就绪 ==========
    for _ in range(50):
        time.sleep(0.1)
        # 子进程是否还活着
        try:
            proc.poll()
            if proc.returncode is not None:
                log("ERR", f"broker 子进程意外退出 (code={proc.returncode})")
                return None
        except Exception:
            pass
        
        for host, port in _probe_candidates(connect_host, connect_port):
            if is_broker_alive(host, port, timeout=0.5):
                log("OK", f"内置 Broker 就绪 (PID={proc.pid}, 监听 {listen_host}:{listen_port})")
                return proc
    
    log("ERR", f"内置 broker 启动超时 (listen={listen_host}:{listen_port})")
    return None

# ============================================================================
# HTTP 文件服务器
# ============================================================================

class OtaFileHandler(SimpleHTTPRequestHandler):
    """HTTP 服务器，从 ota-packages 目录提供静态文件"""
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(OTA_PACKAGES_DIR), **kwargs)
    
    def log_message(self, format, *args):
        """自定义日志"""
        log("HTTP", f"{self.address_string()} - {format % args}")

    def end_headers(self):
        """禁用 keepalive + 不缓存，避免 Bridge 下载被断"""
        self.send_header('Cache-Control', 'no-store, no-cache, must-revalidate')
        self.send_header('Connection', 'close')
        super().end_headers()

def start_http_server():
    """启动 HTTP 文件服务器（多线程，不阻塞长下载）"""
    server = ThreadingHTTPServer((HTTP_SERVER_HOST, HTTP_SERVER_PORT), OtaFileHandler)
    log("INFO", f"HTTP server started: http://{HTTP_SERVER_HOST}:{HTTP_SERVER_PORT}")
    log("INFO", f"OTA packages dir: {OTA_PACKAGES_DIR}")
    log("INFO", f"车端访问地址: {HTTP_BASE_URL}")
    return server

# ============================================================================
# OTA Payload 构建
# ============================================================================

def build_ota_payload(manifest: dict, image_base_url: str) -> dict:
    """
    从 manifest 构建完整的 MQTT OTA 指令 Payload
    
    对应协议文档 2.2.9 应用层 OTA 下发
    """
    payload = manifest["mqtt_payload"].copy()
    
    # 替换 image_url 为实际可访问地址
    tarball_name = f"{manifest['package']}-v{manifest['version']}.tar.gz"
    payload["image_url"] = f"{image_base_url}/{tarball_name}"
    
    # 确保有唯一 msg_id
    if not payload.get("msg_id") or payload["msg_id"].startswith("uuid-"):
        payload["msg_id"] = f"cloud-{uuid.uuid4().hex[:12]}"
    
    # 更新时间戳
    payload["timestamp"] = int(time.time() * 1000)
    
    return payload

def load_manifest(version: str) -> dict:
    """加载指定版本的 manifest 文件"""
    manifest_path = OTA_PACKAGES_DIR / f"manifest-v{version}.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Manifest not found: {manifest_path}")
    
    with open(manifest_path, "r", encoding="utf-8") as f:
        return json.load(f)

# ============================================================================
# MQTT 云端客户端
# ============================================================================

class CloudOtaClient:
    """MQTT 云端 OTA 客户端"""
    
    def __init__(self):
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"cloud-ota-{uuid.uuid4().hex[:8]}")
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        
        if MQTT_USERNAME:
            self.client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
        
        self.connected = threading.Event()
        self.ota_received = threading.Event()
        self.last_status = None
    
    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            log("OK", f"MQTT connected to {MQTT_BROKER_HOST}:{MQTT_BROKER_PORT}")
            self.connected.set()
            # 订阅车端 OTA 状态
            client.subscribe(TOPIC_OTA_STATUS, qos=1)
            log("INFO", f"Subscribed: {TOPIC_OTA_STATUS}")
        else:
            log("ERR", f"MQTT connect failed: {reason_code}")
    
    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        log("WARN", f"MQTT disconnected: {reason_code}")
        self.connected.clear()
    
    def _on_message(self, client, userdata, msg):
        """处理车端上报的 OTA 状态"""
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
            self.last_status = payload
            self.ota_received.set()
            
            topic_short = msg.topic.split("/")[-1]
            
            if topic_short == "status":
                stage = payload.get("stage", "?")
                progress = payload.get("progress", 0)
                result = payload.get("result")
                ota_id = payload.get("ota_task_id", "?")
                target_v = payload.get("target_version", "?")
                
                stage_colors = {
                    "DOWNLOADING": "\033[94m",
                    "VERIFYING": "\033[93m",
                    "INSTALLING": "\033[95m",
                    "FINISHED":   "\033[92m",
                    "ROLLBACK":   "\033[91m",
                    "FAILED":     "\033[91m",
                }
                c = stage_colors.get(stage, "")
                reset = "\033[0m"
                
                if result:
                    result_color = "\033[92m" if "SUCCESS" in result else "\033[91m"
                    log("OTA", f"[{ota_id}] v{target_v} → {c}{stage}{reset} {progress}% → {result_color}{result}{reset}")
                else:
                    log("OTA", f"[{ota_id}] v{target_v} → {c}{stage}{reset} {progress}%")
        
        except json.JSONDecodeError as e:
            log("ERR", f"Invalid JSON on {msg.topic}: {e}")
        except Exception as e:
            log("ERR", f"Message handler error: {e}")
    
    def connect(self):
        """连接 MQTT Broker"""
        log("INFO", f"Connecting to MQTT {MQTT_BROKER_HOST}:{MQTT_BROKER_PORT}...")
        self.client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, keepalive=60)
        self.client.loop_start()
        
        # 等待连接
        if not self.connected.wait(timeout=5):
            raise ConnectionError("MQTT connection timeout")
    
    def disconnect(self):
        """断开连接"""
        self.client.loop_stop()
        self.client.disconnect()
        log("INFO", "MQTT disconnected")
    
    def publish_ota(self, payload: dict):
        """发布 OTA 指令"""
        topic = TOPIC_APP_VERSION
        msg_json = json.dumps(payload, ensure_ascii=False, indent=2)
        
        log("OTA", f"Publishing OTA command → {topic}")
        log("OTA", f"  target_version: {payload['target_version']}")
        log("OTA", f"  ota_task_id:    {payload['ota_task_id']}")
        log("OTA", f"  image_url:      {payload['image_url']}")
        log("OTA", f"  sha256:         {payload['sha256'][:16]}...")
        log("OTA", f"  delivery:       {payload['delivery']}")
        
        result = self.client.publish(topic, msg_json, qos=1, retain=False)
        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            log("OK", f"OTA command sent OK (mid={result.mid})")
        else:
            log("ERR", f"Publish failed: {result.rc}")
    
    def wait_for_status(self, timeout: float = 30) -> dict | None:
        """等待车端上报状态"""
        self.ota_received.clear()
        if self.ota_received.wait(timeout=timeout):
            return self.last_status
        return None

# ============================================================================
# 模拟车端 OTA 状态上报 (测试用)
# ============================================================================

def simulate_vehicle_ota_flow(cloud_client: CloudOtaClient):
    """
    模拟车端完整 OTA 流程
    
    真实流程由 cart-ota-agent 在车端执行，这里仅用于
    测试云端 MQTT 通信和状态上报链路是否正常。
    """
    test_payload = {
        "msg_id": f"sim-{uuid.uuid4().hex[:8]}",
        "timestamp": int(time.time() * 1000),
        "ota_task_id": "task-sim-test-001",
        "target_module": "APP",
        "target_version": "1.1.0",
        "stage": "DOWNLOADING",
        "progress": 0,
        "result": None
    }
    
    stages = [
        ("DOWNLOADING", [10, 25, 40, 55, 70, 85, 100]),
        ("VERIFYING", [0, 50, 100]),
        ("INSTALLING", [0, 33, 66, 100]),
    ]
    
    log("WARN", "=== 开始模拟车端 OTA 状态上报 (测试模式) ===")
    
    for stage, progresses in stages:
        for p in progresses:
            test_payload["stage"] = stage
            test_payload["progress"] = p
            test_payload["timestamp"] = int(time.time() * 1000)
            
            cloud_client.client.publish(
                TOPIC_OTA_STATUS,
                json.dumps(test_payload),
                qos=1
            )
            time.sleep(0.5)
    
    # 最终成功
    test_payload["stage"] = "INSTALLING"
    test_payload["progress"] = 100
    test_payload["result"] = "SUCCESS"
    test_payload["timestamp"] = int(time.time() * 1000)
    cloud_client.client.publish(
        TOPIC_OTA_STATUS,
        json.dumps(test_payload),
        qos=1
    )
    
    log("OK", "=== 模拟 OTA 流程完成 ===")

# ============================================================================
# 主程序
# ============================================================================

def cmd_list(args):
    """列出可用 OTA 包"""
    manifests = sorted(OTA_PACKAGES_DIR.glob("manifest-v*.json"))
    if not manifests:
        log("WARN", "No manifest files found")
        return
    
    print(f"\n可用 OTA 包 ({len(manifests)} 个):")
    print("-" * 72)
    for m_path in manifests:
        with open(m_path, "r", encoding="utf-8") as f:
            m = json.load(f)
        tarball = m["tarball"]
        print(f"  v{m['version']:>8s}  |  {tarball['size_bytes']/1024/1024:>8.1f} MB  |  sha256: {tarball['sha256'][:16]}...")
    print()

def cmd_publish(args):
    """直接发布指定版本 OTA 指令"""
    # 启动 HTTP 服务器
    http_server = start_http_server()
    http_thread = threading.Thread(target=http_server.serve_forever, daemon=True)
    http_thread.start()
    time.sleep(0.3)
    
    # 自动启动内置 broker (用 BROKER_LISTEN_HOST 监听, 客户端连 MQTT_BROKER_HOST)
    if BROKER_LISTEN_HOST:
        broker_thread = maybe_start_broker(
            BROKER_LISTEN_HOST, BROKER_LISTEN_PORT,
            MQTT_BROKER_HOST, MQTT_BROKER_PORT,
        )
    else:
        broker_thread = None
    
    # 加载 manifest
    manifest = load_manifest(args.version)
    log("INFO", f"Loaded manifest: package={manifest['package']} version={manifest['version']}")
    
    # 构建 payload
    payload = build_ota_payload(manifest, HTTP_BASE_URL)
    
    # 连接 MQTT 并发布
    cloud = CloudOtaClient()
    try:
        cloud.connect()
        time.sleep(0.5)
        
        task_id = payload["ota_task_id"]
        cloud.publish_ota(payload)

        # 等待车端状态 (如果车端在运行会自动响应)
        log("INFO", "等待车端 OTA 状态上报 (Ctrl+C 取消)...")
        acked = False        # 是否已收到本轮任务的任何状态
        retries = 0
        MAX_RETRIES = 10     # 每 30s 无任何响应就重发一次
        try:
            while True:
                status = cloud.wait_for_status(timeout=30)
                if status:
                    if status.get("ota_task_id") != task_id:
                        log("INFO", f"忽略非本轮状态: {status.get('ota_task_id')} "
                                     f"({status.get('stage')} {status.get('progress')}%)")
                        continue
                    acked = True
                    if status.get("result"):
                        log("OK", "OTA 流程结束")
                        break
                else:
                    if acked:
                        continue      # 安装期容器重启会有空窗，继续等，别重发
                    retries += 1
                    if retries > MAX_RETRIES:
                        log("ERR", f"重发 {MAX_RETRIES} 次仍无车端响应，放弃")
                        break
                    log("WARN", f"30s 内无车端响应（可能断连/离线），第 {retries} 次重发 OTA 命令")
                    cloud.publish_ota(payload)
        except KeyboardInterrupt:
            pass
        
        # 测试模式
        if args.simulate:
            time.sleep(1)
            simulate_vehicle_ota_flow(cloud)
        
    finally:
        cloud.disconnect()
        http_server.shutdown()

def cmd_subscribe(args):
    """仅订阅 OTA 状态"""
    # 自动启动内置 broker (用 BROKER_LISTEN_HOST 监听, 客户端连 MQTT_BROKER_HOST)
    if BROKER_LISTEN_HOST:
        broker_thread = maybe_start_broker(
            BROKER_LISTEN_HOST, BROKER_LISTEN_PORT,
            MQTT_BROKER_HOST, MQTT_BROKER_PORT,
        )
    else:
        broker_thread = None
    
    cloud = CloudOtaClient()
    try:
        cloud.connect()
        log("INFO", "正在监听 OTA 状态 (Ctrl+C 退出)...")
        log("INFO", f"Topic: {TOPIC_OTA_STATUS}")
        
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        cloud.disconnect()

def cmd_http_only(args):
    """仅启动 HTTP 文件服务器"""
    http_server = start_http_server()
    try:
        log("INFO", "HTTP server running (Ctrl+C 退出)...")
        http_server.serve_forever()
    except KeyboardInterrupt:
        http_server.shutdown()

def cmd_broker_start(args):
    """启动独立 broker 进程 (detached, 退出 simulator 不影响)"""
    proc = maybe_start_broker(
        BROKER_LISTEN_HOST, BROKER_LISTEN_PORT,
        MQTT_BROKER_HOST, MQTT_BROKER_PORT,
        force=True,
    )
    if proc is None:
        log("OK", "broker 启动或检测已有 ✓")
    else:
        log("OK", f"broker 独立运行中 (PID={proc.pid}, 端口 {BROKER_LISTEN_PORT})")
        log("INFO", "→ 可以关这个窗口, broker 继续活")
        log("INFO", f"→ 关闭 broker: taskkill /PID {proc.pid} /F")

def cmd_broker_stop(args):
    """杀掉指定端口的 broker"""
    import subprocess as _sp
    # 找到监听端口的进程
    if sys.platform == "win32":
        netstat = _sp.run(["netstat", "-ano"], capture_output=True, text=True).stdout
        for line in netstat.splitlines():
            if f":{BROKER_LISTEN_PORT}" in line and "LISTENING" in line:
                parts = line.split()
                pid = int(parts[-1])
                if pid:
                    _sp.run(["taskkill", "/PID", str(pid), "/F"], capture_output=True)
                    log("OK", f"已杀掉 broker PID={pid}")
                    return
    else:
        _sp.run(["fuser", "-k", f"{BROKER_LISTEN_PORT}/tcp"], capture_output=True)
    log("WARN", f"没找到 broker 监听端口 {BROKER_LISTEN_PORT}")

def main():
    parser = argparse.ArgumentParser(
        description="云端 OTA 模拟器 - Mobile Sales Cart RK Platform",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python ota_simulator.py broker-start                  # 启动 broker (独立进程, 关窗口也活着)
  python ota_simulator.py broker-stop                   # 杀掉 broker
  python ota_simulator.py publish --version 1.0.0        # 发布 OTA (自动检测/启动 broker)
  python ota_simulator.py publish --version 1.0.0 --simulate
  python ota_simulator.py subscribe                     # 订阅 OTA 状态
  python ota_simulator.py http                          # 仅启动 HTTP 服务
        """
    )
    
    sub = parser.add_subparsers(dest="command", required=True)
    
    # list
    sub.add_parser("list", help="列出可用 OTA 包")
    
    # publish
    p_pub = sub.add_parser("publish", help="发布 OTA 指令")
    p_pub.add_argument("--version", "-v", required=True, help="目标版本 (如 1.1.0)")
    p_pub.add_argument("--simulate", action="store_true", help="同时模拟车端上报 (测试)")
    p_pub.add_argument("--http-url", default=None, help="覆盖默认 HTTP 基础 URL")
    
    # subscribe
    sub.add_parser("subscribe", help="订阅 OTA 状态 (监听车端上报)")
    
    # http
    sub.add_parser("http", help="仅启动 HTTP 文件服务器")
    
    # broker start/stop
    sub.add_parser("broker-start", help="启动独立 broker 进程 (detached, 关窗口也活着)")
    sub.add_parser("broker-stop", help="杀掉 broker (按 BROKER_LISTEN_PORT)")
    
    args = parser.parse_args()
    
    # 允许命令行覆盖 HTTP URL
    if hasattr(args, "http_url") and args.http_url:
        global HTTP_BASE_URL
        HTTP_BASE_URL = args.http_url
        log("WARN", f"HTTP_BASE_URL overridden to: {HTTP_BASE_URL}")
    
    print(r"""
╔══════════════════════════════════════════════════════════╗
║       Cloud OTA Simulator for RK Platform                ║
║       Mobile Sales Cart - Docker Image OTA                ║
╚══════════════════════════════════════════════════════════╝
    """)
    
    if args.command == "list":
        cmd_list(args)
    elif args.command == "publish":
        cmd_publish(args)
    elif args.command == "subscribe":
        cmd_subscribe(args)
    elif args.command == "http":
        cmd_http_only(args)
    elif args.command == "broker-start":
        cmd_broker_start(args)
    elif args.command == "broker-stop":
        cmd_broker_stop(args)

if __name__ == "__main__":
    main()
