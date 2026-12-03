"""快速 MQTT 嗅探器 —— 订阅所有 topic, 实时打印谁在发什么"""
import paho.mqtt.client as mqtt
import sys, time, json

BROKER = sys.argv[1] if len(sys.argv) > 1 else "192.168.0.80"
PORT   = int(sys.argv[2]) if len(sys.argv) > 2 else 1884
CID    = sys.argv[3] if len(sys.argv) > 3 else f"snoop-{int(time.time())}"

def on_connect(*args, **kwargs):
    c = args[0]
    # VERSION1: (c, u, flags, rc)   VERSION2: (c, u, flags, reason_code, properties)
    rc = args[3] if len(args) > 3 else None
    print(f"[snoop] CONNECT rc={rc}")
    c.subscribe("#", qos=0)
    print(f"[snoop] SUB #  —— 监听所有 topic")

def on_subscribe(*args, **kwargs):
    mid = args[2] if len(args) > 2 else "?"
    granted = args[3] if len(args) > 3 else "?"
    print(f"[snoop] SUBACK mid={mid} granted={granted}")

def on_message(c, u, msg):
    payload = msg.payload.decode("utf-8", errors="replace")
    try:
        payload = json.dumps(json.loads(payload), ensure_ascii=False)[:200]
    except Exception:
        payload = payload[:200]
    print(f"[{time.strftime('%H:%M:%S')}] [snoop] {msg.topic} ({len(msg.payload)}B) → {payload}")

def on_disconnect(*args, **kwargs):
    rc = args[3] if len(args) > 3 else args[2] if len(args) > 2 else "?"
    print(f"[snoop] DISCONNECT rc={rc}")

# 自动选择兼容的 callback_api_version
try:
    APIv2 = mqtt.CallbackAPIVersion.VERSION2
except AttributeError:
    APIv2 = None

client_kwargs = dict(client_id=CID)
if APIv2 is not None:
    client_kwargs["callback_api_version"] = APIv2
client = mqtt.Client(**client_kwargs)

client.on_connect = on_connect
client.on_subscribe = on_subscribe
client.on_message = on_message
client.on_disconnect = on_disconnect

print(f"[snoop] Connecting {BROKER}:{PORT} ...")
client.connect(BROKER, PORT, keepalive=30)
client.loop_start()

print("[snoop] Ctrl+C 退出\n")
try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    print("\n[snoop] bye")
    client.loop_stop()
