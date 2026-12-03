"""快速 OTA publish —— 不重启 broker, 直接连"""
import paho.mqtt.client as mqtt
import json, time, uuid

CID = f"cloud-ota-quick-{uuid.uuid4().hex[:8]}"

def on_connect(*args, **kw):
    c = args[0]
    rc = args[3] if len(args) > 3 else None
    print(f"[quick] CONNECT rc={rc}")
    m = json.load(open("ota-packages/manifest-v1.0.0.json", encoding="utf-8"))
    payload = m["mqtt_payload"]
    c.subscribe("cart/cart-0000001/ota/status", qos=1)
    c.publish("cart/cart-0000001/ota/app/version", json.dumps(payload), qos=1)
    ver = payload.get("target_version", "?")
    tid = payload.get("ota_task_id", "?")
    print(f"[quick] ✅ PUBLISHED OTA v{ver} task={tid}")

def on_message(c, u, msg):
    try:
        d = json.loads(msg.payload.decode("utf-8"))
        tid = d.get("ota_task_id", "?")
        v = d.get("target_version", "?")
        s = d.get("stage", "?")
        p = d.get("progress_pct", "?")
        r = d.get("result", "")
        print(f"[OTA] [{tid}] v{v} → {s} {p}%  result={r}")
    except Exception:
        print(f"[quick] raw: {msg.topic} {msg.payload[:100]}")

def on_disconnect(*args, **kw):
    rc = args[3] if len(args) > 3 else args[2] if len(args) > 2 else "?"
    print(f"[quick] DISCONNECT rc={rc}")

try:
    APIv2 = mqtt.CallbackAPIVersion.VERSION2
except AttributeError:
    APIv2 = None
kw = {"client_id": CID}
if APIv2:
    kw["callback_api_version"] = APIv2
c = mqtt.Client(**kw)
c.on_connect = on_connect
c.on_message = on_message
c.on_disconnect = on_disconnect
c.connect("192.168.0.80", 1884, keepalive=60)
c.loop_start()
print("[quick] 等 OTA 上报中... (60s)")
time.sleep(60)
c.loop_stop()
