"""
轻量级 MQTT Broker (MQTT 3.1.1 + 5.0)
========================================
纯 Python 实现，无外部依赖。
用于本地 OTA 测试环境。

支持: CONNECT / SUBSCRIBE / PUBLISH / PING / DISCONNECT / KEEPALIVE
不支持: TLS / 鉴权 / QoS2 / 遗嘱消息 / Retain

启动: python mqtt_broker.py [--host 0.0.0.0 --port 1883]
"""

import argparse
import ipaddress
import logging
import socket
import struct
import threading
import time
from collections import defaultdict
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("MQTT-Broker")

# ============================================================================
# MQTT Packet Constants
# ============================================================================

# Packet Types (high nibble)
PKT_CONNECT     = 0x10
PKT_CONNACK     = 0x20
PKT_PUBLISH     = 0x30
PKT_PUBACK      = 0x40
PKT_SUBSCRIBE   = 0x80
PKT_SUBACK      = 0x90
PKT_UNSUBSCRIBE = 0xA0
PKT_UNSUBACK    = 0xB0
PKT_PINGREQ     = 0xC0
PKT_PINGRESP    = 0xD0
PKT_DISCONNECT  = 0xE0

# Connect Reason Codes
CONNACK_ACCEPTED                   = 0x00
CONNACK_UNSPECIFIED_ERROR          = 0x80
CONNACK_PROTOCOL_VERSION           = 0x84
CONNACK_CLIENT_ID_NOT_VALID        = 0x85
CONNACK_BAD_USERNAME_PASSWORD      = 0x86
CONNACK_NOT_AUTHORIZED             = 0x87

# Publish Reason Codes
PUBACK_SUCCESS                     = 0x00

# Suback Reason Codes
SUBACK_QOS_0                       = 0x00
SUBACK_QOS_1                       = 0x01
SUBACK_QOS_2                       = 0x02
SUBACK_FAILURE                     = 0x80


# ============================================================================
# MQTT 编解码工具
# ============================================================================

def decode_remaining_length(sock: socket.socket) -> int:
    """解码 MQTT 可变长剩余长度"""
    multiplier = 1
    value = 0
    for _ in range(4):
        byte = sock.recv(1)
        if not byte:
            raise ConnectionError("Client disconnected during header")
        b = byte[0]
        value += (b & 0x7F) * multiplier
        if (b & 0x80) == 0:
            return value
        multiplier *= 128
    raise ValueError("Invalid remaining length")


def encode_remaining_length(length: int) -> bytes:
    """编码 MQTT 可变长剩余长度"""
    result = bytearray()
    while length > 0:
        byte = length % 128
        length //= 128
        if length > 0:
            byte |= 0x80
        result.append(byte)
    return bytes(result) if result else b'\x00'


def decode_utf8_string(data: bytes, offset: int) -> tuple[str, int]:
    """解码 MQTT UTF-8 字符串"""
    str_len = struct.unpack_from('!H', data, offset)[0]
    offset += 2
    value = data[offset:offset + str_len].decode('utf-8')
    return value, offset + str_len


def encode_utf8_string(s: str) -> bytes:
    """编码 MQTT UTF-8 字符串"""
    encoded = s.encode('utf-8')
    return struct.pack('!H', len(encoded)) + encoded


def decode_props(data: bytes, offset: int) -> tuple[dict, int]:
    """解码 MQTT 5.0 Properties (简化版 - 跳过)"""
    if offset >= len(data):
        return {}, offset
    props_len = data[offset]
    offset += 1
    props_end = offset + props_len
    props = {}
    while offset < props_end:
        prop_id = data[offset]
        offset += 1
        # 根据类型跳过
        if prop_id in (0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C):
            # UTF-8 字符串
            _, offset = decode_utf8_string(data, offset)
        elif prop_id in (0x11, 0x12, 0x13, 0x21, 0x22, 0x23, 0x24, 0x25):
            # 2字节整数
            offset += 2
        elif prop_id in (0x0F, 0x10, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C):
            # 4字节整数
            offset += 4
        elif prop_id == 0x00:
            # Payload Format Indicator - 1 byte
            offset += 1
        else:
            # 跳过未知属性
            break
    return props, offset


# ============================================================================
# 主题匹配 (支持 MQTT 通配符 + 和 #)
# ============================================================================

def topic_matches(pattern: str, topic: str) -> bool:
    """
    判断订阅模式是否匹配发布主题。
    - + 匹配任意单级
    - # 匹配剩余所有 (必须在末尾)
    """
    if pattern == topic:
        return True
    
    pattern_parts = pattern.split('/')
    topic_parts = topic.split('/')
    
    for i, p in enumerate(pattern_parts):
        if p == '#':
            return i == len(pattern_parts) - 1  # # 必须在末尾
        if p == '+':
            if i >= len(topic_parts):
                return False
            continue
        if i >= len(topic_parts):
            return False
        if p != topic_parts[i]:
            return False
    
    return len(pattern_parts) == len(topic_parts)


# ============================================================================
# Client Session
# ============================================================================

class ClientSession:
    def __init__(self, sock: socket.socket, addr):
        self.sock = sock
        self.addr = addr
        self.client_id = None
        self.protocol_version = 4  # 4 = MQTT 3.1.1, 5 = MQTT 5.0
        self.keepalive = 60
        self.connected_at = time.time()
        self.last_activity = time.time()
        self.subscriptions: dict[str, int] = {}  # topic_filter → subscribed QoS
    
    def send(self, data: bytes):
        """发送原始数据"""
        try:
            self.sock.sendall(data)
        except Exception as e:
            log.debug(f"[{self.client_id}] send error: {e}")


# ============================================================================
# Broker Core
# ============================================================================

class MqttBroker:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.clients: dict[str, ClientSession] = {}
        self.lock = threading.Lock()
        self.server_sock = None
        self._running = False
        self._next_packet_ids: dict[str, int] = {}  # 每个 client 的递增 packet_id
    
    def start(self):
        """启动 Broker"""
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.bind((self.host, self.port))
        self.server_sock.listen(64)
        self.server_sock.settimeout(1.0)  # 允许优雅退出
        
        self._running = True
        log.info(f"MQTT Broker started on {self.host}:{self.port}")
        log.info(f"Supported: MQTT 3.1.1 & 5.0, Basic Pub/Sub")
        log.info(f"Accepting connections...")
        
        # 保活检查线程
        threading.Thread(target=self._keepalive_check, daemon=True).start()
        
        while self._running:
            try:
                client_sock, client_addr = self.server_sock.accept()
                client_sock.settimeout(None)  # 阻塞模式
                log.info(f"New connection from {client_addr}")
                t = threading.Thread(
                    target=self._handle_client,
                    args=(client_sock, client_addr),
                    daemon=True,
                )
                t.start()
            except socket.timeout:
                continue
            except OSError:
                if self._running:
                    raise
        
        self.server_sock.close()
        log.info("MQTT Broker stopped")
    
    def stop(self):
        self._running = False
        # 断开所有客户端
        with self.lock:
            for cid, session in list(self.clients.items()):
                try:
                    session.sock.close()
                except Exception:
                    pass
        if self.server_sock:
            self.server_sock.close()
    
    def _keepalive_check(self):
        while self._running:
            time.sleep(5)
            now = time.time()
            with self.lock:
                for cid, session in list(self.clients.items()):
                    if session.keepalive > 0:
                        timeout = session.keepalive * 1.5
                        idle = now - session.last_activity
                        if idle > timeout:
                            log.warning(f"[{cid}] KICKED by keepalive! "
                                        f"idle={idle:.1f}s > timeout={timeout:.1f}s "
                                        f"keepalive={session.keepalive}")
                            try:
                                session.sock.close()
                            except Exception:
                                pass
                            self.clients.pop(cid, None)
                        else:
                            log.info(f"[{cid}] keepalive OK: idle={idle:.1f}s / timeout={timeout:.1f}s "
                                    f"keepalive={session.keepalive}")  # ← debug → info
    def _handle_client(self, sock: socket.socket, addr):
        """处理单个客户端连接"""
        session = ClientSession(sock, addr)
        client_id = None
        disconnect_reason = "unknown"
        
        try:
            while self._running:
                # ★ 关键修复: 不再用 recv timeout 主动 break!
                # QoS 0 publish broker 不发 ack → Bridge publish 后 broker 不会回任何字节
                # 之前 keepalive*0.75=45s 内没 recv 到新字节就断开 Bridge → 实际 Bridge 在正常工作
                # 统一交给 _keepalive_check (keepalive*1.5=90s) 判断是否真正超时
                sock.settimeout(5.0)  # 短 timeout 只用于优雅退出检查 self._running
                try:
                    header_byte = sock.recv(1)
                except socket.timeout:
                    continue   # ← 不 break! 继续循环, 让 _keepalive_check 判断
                except ConnectionError as e:
                    disconnect_reason = f"ConnectionError: {e}"
                    break
                
                if not header_byte:
                    disconnect_reason = "peer closed TCP (recv 0)"
                    break
                
                hb = header_byte[0]
                packet_type = hb & 0xF0
                flags = hb & 0x0F
                pkt_names = {
                    0x10: "CONNECT", 0x20: "CONNACK", 0x30: "PUBLISH",
                    0x40: "PUBACK", 0x50: "PUBREC", 0x60: "PUBREL",
                    0x70: "PUBCOMP", 0x80: "SUBSCRIBE", 0x90: "SUBACK",
                    0xA0: "UNSUBSCRIBE", 0xB0: "UNSUBACK", 0xC0: "PINGREQ",
                    0xD0: "PINGRESP", 0xE0: "DISCONNECT", 0xF0: "AUTH",
                }
                pkt_name = pkt_names.get(packet_type, f"UNKNOWN(0x{packet_type:02x})")
                is_bridge = addr[0].startswith("192.168.0.194") or addr[0] != "127.0.0.1"
                
                try:
                    remaining_len = decode_remaining_length(sock)
                except Exception as e:
                    disconnect_reason = f"decode remaining length: {e}"
                    break
                
                # ★ 修复: 读 payload 前放大多个 timeout!
                # 之前 sock.settimeout(5.0) 继承给 payload recv → 大 payload 或 TCP 分多段时 5s 不够
                # → recv 只拿到部分字节就 incomplete payload 断开
                sock.settimeout(60.0)
                try:
                    payload = sock.recv(remaining_len) if remaining_len > 0 else b''
                except socket.timeout:
                    disconnect_reason = f"payload recv timeout after header (remaining={remaining_len})"
                    break

                if remaining_len > 0 and (not payload or len(payload) < remaining_len):
                    disconnect_reason = f"incomplete payload {len(payload or b'')}/{remaining_len}"
                    break
                
                if is_bridge and (hb & 0xF0) == 0x10:
                    log.info(f"[{addr}] CONNECT raw hex: {(bytes([hb]) + encode_remaining_length(remaining_len) + payload).hex()}")
                    log.info(f"[{addr}] CONNECT raw text: {(bytes([hb]) + encode_remaining_length(remaining_len) + payload)!r}")
                
                session.last_activity = time.time()
                
                if packet_type == PKT_CONNECT:
                    client_id = self._handle_connect(session, payload)
                    if client_id is None:
                        disconnect_reason = "CONNECT rejected"
                        break
                
                elif packet_type == PKT_SUBSCRIBE:
                    self._handle_subscribe(session, flags, payload)
                
                elif packet_type == PKT_UNSUBSCRIBE:
                    self._handle_unsubscribe(session, payload)
                
                elif packet_type == PKT_PUBLISH:
                    self._handle_publish(session, flags, payload)
                
                elif packet_type == PKT_PINGREQ:
                    log.debug(f"[{session.client_id}] PINGREQ")
                    session.send(bytes([PKT_PINGRESP, 0x00]))
                
                elif packet_type == PKT_DISCONNECT:
                    disconnect_reason = "peer sent DISCONNECT"
                    log.info(f"[{session.client_id}] DISCONNECT")
                    break
                
                elif packet_type == PKT_PUBACK:
                    pass
                
                else:
                    log.warning(f"[{session.client_id}] Unknown packet: 0x{packet_type:02x}")
        
        except ConnectionError as e:
            disconnect_reason = f"ConnectionError: {e}"
        except BrokenPipeError as e:
            disconnect_reason = f"BrokenPipeError: {e}"
        except OSError as e:
            disconnect_reason = f"OSError: {e}"
        except Exception as e:
            disconnect_reason = f"Exception: {type(e).__name__}: {e}"
        finally:
            cid_str = session.client_id or addr
            log.info(f"[{cid_str}] Disconnected  ← {disconnect_reason}")
            try:
                sock.close()
            except Exception:
                pass
            if client_id:
                with self.lock:
                    self.clients.pop(client_id, None)
    
    def _handle_connect(self, session: ClientSession, payload: bytes) -> str | None:
        """处理 CONNECT"""
        offset = 0
        proto_name, offset = decode_utf8_string(payload, offset)
        proto_level = payload[offset]; offset += 1
        connect_flags = payload[offset]; offset += 1
        keepalive = struct.unpack_from('!H', payload, offset)[0]; offset += 2
        
        clean_session = bool(connect_flags & 0x02)
        has_username = bool(connect_flags & 0x80)
        has_password = bool(connect_flags & 0x40)
        
        # 读取 MQTT 5.0 properties
        client_props = {}
        if proto_level == 5:
            client_props, offset = decode_props(payload, offset)
        
        # --------------------------------------------------------
        # --- 关键修复: username + password ---
        # 必须在 client_id 之前读取, 否则 offset 全部错位!
        username = None
        password = None
        if has_username:
            username, offset = decode_utf8_string(payload, offset)
        if has_password:
            password, offset = decode_utf8_string(payload, offset)

        client_id, offset = decode_utf8_string(payload, offset)

        log.info(f"CONNECT: client_id={client_id}, proto={proto_level}, keepalive={keepalive}s"
                f" auth={'yes' if username else 'no'}")
    # --------------------------------------------------------
        
        session.client_id = client_id
        session.protocol_version = proto_level
        session.keepalive = keepalive
        
        # 拒绝重复 client_id - 踢掉旧连接
        with self.lock:
            if client_id in self.clients:
                log.warning(f"[{client_id}] Kicking old connection")
                try:
                    self.clients[client_id].sock.close()
                except Exception:
                    pass
            self.clients[client_id] = session
        
        # 构建 CONNACK
        # 第1字节: 0x20 (CONNACK)
        # 剩余长度: 2 (reason_code + flags) 或 3+ (含 properties)
        connack_flags = 0x00  # Clean session
        reason_code = CONNACK_ACCEPTED
        
        response = bytearray()
        response.append(PKT_CONNACK)
        
        if proto_level == 5:
            # MQTT 5.0 CONNACK: flags + reason_code + properties
            props = bytearray()
            props_len = len(props)
            # 简化版: 无 properties
            var_header = bytearray()
            var_header.append(connack_flags)
            var_header.append(reason_code)
            var_header.append(props_len)
            response.extend(encode_remaining_length(len(var_header)))
            response.extend(var_header)
        else:
            # MQTT 3.1.1: flags + reason_code
            var_header = bytearray()
            var_header.append(connack_flags)
            var_header.append(reason_code)
            response.extend(encode_remaining_length(len(var_header)))
            response.extend(var_header)
        
        session.send(bytes(response))
        log.info(f"[{client_id}] CONNACK sent (accepted)")
        return client_id
    
    def _handle_subscribe(self, session: ClientSession, flags: int, payload: bytes):
        """处理 SUBSCRIBE"""
        offset = 0
        packet_id = struct.unpack_from('!H', payload, offset)[0]; offset += 2
        
        # MQTT 5.0 properties
        if session.protocol_version == 5:
            _, offset = decode_props(payload, offset)
        
        reason_codes = []
        while offset < len(payload):
            topic_filter, offset = decode_utf8_string(payload, offset)
            requested_qos = payload[offset]; offset += 1
            
            # No Local / Retain As Published / Retain Handling 跳过 (MQTT 5.0)
            if session.protocol_version == 5:
                # 可能有附加属性 - 跳过到下一个 topic
                pass
            
            log.info(f"[{session.client_id}] SUB: {topic_filter} (qos={requested_qos})")
            session.subscriptions[topic_filter] = min(requested_qos, 1)
            reason_codes.append(min(requested_qos, 1))  # 只支持 QoS 0/1
        
        # 构建 SUBACK
        response = bytearray()
        response.append(PKT_SUBACK)
        
        var_header = bytearray()
        var_header.extend(struct.pack('!H', packet_id))
        
        if session.protocol_version == 5:
            # properties (空)
            var_header.append(0x00)
        
        var_header.extend(reason_codes)
        response.extend(encode_remaining_length(len(var_header)))
        response.extend(var_header)
        
        session.send(bytes(response))
    
    def _handle_unsubscribe(self, session: ClientSession, payload: bytes):
        """处理 UNSUBSCRIBE"""
        offset = 0
        packet_id = struct.unpack_from('!H', payload, offset)[0]; offset += 2
        
        if session.protocol_version == 5:
            _, offset = decode_props(payload, offset)
        
        while offset < len(payload):
            topic_filter, offset = decode_utf8_string(payload, offset)
            session.subscriptions.pop(topic_filter, None)
            log.info(f"[{session.client_id}] UNSUB: {topic_filter}")
        
        # SUBACK
        response = bytearray()
        response.append(0xB0)  # UNSUBACK
        
        var_header = bytearray()
        var_header.extend(struct.pack('!H', packet_id))
        
        if session.protocol_version == 5:
            var_header.append(0x00)  # no props
            var_header.extend([0x00] * max(0, len(session.subscriptions)))  # success codes
            # 简化: 发送成功码
            # 实际上我们没追踪数量，这里简化处理
        
        response.extend(encode_remaining_length(max(2, len(var_header))))
        response.extend(var_header)
        
        session.send(bytes(response))
    
    def _handle_publish(self, sender: ClientSession, flags: int, payload: bytes):
        """处理 PUBLISH 并路由消息"""
        offset = 0
        dup = bool(flags & 0x08)
        qos = (flags >> 1) & 0x03
        retain = bool(flags & 0x01)
        
        # Topic name
        topic_name, offset = decode_utf8_string(payload, offset)
        
        # Packet ID (QoS 1/2)
        packet_id = None
        if qos > 0:
            packet_id = struct.unpack_from('!H', payload, offset)[0]; offset += 2
        
        # MQTT 5.0 properties
        if sender.protocol_version == 5:
            _, offset = decode_props(payload, offset)
        
        # Payload
        msg_payload = payload[offset:]
        
        log.info(f"[{sender.client_id}] PUB → '{topic_name}' ({len(msg_payload)} bytes, qos={qos})")
        
        # 发送 PUBACK (QoS 1)
        if qos == 1 and packet_id is not None:
            puback = bytearray()
            puback.append(PKT_PUBACK)
            var_hdr = bytearray()
            var_hdr.extend(struct.pack('!H', packet_id))
            if sender.protocol_version == 5:
                var_hdr.append(PUBACK_SUCCESS)  # reason code
                var_hdr.append(0x00)  # no properties
            puback.extend(encode_remaining_length(len(var_hdr)))
            puback.extend(var_hdr)
            sender.send(bytes(puback))
        
        # 路由消息到所有订阅者
        self._route_message(sender, topic_name, qos, msg_payload)
    
    def _route_message(self, sender: ClientSession, topic: str, qos: int, payload: bytes):
        """将发布消息路由到匹配的订阅者"""
        with self.lock:
            targets = list(self.clients.values())
        
        # ★ TRACE: 打印路由目标列表
        log.info(f"[TRACE] route '{topic}' qos={qos} → 遍历 {len(targets)} 个 client:")
        for c in targets:
            subs = list(c.subscriptions.keys()) if hasattr(c, 'subscriptions') else []
            log.info(f"  [TRACE]   client_id={c.client_id} subs={subs} (sender={sender.client_id})")
        
        for subscriber in targets:
            if subscriber is sender:
                log.info(f"  [TRACE] skip sender {sender.client_id}")
                continue
            
            # 找到订阅者对这个 topic 实际使用的 QoS (取所有匹配订阅中最大的)
            sub_qos = self._find_subscriber_qos(subscriber, topic)
            # ★ TRACE: 每个 subscriber 都打印
            log.info(f"  [TRACE] subscriber={subscriber.client_id} sub_qos={sub_qos} (qos={qos})")
            if sub_qos < 0:
                log.info(f"  [TRACE]   → SKIP (no subscription match)")
                continue
            
            # MQTT 规范: deliver QoS = min(publisher_qos, subscriber_qos)
            qos_to_use = min(qos, sub_qos)
            
            # 构建 PUBLISH 包
            response = bytearray()
            response.append(PKT_PUBLISH | (qos_to_use << 1))
            
            var_part = encode_utf8_string(topic)
            
            if qos_to_use > 0:
                packet_id = self._alloc_packet_id(subscriber)
                var_part += struct.pack('!H', packet_id)
            
            # MQTT 5.0 properties (空)
            if subscriber.protocol_version == 5:
                var_part += b'\x00'  # properties length = 0
            
            response.extend(encode_remaining_length(len(var_part) + len(payload)))
            response.extend(var_part)
            response.extend(payload)
            
            try:
                subscriber.send(bytes(response))
                subscriber.last_activity = time.time()  # ★ 发送成功也算 activity
                log.info(f"  [TRACE] ✅ DELIVERED → [{subscriber.client_id}] (QoS={qos_to_use}, {len(response)}B)")
            except Exception as e:
                log.info(f"  [TRACE] ❌ FAIL → [{subscriber.client_id}]: {e}")
    
    def _find_subscriber_qos(self, subscriber: ClientSession, topic: str) -> int:
        """返回订阅者对 topic 的订阅 QoS, 没匹配返回 -1"""
        best = -1
        for sub_topic, sq in subscriber.subscriptions.items():
            if topic_matches(sub_topic, topic):
                best = max(best, sq)
        return best
    
    def _alloc_packet_id(self, subscriber: ClientSession) -> int:
        """为 subscriber 分配一个递增的 packet_id (1-65535 循环)"""
        cid = subscriber.client_id or str(id(subscriber))
        n = self._next_packet_ids.get(cid, 0) + 1
        if n > 65535:
            n = 1
        self._next_packet_ids[cid] = n
        return n
    
    @staticmethod
    def _any_subscription_matches(subscriber: ClientSession, topic: str) -> bool:
        """检查订阅者是否有匹配的订阅模式"""
        for pattern in subscriber.subscriptions:
            if topic_matches(pattern, topic):
                return True
        return False


# ============================================================================
# Main
# ============================================================================

def is_valid_host(host: str) -> bool:
    """检查监听地址是否有效"""
    try:
        if host == '0.0.0.0' or host == '::':
            return True
        ipaddress.ip_address(host)
        return True
    except ValueError:
        return False


def main():
    parser = argparse.ArgumentParser(
        description="Lightweight MQTT Broker (MQTT 3.1.1 + 5.0)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python mqtt_broker.py                           # 本地监听
  python mqtt_broker.py --host 0.0.0.0 --port 1883  # 允许远程连接
  python mqtt_broker.py --port 1884               # 自定义端口
        """
    )
    parser.add_argument("--host", default="127.0.0.1", help="监听地址 (默认 127.0.0.1)")
    parser.add_argument("--port", type=int, default=1883, help="监听端口 (默认 1883)")
    parser.add_argument("--verbose", "-v", action="store_true", help="详细日志")
    
    args = parser.parse_args()
    
    if not is_valid_host(args.host):
        log.error(f"Invalid host: {args.host}")
        return 1
    
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    print(r"""
╔═══════════════════════════════════════════════╗
║   Lightweight MQTT Broker                    ║
║   MQTT 3.1.1 + 5.0 · Pure Python · No Deps  ║
╚═══════════════════════════════════════════════╝
""")
    
    broker = MqttBroker(args.host, args.port)
    
    # 优雅退出
    try:
        broker.start()
    except KeyboardInterrupt:
        log.info("Shutting down (Ctrl+C)...")
        broker.stop()
    except OSError as e:
        log.error(f"Failed to start: {e}")
        return 1
    
    return 0


if __name__ == "__main__":
    exit(main())
