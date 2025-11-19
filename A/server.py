#Non Thread Based partner A server

import asyncio
import struct
import random
import time
import sys
import signal
import os
import asyncudp
import io
sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8")

# ================= UAP CONSTANTS =================
MAGIC_NUMBER = 0xC461
VERSION = 1

HELLO = 0
DATA = 1
ALIVE = 2
GOODBYE = 3

SESSION_TIMEOUT = 20  # seconds idle before closing

# ---------------- Connection Class ----------------
class Connection:
    def __init__(self, conn_id, client_addr, transport):
        self.conn_id = conn_id
        self.client_addr = client_addr
        self.transport = transport
        self.expected_seq = 0
        self.idle_timer = None
        self.msg_queue = asyncio.Queue()
        self.process_task = asyncio.create_task(self.process_messages())

    async def start_idle_timer(self):
        if self.idle_timer:
            self.idle_timer.cancel()
        self.idle_timer = asyncio.create_task(self.check_idle())

    async def check_idle(self):
        await asyncio.sleep(SESSION_TIMEOUT)
        print(f"Connection {hex(self.conn_id)} timed out (idle)")
        await self.send_goodbye()
        await self.cleanup()

    async def process_messages(self):
        while True:
            try:
                data = await self.msg_queue.get()
                await self.handle_packet(data)
            except Exception as e:
                print(f"Error processing message: {e}")

    async def handle_packet(self, data):
        if len(data) < 28:
            return
        header, payload = data[:28], data[28:]
        magic, version, cmd, seq, conn_id, lclock, ts = struct.unpack("!HBBIIQQ", header)

        if magic != MAGIC_NUMBER or version != VERSION:
            print("Invalid packet dropped")
            return

        if cmd == HELLO:
            await self.handle_hello()
        elif cmd == DATA:
            await self.handle_data(seq, payload)
        elif cmd == GOODBYE:
            await self.handle_goodbye(seq)

        await self.start_idle_timer()

    async def handle_hello(self):
        print(f"{hex(self.conn_id)} HELLO received -> sending HELLO ack")
        await self.send_message(HELLO)

    async def handle_data(self, seq, payload):
        if seq == self.expected_seq:
            print(f"{hex(self.conn_id)} [{seq}] {payload.decode(errors='ignore')}")
            self.expected_seq += 1
            await self.send_message(ALIVE)
        elif seq > self.expected_seq:
            print(f"Missed packets up to {seq-1}, got {seq}")
            self.expected_seq = seq + 1
            print(f"{hex(self.conn_id)} [{seq}] {payload.decode(errors='ignore')}")
            await self.send_message(ALIVE)
        elif seq == self.expected_seq - 1:
            print(f"Duplicate packet {seq} -> re-ACK")
            await self.send_message(ALIVE)
        elif seq < self.expected_seq:
            print(f"Duplicate or late packet {seq} (expected {self.expected_seq}) -> re-ACK")
            await self.send_message(ALIVE)
        else:
            print(f"Out-of-order packet {seq} (expected {self.expected_seq}) -> closing")
            await self.send_goodbye()
            await self.cleanup()

    async def handle_goodbye(self, seq):
        print(f"{hex(self.conn_id)} [{seq}] GOODBYE from client")
        await self.send_goodbye()
        await self.cleanup()

    async def send_message(self, cmd, payload=b""):
        header = struct.pack(
            "!HBBIIQQ",
            MAGIC_NUMBER,
            VERSION,
            cmd,
            self.expected_seq,
            self.conn_id,
            0,                     # lclock
            int(time.time() * 1e6) # timestamp
        )
        self.transport.sendto(header + payload, self.client_addr)

    async def send_goodbye(self):
        await self.send_message(GOODBYE)

    async def cleanup(self):
        if self.conn_id in connections:
            del connections[self.conn_id]
        if self.idle_timer:
            self.idle_timer.cancel()
        print(f"Connection {hex(self.conn_id)} closed")

# ---------------- Server Logic ----------------
connections = {}

async def handle_incoming(server_socket, data, client_addr):
    if len(data) < 28:
        return
    header = data[:28]
    magic, version, cmd, seq, conn_id, lclock, ts = struct.unpack("!HBBIIQQ", header)

    if magic != MAGIC_NUMBER or version != VERSION:
        print("Invalid message")
        return

    if cmd == HELLO:
        conn_id = conn_id
        conn = Connection(conn_id, client_addr, server_socket)
        connections[conn_id] = conn
        print(f"New connection {hex(conn_id)} established")
        await conn.msg_queue.put(data)
    elif conn_id in connections:
        conn = connections[conn_id]
        await conn.msg_queue.put(data)
    else:
        print(f"Packet for unknown connection {hex(conn_id)}")

async def graceful_shutdown(sig=None, frame=None):
    print("Server shutting down...")
    for conn in list(connections.values()):
        await conn.send_goodbye()
        await conn.cleanup()
    os._exit(0)

async def run_server():
    if len(sys.argv) != 2:
        print("Usage: python3 server.py <port>")
        sys.exit(1)

    port = int(sys.argv[1])
    server = await asyncudp.create_socket(local_addr=("0.0.0.0", port))
    print(f"Server listening on 0.0.0.0:{port}")

    while True:
        data, addr = await server.recvfrom()
        asyncio.create_task(handle_incoming(server, data, addr))

if __name__ == "__main__":
    is_windows = sys.platform == "win32"

    async def start():
        try:
            await run_server()
        except asyncio.CancelledError:
            pass

    if is_windows:
        try:
            asyncio.run(start())
        except KeyboardInterrupt:
            print("\nCtrl+C pressed — shutting down gracefully...")
            asyncio.run(graceful_shutdown())
    else:
        loop = asyncio.get_event_loop()
        loop.add_signal_handler(signal.SIGINT, lambda: asyncio.create_task(graceful_shutdown()))
        try:
            loop.run_until_complete(start())
        finally:
            loop.close()