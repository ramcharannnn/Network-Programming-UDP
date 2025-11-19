import asyncio
import struct
import random
import time
import sys

# ================= UAP CONSTANTS =================
MAGIC_NUMBER = 0xC461
VERSION = 1
COMMANDS = {"HELLO": 0, "DATA": 1, "ALIVE": 2, "GOODBYE": 3}
CLIENT_TIMEOUT = 20  # seconds for user inactivity

# ---------------- Packet Helper ----------------
def create_packet(session_id, command, seq, payload=None):
    # 12-byte header: H=2, B=1+1, I=4+4
    header = struct.pack("!HBBII", MAGIC_NUMBER, VERSION, command, seq, session_id)
    return header + (payload if payload else b"")

# ---------------- Protocol ----------------
class UDPClientProtocol(asyncio.DatagramProtocol):
    def __init__(self):
        self.transport = None
        self.queue = asyncio.Queue()

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self.queue.put_nowait((data, addr))

    def error_received(self, exc):
        print("Error received:", exc)

    def connection_lost(self, exc):
        print("Connection closed.")

    async def receive(self):
        try:
            return await asyncio.wait_for(self.queue.get(), timeout=CLIENT_TIMEOUT)
        except asyncio.TimeoutError:
            raise

# ---------------- Client Behavior ----------------
async def udp_client(server_host, server_port, input_file=None):
    loop = asyncio.get_running_loop()
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: UDPClientProtocol(),
        local_addr=('0.0.0.0', 0),
        remote_addr=(server_host, server_port)
    )

    seq = 0
    session_id = random.randint(1, 0xFFFFFFFF)
    last_activity = time.time()

    # Prepare input lines if file provided
    if input_file:
        with open(input_file, "r", encoding="utf-8") as f:
            lines = [line.strip() for line in f if line.strip()]
    else:
        lines = []

    try:
        # Send HELLO with retry
        max_attempts = 3
        for attempt in range(max_attempts):
            print(f"Sending HELLO (attempt {attempt+1})")
            transport.sendto(create_packet(session_id, COMMANDS["HELLO"], seq))
            seq += 1
            try:
                data, _ = await asyncio.wait_for(protocol.receive(), timeout=5)
                magic, version, cmd, rseq, sid = struct.unpack("!HBBII", data[:12])
                if magic != MAGIC_NUMBER or version != VERSION:
                    print("Invalid HELLO response")
                    return
                print(f"HELLO ack from server (session={hex(sid)})")
                last_activity = time.time()
                session_id = sid
                break
            except asyncio.TimeoutError:
                if attempt == max_attempts - 1:
                    print(f"Server not found at {server_host}:{server_port} -> exiting")
                    return
                else:
                    print("No HELLO response, retrying...")



        # Send all lines from file if given
        for line in lines:
            packet = create_packet(session_id, COMMANDS["DATA"], seq, payload=line.encode())
            transport.sendto(packet)
            seq += 1
            await asyncio.sleep(0.1)

        # Send GOODBYE if file mode
        if input_file:
            transport.sendto(create_packet(session_id, COMMANDS["GOODBYE"], seq))
            return

        # Interactive input loop
        while True:
            if time.time() - last_activity > CLIENT_TIMEOUT:
                print("Client idle timeout  sending GOODBYE")
                transport.sendto(create_packet(session_id, COMMANDS["GOODBYE"], seq))
                break

            try:
                user_input = await asyncio.wait_for(
                    asyncio.to_thread(input, "> "),
                    timeout=CLIENT_TIMEOUT
                )
            except EOFError:
                print("⚠️ EOF received, exiting client.")
                break
            except asyncio.TimeoutError:
                print("No input  sending GOODBYE")
                transport.sendto(create_packet(session_id, COMMANDS["GOODBYE"], seq))
                break

            if user_input.lower() in ("q", "eof"):
                print("Sending GOODBYE")
                transport.sendto(create_packet(session_id, COMMANDS["GOODBYE"], seq))
                break

            print(f"Sending DATA (seq={seq})")
            packet = create_packet(session_id, COMMANDS["DATA"], seq, payload=user_input.encode())
            transport.sendto(packet)
            seq += 1

            try:
                data, _ = await protocol.receive()
                magic, version, cmd, rseq, sid = struct.unpack("!HBBII", data[:12])
                if cmd == COMMANDS["ALIVE"]:
                    print(f"ALIVE from server (seq={rseq})")
                    last_activity = time.time()
            except asyncio.TimeoutError:
                print("No ALIVE response  quitting")
                break

    finally:
        print("Closing client socket...")
        transport.close()

# ---------------- Main Entry ----------------
if __name__ == "__main__":
    if len(sys.argv) < 3 or len(sys.argv) > 4:
        print("Usage: python client.py <hostname> <port> [input_file]")
        sys.exit(1)

    server_host = sys.argv[1]
    server_port = int(sys.argv[2])
    input_file = sys.argv[3] if len(sys.argv) == 4 else None

    asyncio.run(udp_client(server_host, server_port, input_file))
