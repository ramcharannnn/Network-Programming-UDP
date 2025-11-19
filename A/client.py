#Thread Based Partner A clint
import socket
import struct
import threading
import sys
import os
import random
import time

# ================= UAP CONSTANTS =================
MAGIC_KEY = 0xC461
VERSION_NUM = 1
HELLO_CMD = 0
DATA_CMD = 1
ALIVE_CMD = 2
GOODBYE_CMD = 3

CLIENT_TIMEOUT = 20  # seconds

# Client states
STATE_INITIAL = 0
STATE_HELLO_SENT = 1
STATE_DATA = 2
STATE_CLOSING = 3
STATE_CLOSED = 4


class Client:
    def __init__(self, server_addr):
        self.server_addr = server_addr
        self.state = STATE_INITIAL
        self.session_id = random.randint(1, 0xFFFFFFFF)
        self.seq = 0
        self.logical_clock = 0
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.timer = None

    # ---------------- Timer handling ----------------
    def start_timer(self):
        self.stop_timer()
        self.timer = threading.Timer(CLIENT_TIMEOUT, self.handle_timeout)
        self.timer.start()

    def stop_timer(self):
        if self.timer:
            self.timer.cancel()
            self.timer = None

#    def handle_timeout(self):
#        print("[TIMEOUT] Closing session.")
#        self.state = STATE_CLOSED
#        os._exit(0)

    def handle_timeout(self):
        if not hasattr(self, 'hello_attempts'):
            self.hello_attempts = 0  # initialize attempt counter

        if self.state == STATE_HELLO_SENT:
            self.hello_attempts += 1
            if self.hello_attempts <= 3:
                print(f"[ERROR] Could not find server (no HELLO ack). Attempt {self.hello_attempts}/3 – retrying HELLO...")
                self.send_msg(HELLO_CMD)  # resend HELLO
            else:
                print("[ERROR] Server not found after 3 attempts. Closing session.")
                self.state = STATE_CLOSED
                os._exit(1)

        elif self.state == STATE_DATA:
            print("[ERROR] No response from server (missed ALIVE). Closing session.")
            self.state = STATE_CLOSED
            os._exit(1)
        else:
            print("[TIMEOUT] Closing session.")
            self.state = STATE_CLOSED
            os._exit(1)


    # ---------------- Message packing ----------------
    def send_msg(self, cmd_type, payload=None):
        self.logical_clock += 1
        timestamp = int(time.time_ns())  # nanoseconds

        header = struct.pack(
            "!HBBIIQQ",
            MAGIC_KEY, VERSION_NUM, cmd_type,
            self.seq, self.session_id,
            self.logical_clock, timestamp
        )

        self.seq += 1
        packet = header + (payload if payload else b"")
        self.sock.sendto(packet, self.server_addr)
        self.start_timer()

        if cmd_type == HELLO_CMD:
            print(f" HELLO sent (session={hex(self.session_id)})")
        elif cmd_type == DATA_CMD:
            print(f" DATA sent (seq={self.seq-1})")
        elif cmd_type == GOODBYE_CMD:
            print("GOODBYE sent")
            self.state = STATE_CLOSED

    # ---------------- Client behavior ----------------
    def start_session(self):
        if self.state == STATE_INITIAL:
            self.state = STATE_HELLO_SENT
            self.send_msg(HELLO_CMD)

    def process_response(self, cmd, session_id):
        if self.state == STATE_CLOSED:
            return
        if self.state == STATE_HELLO_SENT and cmd == HELLO_CMD:
            self.state = STATE_DATA
            print(f" HELLO ack from server (session={hex(session_id)})")
        elif self.state in (STATE_DATA, STATE_CLOSING) and cmd == ALIVE_CMD:
            print(" ALIVE from server")
        elif cmd == GOODBYE_CMD:
            print(" GOODBYE from server -> closing")
            self.state = STATE_CLOSED
        else:
            print(f" Unexpected response (state={self.state}, cmd={cmd})")

    def run_receiver(self):
        while self.state != STATE_CLOSED:
            try:
                data, _ = self.sock.recvfrom(4096)
            except OSError:
                break
            if len(data) < 28:
                continue
            magic, version, cmd, seq, session_id, lclock, ts = struct.unpack("!HBBIIQQ", data[:28])
            if magic == MAGIC_KEY and version == VERSION_NUM:
                self.process_response(cmd, session_id)
                self.stop_timer()

    def run(self, data_file=None):
        self.start_session()
        threading.Thread(target=self.run_receiver, daemon=True).start()

        if data_file:
            # Read messages from file and send automatically
            with open(data_file, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        self.send_msg(DATA_CMD, line.encode())
            # After sending file data, send goodbye
            self.send_msg(GOODBYE_CMD)
        else:
            # Manual input mode
            while self.state not in (STATE_CLOSING, STATE_CLOSED):
                user_input = input("Enter message (q/eof to quit): ").strip()
                if self.state == STATE_DATA:
                    if user_input in ("q", "eof"):
                        self.send_msg(GOODBYE_CMD)
                        break
                    else:
                        self.send_msg(DATA_CMD, user_input.encode())


def main():
    if len(sys.argv) < 3:
        print("Usage: python3 client.py <hostname> <port> [datafile]")
        sys.exit(1)

    host = sys.argv[1]
    port = int(sys.argv[2])
    data_file = sys.argv[3] if len(sys.argv) > 3 else None
    client = Client((host, port))
    client.run(data_file)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        os._exit(0)