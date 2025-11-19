# Lab Assignment-3: UDP Application Protocol

### Authors:
- M. Kishore (112201035)  
- L. Ram Charan (112201045)

---

## Project Overview

This project implements a **custom UDP Application Protocol (UAP)** for communication between clients and a server.  

Two versions of the protocol are provided:

1. **Threading-based Implementation** (Folder A)  
2. **Asyncio-based Implementation** (Folder B)  

Both implementations provide:

- **HELLO handshake** to initiate a session  
- **DATA messages** for client-server communication  
- **ALIVE acknowledgements** for reliable delivery  
- **GOODBYE messages** to gracefully close a connection  
- **Duplicate packet detection** and handling  
- **Idle timeout** to automatically close inactive sessions  

The main difference is in concurrency handling:

| Folder | Concurrency Method |
|--------|------------------|
| Folder A | Threading |
| Folder B | Asyncio |

---

## File Structure

```
readme.md
Folder A/
    ├─ client.py
    └─ server.py
Folder B/
    ├─ client.py
    └─ server.py
```

- **Folder A**: Threading-based client/server  
- **Folder B**: Asyncio-based client/server  

---

## Protocol Details

- **Packet Structure (12 bytes header)**:  
  - `magic_number` (2 bytes)  
  - `version` (1 byte)  
  - `command` (1 byte) → HELLO, DATA, ALIVE, GOODBYE  
  - `sequence_number` (4 bytes)  
  - `session_id` (4 bytes)  

- **Sequence Handling**:
  - In-order packets are processed normally.  
  - Missed packets are logged and the sequence is updated.  
  - Duplicate or late packets are detected and ACKed.  

- **Session Management**:
  - Each client gets a **unique session ID**.  
  - Connections close automatically after **idle timeout** or upon sending GOODBYE.

---

## Execution Instructions

### 1. Server

**Linux/macOS/Windows:**

```bash
python3 server.py <port>
```

- `<port>` → any available UDP port (e.g., 1234)  
- Example:  

```bash
python3 server.py 1234
```

- The server listens on `0.0.0.0:<port>` and logs all connections, packets, and events.  

---

### 2. Client

**Linux/macOS/Windows:**

```bash
python3 client.py <server_host> <port>
```

- `<server_host>` → `localhost` or server IP  
- `<port>` → same as server port  
- Example:  

```bash
python3 client.py 127.0.0.1 1234
```

- Client performs HELLO handshake, sends DATA messages, receives ALIVE responses, and can send GOODBYE manually (`q` or `eof`) or automatically on timeout.  

---

### 3. Sample Workflow

1. Start server:

```
python3 server.py 1234
```

2. Start client:

```
python3 client.py 127.0.0.1 1234
```

3. Client types messages:

```
> Hello
> How are you?
> q
```

4. Server logs:

```
New connection 0x1a2b3c established
0x1a2b3c HELLO received → sending HELLO ack
0x1a2b3c [0] Hello
0x1a2b3c [1] How are you?
0x1a2b3c [2] GOODBYE received → closing connection
```

---

## Features

- **Reliable delivery over UDP** using sequence numbers and ALIVE responses  
- **Duplicate packet detection and re-ACKing**  
- **Missed packet detection**  
- **Idle timeout** for automatic cleanup  
- **Graceful shutdown** (SIGINT / Ctrl+C) on both Linux and Windows  

---

## Notes

- Ensure **the same port is used for server and client**.  
- The protocol uses **UDP**, so packet loss or out-of-order delivery may occur; sequence numbers handle this.  
- The Asyncio implementation is **cross-platform** and handles Linux signals and Windows Ctrl+C differently.  
- For assignment submission, include **both Folder A and Folder B**.

