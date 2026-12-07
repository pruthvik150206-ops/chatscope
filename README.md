# ChatScope

A multi-client chat room over TCP sockets, with a live network inspector that shows what happens underneath.

![ChatScope after the scripted demo](docs/screenshot.png)

A real server (`ServerSocket`, one thread per client, a shared queue and a single broadcaster thread) runs inside a JavaFX window with four clients, A to D. Every packet is animated on its way from client to server to client and recorded in a packet log. You can slow the network down, drop packets, and step through each hop to see what TCP-style retransmission, message ordering and a crashed client look like.

## Features

- Four chat clients talking to one server over loopback TCP.
- A small text protocol, one line per packet: `TYPE|SENDER|LENGTH|PAYLOAD`, with HELLO, WELCOME, JOIN, MSG, DM (private message), ACK, PING and LEAVE.
- Delivery ticks: one tick when the server has a message, a count such as `1/3` while receipts arrive, two ticks when every receiver has it.
- Network view of the server's handler threads, its queue and the broadcaster, including the steps inside the server.
- Packet log (copy as CSV), sequence diagram and packet inspector.
- Controls for latency (80–2000 ms), packet loss (10–70 %) with retransmission, pause, step-by-step mode, and an optional TCP handshake overlay.
- Private messages: pick a client in a chat window's **To** menu to send a `DM` that the server relays to that client only.
- Crash button to drop a client without LEAVE, and a scripted demo (including a private message from A to C).
- Follows the system light or dark theme on JavaFX 22+.

## Requirements

- Java 17 or later
- JavaFX SDK 17 or later (tested with OpenJDK 25 and JavaFX SDK 25.0.1)

## Run

Download the JavaFX SDK for your platform from [openjfx.io](https://openjfx.io) and unpack it, then from this folder:

```sh
javac -d build --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls Core.java ui/ChatSimulator.java
java  -cp build --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls ChatSimulator
```

The window starts the server on a free port and shows it in the title bar. Press **Connect** in any chat window, or **Run demo** to watch all four clients connect and chat.

On macOS you can also double-click `run.command` in Finder. It finds the JavaFX SDK in `~/javafx`, or in `$JAVAFX_HOME` if that is set, compiles the two files and starts the program.

## Two-page version

`ui/ChatScopeTwoPage.java` is the same program split into two pages, with tabs at the top:

- **Chat room**: only the four chat windows.
- **Network**: the server diagram, the controls, the packet log and sequence diagram, and the packet inspector.

The simulation keeps running when you switch pages. Double-click `run2.command`, or:

```sh
javac -d build --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls Core.java ui/ChatScopeTwoPage.java
java  -cp build --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls ChatScopeTwoPage
```

| Chat room | Network |
|---|---|
| ![Chat room page](docs/page_chat.png) | ![Network page](docs/page_network.png) |

## Real chat room (several computers)

`ui/ChatRoom.java` is a real chat room for people on different computers. It uses the same server, client and protocol as the simulator, but sends packets straight over the network, with no simulated delay, loss or animation.

1. On one computer, double-click `chat.command`, type your name and press **Start hosting**. The window shows the address others need, for example `192.168.1.5 : 5000`.
2. On the other computers, run `chat.command`, type a name and the host's address, and press **Join**.

To see the real packets on the host, double-click `tcpdump.command` (macOS, asks for your password). It shows every TCP packet on port 5000: the SYN / SYN-ACK / ACK handshake when someone joins, each protocol line such as `MSG|Ravi|20|1:Hi from Ravi`, and the FIN when someone leaves. Lines marked `[wifi]` come from other computers, and `[this mac]` from the host's own window.

Everyone in the room sees every message, who joins and who leaves, and ✓ / ✓✓ receipts. To send a **private message** to one person, pick them in the **To** menu next to the message box, or click their name in the member list. Private messages have a purple dashed border, and only that person receives them. Names must be unique in a room. **Close room** on the host ends the room for everyone.

The computers must be able to reach each other:

- **Same Wi-Fi or phone hotspot.** Some college and office Wi-Fi networks block connections between devices. A phone hotspot avoids that.
- **Different places.** Use a VPN such as [Tailscale](https://tailscale.com), and join with the host's Tailscale address. Or forward port 5000 on the host's router to the host computer.
- The first time you host, macOS may ask whether Java may accept incoming connections. Choose **Allow**.

```sh
javac -d build --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls Core.java ui/ChatRoom.java
java  -cp build --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls ChatRoom
```

| Start | Host | Someone who joined |
|---|---|---|
| ![Start page](docs/room_start.png) | ![Host's window](docs/room_host.png) | ![A joined window](docs/room_join.png) |

## Tests

`CoreTests.java` runs the server and up to four clients headless, with no window, and checks what each client receives: the handshake and room list, receipts, ordering, ping, broadcast to three receivers, 20 % packet loss, clean disconnect, crash detection, a malformed line, and connecting with no server running.

```sh
javac --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls Core.java CoreTests.java
java  --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls CoreTests
```

## How it is built

The networking code is in the main folder, and the interface is in the `ui` folder:

| File | What it contains |
|---|---|
| `Core.java` | The networking: the protocol and wire format, the event bus, the simulated link (latency, loss, retransmission), the server and the client. No JavaFX code. |
| `ui/ChatSimulator.java` | The single-page interface. |
| `ui/ChatScopeTwoPage.java` | The two-page interface. |
| `ui/ChatRoom.java` | The real chat room for several computers. |
| `CoreTests.java` | Headless tests of `Core`. |

The interface files only subscribe to the events that `Core` publishes and draw them, so both use the same `Core.java`.
