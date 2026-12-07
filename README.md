# ChatScope

A multi-client chat room over TCP sockets, with a live network inspector that shows what happens underneath.

![ChatScope after the scripted demo](docs/screenshot.png)

A real server (`ServerSocket`, one thread per client, a shared queue and a single broadcaster thread) runs inside a JavaFX window with four clients, A to D. Every packet is animated on its way from client to server to client and recorded in a packet log. You can slow the network down, drop packets, and step through each hop to see what TCP-style retransmission, message ordering and a crashed client look like.

## Features

- Four chat clients talking to one server over loopback TCP.
- A small text protocol, one line per packet: `TYPE|SENDER|LENGTH|PAYLOAD`, with HELLO, WELCOME, JOIN, MSG, ACK, PING and LEAVE.
- Delivery ticks: one tick when the server has a message, a count such as `1/3` while receipts arrive, two ticks when every receiver has it.
- Network view of the server's handler threads, its queue and the broadcaster, including the steps inside the server.
- Packet log (copy as CSV), sequence diagram and packet inspector.
- Controls for latency (80–2000 ms), packet loss (10–70 %) with retransmission, pause, step-by-step mode, and an optional TCP handshake overlay.
- Crash button to drop a client without LEAVE, and a scripted demo.
- Follows the system light or dark theme on JavaFX 22+.

## Requirements

- Java 17 or later (Java 22 or later to run without compiling first)
- JavaFX SDK 17 or later (tested with OpenJDK 25 and JavaFX SDK 25.0.1)

## Run

Download the JavaFX SDK for your platform from [openjfx.io](https://openjfx.io) and unpack it, then from this folder (Java 22 or later finds `Core.java` by itself):

```sh
java --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls ChatSimulator.java
```

Or compile first, which also works on Java 17 to 21:

```sh
javac --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls Core.java ChatSimulator.java
java  --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls ChatSimulator
```

The window starts the server on a free port and shows it in the title bar. Press **Connect** in any chat window, or **Run demo** to watch all four clients connect and chat.

On macOS you can also double-click `run.command` in Finder. It finds the JavaFX SDK in `~/javafx`, or in `$JAVAFX_HOME` if that is set.

## Two-page version

`ChatScopeTwoPage.java` is the same program split into two pages, with tabs at the top:

- **Chat room**: only the four chat windows.
- **Network**: the server diagram, the controls, the packet log and sequence diagram, and the packet inspector.

The simulation keeps running when you switch pages. Run it the same way, replacing the file name, or double-click `run-two-page.command`.

```sh
java --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls ChatScopeTwoPage.java
```

| Chat room | Network |
|---|---|
| ![Chat room page](docs/page_chat.png) | ![Network page](docs/page_network.png) |

## Tests

`CoreTests.java` runs the server and up to four clients headless, with no window, and checks what each client receives: the handshake and room list, receipts, ordering, ping, broadcast to three receivers, 20 % packet loss, clean disconnect, crash detection, a malformed line, and connecting with no server running.

```sh
javac --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls Core.java CoreTests.java
java  --module-path /path/to/javafx-sdk/lib --add-modules javafx.controls CoreTests
```

## How it is built

The code is split into the networking part and the interface:

| File | What it contains |
|---|---|
| `Core.java` | The networking: the protocol and wire format, the event bus, the simulated link (latency, loss, retransmission), the server and the client. No JavaFX code. |
| `ChatSimulator.java` | The single-page interface. |
| `ChatScopeTwoPage.java` | The two-page interface. |
| `CoreTests.java` | Headless tests of `Core`. |

The interface files only subscribe to the events that `Core` publishes and draw them, so both use the same `Core.java`.
