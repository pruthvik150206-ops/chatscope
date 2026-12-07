// Core.java  -  the networking part of ChatScope (no JavaFX, so it can be tested headless)
//
// Protocol (one line per packet):   TYPE|SENDER|LENGTH|PAYLOAD
//   HELLO / WELCOME  app-level handshake      JOIN / LEAVE  room presence
//   MSG              chat message             ACK           server receipt / pong
//   PING             heartbeat                DM            private message to one person
//
// Contents: the Packet record and wire format, the event bus the UI listens to, the simulated
// link (latency, loss, retransmission), the server (ServerSocket, one thread per client, shared
// queue, broadcaster) and the client.  Used by ui/ChatSimulator.java, ui/ChatScopeTwoPage.java and CoreTests.java.

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

// =====================================================================
//  CORE: protocol, event bus, network simulation, server, client
//  (no JavaFX in here, so it can be unit-tested headless)
// =====================================================================
final class Core {
    private Core() {}

    /** TYPE|SENDER|LENGTH|PAYLOAD */
    record Packet(String type, String sender, String payload) {
        String encode() {
            return type + "|" + sender + "|" + payload.getBytes(StandardCharsets.UTF_8).length + "|" + payload;
        }
        static Packet decode(String line) {
            String[] p = line.split("\\|", 4);
            if (p.length < 2) return new Packet("BAD", "?", line);   // malformed line: ignored, never kills a reader
            return new Packet(p[0], p[1], p.length > 3 ? p[3] : "");
        }
        int size() { return encode().getBytes(StandardCharsets.UTF_8).length + 1; }
    }

    /**
     * kind: SEND, DROP (a packet on the wire), INTERNAL (a step inside the server),
     * STATE, THREAD, QUEUE, BROADCAST, ACCEPT, SAY, WAITING, RELEASED
     */
    record NetEvent(long timeMs, String kind, String from, String to, Packet pkt, String note) {}

    /** Every action fires an event; the UI subscribes and animates. */
    static final class Bus {
        private final List<Consumer<NetEvent>> subs = new CopyOnWriteArrayList<>();
        void subscribe(Consumer<NetEvent> s) { subs.add(s); }
        void publish(NetEvent e) { for (Consumer<NetEvent> s : subs) s.accept(e); }
    }

    static final Bus BUS = new Bus();
    static final long T0 = System.currentTimeMillis();

    static void emit(String kind, String from, String to, Packet p, String note) {
        BUS.publish(new NetEvent(System.currentTimeMillis() - T0, kind, from, to, p, note));
    }

    static String name(String x) { return x == null ? "?" : x.equals("S") ? "Server" : "Client " + x; }
    static String label(String type) { return type.equals("TCP-ACK") ? "ACK" : type; }

    // ---- simulation knobs (set from the UI) ----
    static volatile int latencyMs = 600;
    static volatile boolean lossOn = false;
    static volatile double lossRate = 0.30;
    static volatile boolean paused = false;
    static volatile boolean stepMode = false;
    static final Semaphore STEP = new Semaphore(0, true);   // fair: Step releases packets in the order they waited
    static final int MAX_ATTEMPTS = 4;
    /**
     * True in the real chat room (ui/ChatRoom.java): packets go straight onto the real network,
     * with no simulated delay, loss or animation steps.  False in the simulator.
     */
    static volatile boolean realNetwork = false;
    /** Work still to happen: packets in transit (incl. retransmission timeouts) and server-internal steps. */
    static final AtomicInteger PENDING = new AtomicInteger();

    /** Sleeps in simulated time: the clock stops while paused. */
    static void sleepSim(long ms) throws InterruptedException {
        long left = ms;
        while (left > 0) {
            Thread.sleep(20);
            if (!paused) left -= 20;
        }
    }

    /** Blocks while paused, and in step mode until the user clicks Step. */
    static void gate(String label) throws InterruptedException {
        while (paused) Thread.sleep(30);
        if (stepMode) {
            emit("WAITING", null, null, null, label);
            STEP.acquire();
            emit("RELEASED", null, null, null, label);
        }
    }

    private static boolean isTcp(Packet p) {
        return p.type().equals("SYN") || p.type().equals("SYN-ACK") || p.type().equals("TCP-ACK");
    }

    /** How long a hop inside the server process is shown for. */
    static long hopMs() { return Math.min(500, Math.max(150, latencyMs * 2L / 5)); }

    /** A step inside the server (no network involved), shown as a short hop between server parts. */
    static void internalStep(String from, String to, Packet p, String label, String why) throws InterruptedException {
        if (realNetwork) return;
        PENDING.incrementAndGet();
        try {
            gate(label);
            emit("INTERNAL", from, to, p, label + "\n" + why);
            sleepSim(hopMs());
        } finally {
            PENDING.decrementAndGet();
        }
    }

    /**
     * One network hop. The packet "travels" for latencyMs; with packet loss on it may
     * be dropped, in which case the sender waits one RTO and retransmits (max 4 tries).
     * Returns true once the packet is delivered.
     * (Real TCP retransmits for you - this is made visible on purpose.)
     */
    static boolean transit(String from, String to, Packet p) throws InterruptedException {
        if (realNetwork) return true;          // the real network (TCP) delivers it, no simulation
        PENDING.incrementAndGet();
        try {
            for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
                gate(label(p.type()) + ": " + name(from) + " → " + name(to)
                        + (attempt > 1 ? " (retransmission #" + (attempt - 1) + ")" : ""));
                boolean lost = lossOn && !isTcp(p) && ThreadLocalRandom.current().nextDouble() < lossRate;
                emit(lost ? "DROP" : "SEND", from, to, p, "attempt " + attempt);
                sleepSim(latencyMs);
                if (!lost) return true;
                if (attempt < MAX_ATTEMPTS) {
                    emit("SAY", null, null, p, "Timeout: " + p.type() + " from " + name(from) + " was never acknowledged.\n"
                            + "Waiting one RTO (" + (latencyMs * 2L + 250) + " ms), then retransmitting (attempt "
                            + (attempt + 1) + " of " + MAX_ATTEMPTS + ").");
                    sleepSim(latencyMs * 2L + 250);   // retransmission timeout
                }
            }
            emit("SAY", null, null, p, "Gave up on " + p.type() + " after " + MAX_ATTEMPTS + " attempts.\n"
                    + "The connection would be treated as broken.");
            return false;
        } finally {
            PENDING.decrementAndGet();
        }
    }

    private static ExecutorService singleThread(String name) {
        return Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            return t;
        });
    }

    // ------------------------------------------------------------------
    //  SERVER: accept loop -> one handler thread per client -> shared queue
    //          -> single broadcaster thread
    // ------------------------------------------------------------------
    static final class Server {
        final ServerSocket ss;
        final BlockingQueue<Packet> queue = new LinkedBlockingQueue<>();
        final Map<String, Handler> handlers = new ConcurrentHashMap<>();
        private final Object qLock = new Object();
        private volatile Packet taking;            // being taken by the broadcaster: still drawn in slot 0

        static final int PORT = 5000;              // the port the app uses: 127.0.0.1:5000

        Server() throws IOException { this(0); }   // any free port (the tests use this)

        Server(int port) throws IOException { this(port, false); }

        /** lan = false: only this computer can connect (127.0.0.1).  lan = true: other computers can too. */
        Server(int port, boolean lan) throws IOException {
            ss = lan ? new ServerSocket(port, 50)                                  // all network interfaces
                     : new ServerSocket(port, 50, InetAddress.getLoopbackAddress());
        }

        /** A server other computers can join, on port 5000, or on a free port if 5000 is taken. */
        static Server forLan() throws IOException {
            try { return new Server(PORT, true); }
            catch (BindException taken) { return new Server(0, true); }
        }

        /** A server on 127.0.0.1:5000, or on a free port if 5000 is already taken. */
        static Server onDefaultPort() throws IOException {
            try { return new Server(PORT); }
            catch (BindException taken) { return new Server(0); }
        }

        int port() { return ss.getLocalPort(); }

        void start() {
            daemon(this::acceptLoop, "accept-loop");
            daemon(this::broadcastLoop, "broadcaster");
        }

        private static String msgId(Packet p) {
            int i = p.payload().indexOf(':');
            return i < 0 ? "0" : p.payload().substring(0, i);
        }

        private void daemon(Runnable r, String name) {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            t.start();
        }

        /** Queue contents for the UI, oldest first. Call with qLock held. */
        private void emitQueue() {
            StringJoiner j = new StringJoiner(",");
            Packet t = taking;
            if (t != null) j.add(t.type());
            for (Packet q : queue) j.add(q.type());
            emit("QUEUE", null, "S", null, j.toString());
        }

        private void put(Packet p) {
            synchronized (qLock) { queue.add(p); emitQueue(); }
        }

        private void acceptLoop() {
            try {
                while (true) {
                    Socket s = ss.accept();
                    emit("ACCEPT", null, "S", null, "accept() returned a new Socket -> spawn thread");
                    daemon(new Handler(s), "client-handler");
                }
            } catch (IOException ignored) { }
        }

        private void broadcastLoop() {
            try {
                while (true) {
                    Packet p = queue.take();
                    synchronized (qLock) { taking = p; emitQueue(); }
                    emit("BROADCAST", "S", null, p, "busy:take " + p.type() + " from the queue");
                    internalStep("slot", "bc", p, "Broadcaster: queue.take() → " + p.type(),
                            "One consumer thread drains the queue, so every client sees messages in the same order.");
                    synchronized (qLock) { taking = null; emitQueue(); }
                    emit("BROADCAST", "S", null, p, "busy:broadcast " + p.type() + " from " + p.sender());
                    if (p.type().equals("DM")) {          // private: "<to>:<msgId>:<text>" -> only to <to>
                        String[] f = p.payload().split(":", 2);
                        Handler h = f.length == 2 ? handlers.get(f[0]) : null;
                        if (h != null) {
                            internalStep("bc", "thread:" + h.id, p, "Private → Thread-" + h.id + ".write(DM)",
                                    "A private message goes only to Client " + h.id + ".");
                            h.write(new Packet("DM", p.sender(), f[1]));   // the receiver gets "<msgId>:<text>"
                        } else emit("SAY", null, null, p, "The receiver left before the private message could be delivered.");
                        emit("BROADCAST", "S", null, p, "idle:idle");
                        continue;
                    }
                    boolean any = false;
                    for (Handler h : handlers.values()) {
                        if (h.id.equals(p.sender())) continue;
                        any = true;
                        internalStep("bc", "thread:" + h.id, p, "Broadcast → Thread-" + h.id + ".write(" + p.type() + ")",
                                "Relaying " + p.type() + " from Client " + p.sender() + " to Client " + h.id + ".");
                        h.write(new Packet(p.type(), p.sender(), p.payload()));
                    }
                    if (!any) emit("SAY", null, null, p, "No other client is connected.\nNobody to relay the "
                            + p.type() + " to, so it is dropped after queueing.");
                    emit("BROADCAST", "S", null, p, "idle:idle");
                }
            } catch (InterruptedException ignored) { }
        }

        final class Handler implements Runnable {
            final Socket s;
            volatile String id = "?";
            PrintWriter out;
            final ExecutorService writer = singleThread("server-writer");

            Handler(Socket s) { this.s = s; }

            /** Writes through the simulated network, in order. */
            void write(Packet p) {
                try {
                    writer.submit(() -> {
                        try {
                            if (transit("S", id, p)) synchronized (out) { out.println(p.encode()); }
                            else if (p.type().equals("WELCOME")) s.close();   // client can't get in: hang up so it can retry
                        } catch (InterruptedException | IOException ignored) { }
                    });
                } catch (RejectedExecutionException closing) {
                    // this client is disconnecting; without this catch the exception would kill the broadcaster
                }
            }

            /** readLine() returned: show the line travelling into this client's thread. */
            private void parse(Packet p) throws InterruptedException {
                emit("THREAD", null, id, p, "busy:read() → parse");
                internalStep("edge:" + id, "thread:" + id, p, "Thread-" + id + ": readLine() returned " + p.type(),
                        "Split \"" + p.encode() + "\" into TYPE | SENDER | LENGTH | PAYLOAD.");
            }

            @Override public void run() {
                boolean clean = false;
                try (BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8))) {
                    out = new PrintWriter(new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8), true);
                    String line;
                    while ((line = in.readLine()) != null) {        // blocks: one thread per client
                        Packet p = Packet.decode(line);
                        switch (p.type()) {
                            case "HELLO" -> {
                                if (realNetwork && (handlers.containsKey(p.sender()) || p.sender().equals("S"))) {
                                    synchronized (out) {
                                        out.println(new Packet("ERR", "S", "The name " + p.sender()
                                                + " is already in the room. Pick another name.").encode());
                                    }
                                    clean = true;          // not in the room yet: nobody to tell
                                    break;
                                }
                                id = p.sender();
                                StringJoiner room = new StringJoiner(",");
                                for (String k : new TreeSet<>(handlers.keySet())) if (!k.equals(id)) room.add(k);
                                handlers.put(id, this);
                                emit("THREAD", null, id, p, "idle:blocked in read()");
                                write(new Packet("WELCOME", "S", "id=" + id + ";room=" + room));
                            }
                            case "PING" -> {
                                parse(p);
                                write(new Packet("ACK", "S", "pong"));
                                emit("THREAD", null, id, p, "idle:blocked in read()");
                            }
                            case "JOIN", "MSG", "LEAVE" -> {
                                parse(p);
                                long others = handlers.keySet().stream().filter(k -> !k.equals(id)).count();
                                internalStep("thread:" + id, "slot", p, "Thread-" + id + " → queue.put(" + p.type() + ")",
                                        "Client threads never write to each other directly; they hand messages to one shared queue.");
                                put(p);
                                if (p.type().equals("MSG")) write(new Packet("ACK", "S", "ok:" + msgId(p) + ":" + others));   // others = how many should receive it
                                if (p.type().equals("LEAVE")) { clean = true; handlers.remove(id, this); }
                                else emit("THREAD", null, id, p, "idle:blocked in read()");
                            }
                            case "DM" -> {    // "<to>:<msgId>:<text>": a private message for one person
                                parse(p);
                                String[] f = p.payload().split(":", 3);
                                String to = f.length == 3 ? f[0] : "?";
                                if (f.length < 3 || to.equals(id) || !handlers.containsKey(to)) {
                                    write(new Packet("ERR", "S", to + " is not in the room, so the private message was not sent."));
                                } else {
                                    internalStep("thread:" + id, "slot", p, "Thread-" + id + " → queue.put(DM)",
                                            "Private messages also go through the queue, so they keep their order with other messages.");
                                    put(p);
                                    write(new Packet("ACK", "S", "ok:" + f[1] + ":1"));    // one person should receive it
                                }
                                emit("THREAD", null, id, p, "idle:blocked in read()");
                            }
                            case "ACK" -> {   // "dlv:<msgId>:<origSender>" -> forward a delivery receipt
                                String[] f = p.payload().split(":", 3);
                                Handler origin = f.length == 3 && f[0].equals("dlv") ? handlers.get(f[2]) : null;
                                if (origin != null) origin.write(new Packet("ACK", "S", "dlv:" + f[1]));
                            }
                            default -> { }
                        }
                        if (clean) break;
                    }
                } catch (IOException | InterruptedException ignored) {
                } finally {
                    if (!clean && handlers.remove(id, this))    // (id, this): never evict a newer connection with the same id
                        put(new Packet("LEAVE", id, "Client " + id + " dropped (connection lost)"));
                    emit("THREAD", null, id, null, "none:closed");
                    try { s.close(); } catch (IOException ignored) { }
                    writer.shutdown();
                }
            }
        }
    }

    // ------------------------------------------------------------------
    //  CLIENT
    // ------------------------------------------------------------------
    static final class Client {
        final String id;
        final Consumer<Packet> onPacket;
        volatile boolean up;                       // WELCOME received and not leaving: may send MSG/PING
        private volatile boolean welcomed;         // this connection got past the app-level handshake
        /** A connection is open or being opened; makes a second Connect click a no-op. */
        private final AtomicBoolean active = new AtomicBoolean();
        private final AtomicInteger seq = new AtomicInteger();
        private volatile Socket s;
        private volatile PrintWriter out;
        private final ExecutorService writer = singleThread("client-writer");

        Client(String id, Consumer<Packet> onPacket) { this.id = id; this.onPacket = onPacket; }

        void connect(int port, boolean tcpOverlay) { connect(null, port, tcpOverlay); }

        /** host == null: this computer (127.0.0.1).  Otherwise an IP address or name, e.g. "192.168.1.5". */
        void connect(String host, int port, boolean tcpOverlay) {
            if (!active.compareAndSet(false, true)) return;      // already connected or connecting
            writer.submit(() -> {
                Socket sock = null;
                try {
                    welcomed = false;
                    emit("STATE", id, null, null, "connecting");
                    if (tcpOverlay) {          // the OS does this inside new Socket(); shown for explanation only
                        transit(id, "S", new Packet("SYN", id, ""));
                        transit("S", id, new Packet("SYN-ACK", "S", ""));
                        transit(id, "S", new Packet("TCP-ACK", id, ""));
                    }
                    if (host == null) sock = new Socket(InetAddress.getLoopbackAddress(), port);
                    else {
                        sock = new Socket();
                        sock.connect(new InetSocketAddress(host, port), 5000);   // give up after 5 s
                    }
                    s = sock;
                    out = new PrintWriter(new OutputStreamWriter(sock.getOutputStream(), StandardCharsets.UTF_8), true);
                    final Socket mine = sock;
                    Thread r = new Thread(() -> readLoop(mine), "client-" + id + "-reader");
                    r.setDaemon(true);
                    r.start();
                    Packet hello = new Packet("HELLO", id, "client/1.0");
                    if (!transit(id, "S", hello)) throw new IOException("HELLO lost " + MAX_ATTEMPTS + " times");
                    synchronized (out) { out.println(hello.encode()); }
                } catch (Exception e) {
                    onPacket.accept(new Packet("ERR", "S", "Connection failed: " + e.getMessage()));
                    if (sock != null) {            // reader is running: closing makes it reset state + 'active'
                        try { sock.close(); } catch (IOException ignored) { }
                    } else {
                        active.set(false);
                        emit("STATE", id, null, null, "idle");
                    }
                }
            });
        }

        private void readLoop(Socket sock) {
            try (BufferedReader in = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = in.readLine()) != null) {
                    Packet p = Packet.decode(line);
                    if (p.type().equals("WELCOME")) {
                        welcomed = true;
                        up = true;
                        emit("STATE", id, null, null, "up");
                        send(new Packet("JOIN", id, id));
                    }
                    if ((p.type().equals("MSG") || p.type().equals("DM")) && up) {   // delivery receipt, relayed by the server
                        int i = p.payload().indexOf(':');
                        if (i > 0) send(new Packet("ACK", id, "dlv:" + p.payload().substring(0, i) + ":" + p.sender()));
                    }
                    onPacket.accept(p);
                }
            } catch (IOException ignored) {
            } finally {
                if (sock == s) {                         // a reader from an older connection changes nothing
                    boolean wasUp = up;
                    up = false;
                    if (wasUp) emit("STATE", id, null, null, "down");
                    else if (!welcomed) {                // closed during the handshake (e.g. WELCOME lost)
                        emit("STATE", id, null, null, "idle");
                        onPacket.accept(new Packet("ERR", "S", "Connection closed before WELCOME. Try Connect again."));
                    }
                    active.set(false);
                }
            }
        }

        private void sendNow(Packet p) throws InterruptedException {
            if (transit(id, "S", p)) { synchronized (out) { out.println(p.encode()); } }
            else onPacket.accept(new Packet("ERR", "S", "Gave up sending " + p.type()));
        }

        /** Queued per client, so packets leave in order. */
        void send(Packet p) {
            writer.submit(() -> {
                try { sendNow(p); } catch (InterruptedException ignored) { }
            });
        }

        /** Payload is "<msgId>:<text>"; returns the id, or -1 if not connected. */
        int sendMsg(String text) {
            if (!up) return -1;
            int m = seq.incrementAndGet();
            send(new Packet("MSG", id, m + ":" + text.replace('\n', ' ')));
            return m;
        }
        /** Private message: payload is "<to>:<msgId>:<text>"; returns the id, or -1 if not connected. */
        int sendDm(String to, String text) {
            if (!up) return -1;
            int m = seq.incrementAndGet();
            send(new Packet("DM", id, to + ":" + m + ":" + text.replace('\n', ' ')));
            return m;
        }

        void ping() { if (up) send(new Packet("PING", id, "seq")); }

        void disconnect() {
            if (!up) return;
            up = false;                    // refuse new MSG/PING now: they would leave after LEAVE and never arrive
            writer.submit(() -> {
                try {
                    sendNow(new Packet("LEAVE", id, "bye"));
                } catch (InterruptedException ignored) {
                } finally {
                    emit("STATE", id, null, null, "down");
                    try { s.close(); } catch (IOException ignored) { }
                }
            });
        }

        /** Drop the socket without sending LEAVE (also works while stuck connecting). */
        void crash() {
            Socket sock = s;
            if (!active.get() || sock == null || sock.isClosed()) return;
            if (up) { up = false; emit("STATE", id, null, null, "down"); }
            try { sock.close(); } catch (IOException ignored) { }
        }
    }
}
