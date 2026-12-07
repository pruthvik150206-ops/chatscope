// ChatScopeTwoPage.java  -  two-page version of ChatSimulator.java: "Chat room" page and "Network" page (single-file Java 17+ / JavaFX 17+)
//
// A real multi-client TCP chat (four clients, A-D) (ServerSocket, one thread per client, shared queue,
// broadcaster) plus a live network inspector: animated packets, per-client server
// threads, queue, packet log, sequence diagram, packet inspector, latency /
// packet-loss simulation and step-by-step mode.
//
// Protocol (one line per packet):   TYPE|SENDER|LENGTH|PAYLOAD
//   HELLO / WELCOME  app-level handshake      JOIN / LEAVE  room presence
//   MSG              chat message             ACK           server receipt / pong
//   PING             heartbeat
//
// Run (JavaFX SDK unpacked at $FX, e.g. ~/javafx-sdk-21):
//   java --module-path $FX/lib --add-modules javafx.controls ChatScopeTwoPage.java
// Or compile first:
//   javac --module-path $FX/lib --add-modules javafx.controls ChatScopeTwoPage.java
//   java  --module-path $FX/lib --add-modules javafx.controls ChatScopeTwoPage
//
// Fonts: uses "Instrument Sans" and "JetBrains Mono" when installed, otherwise the
// system font and Menlo / Monospaced.

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

import javafx.animation.*;
import javafx.application.Application;
import javafx.application.Platform;
import javafx.beans.binding.Bindings;
import javafx.beans.property.BooleanProperty;
import javafx.beans.property.ReadOnlyObjectWrapper;
import javafx.beans.property.SimpleBooleanProperty;
import javafx.beans.property.SimpleStringProperty;
import javafx.collections.ObservableList;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.AccessibleRole;
import javafx.scene.Group;
import javafx.scene.Node;
import javafx.scene.Scene;
import javafx.scene.canvas.Canvas;
import javafx.scene.canvas.GraphicsContext;
import javafx.scene.control.*;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.input.KeyCode;
import javafx.scene.layout.*;
import javafx.scene.paint.Color;
import javafx.scene.shape.*;
import javafx.scene.text.Font;
import javafx.scene.text.Text;
import javafx.scene.text.TextFlow;
import javafx.scene.transform.Scale;
import javafx.stage.Stage;
import javafx.util.Duration;

// =====================================================================
//  CORE: protocol, event bus, network simulation, server, client
//  (no JavaFX in here, so it can be unit-tested headless)
// =====================================================================
final class TwoPageCore {
    private TwoPageCore() {}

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

        Server() throws IOException {
            ss = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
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

        void connect(int port, boolean tcpOverlay) {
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
                    sock = new Socket(InetAddress.getLoopbackAddress(), port);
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
                    if (p.type().equals("MSG") && up) {    // delivery receipt, relayed to the sender by the server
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

// =====================================================================
//  UI
// =====================================================================
public class ChatScopeTwoPage extends Application {

    // ---------------- design tokens (oklch values of the web design, as sRGB hex) ----------------
    private static final Map<String, String> DARK = tokens(
            "bg:#090c11 panel:#10141a raised:#171d24 field:#222831 line:#2b3138 lsoft:#1e232a fg:#edf0f4 fg2:#b2b8bf "
          + "fg3:#878d95 grid:#20242b onpkt:#091018 ok:#59d483 warn:#f1bf4e err:#ff6f69 msg:#63adf6 join:#4dcbc4 "
          + "hello:#ae96f1 ack:#9ca5b1 ping:#eec05b leave:#f47b74 bubble:#24374c bubbleline:#3a5674 busy:#222f3d "
          + "flash:#2c2e40 sel:#192430 swon:#395370 transport:#0e1217");
    private static final Map<String, String> LIGHT = tokens(
            "bg:#f3f6f9 panel:#ffffff raised:#f2f5f8 field:#e5eaf0 line:#c5cbd2 lsoft:#dadee5 fg:#141b24 fg2:#414853 "
          + "fg3:#616a75 grid:#dadee3 onpkt:#ffffff ok:#007938 warn:#a96b00 err:#c51e21 msg:#0267c7 join:#007373 "
          + "hello:#6c4ab3 ack:#5c646f ping:#975800 leave:#ba2b28 bubble:#e3edfa bubbleline:#8eb0dc busy:#d3e1f3 "
          + "flash:#dad9ef sel:#e3edfa swon:#9ebde5 transport:#fcfcfd");

    private static Map<String, String> tokens(String s) {
        Map<String, String> m = new LinkedHashMap<>();
        for (String kv : s.split(" ")) { String[] p = kv.split(":"); m.put(p[0], p[1]); }
        return m;
    }

    private static final Map<String, String> TOK = Map.of("MSG", "msg", "JOIN", "join", "HELLO", "hello",
            "WELCOME", "hello", "ACK", "ack", "PING", "ping", "LEAVE", "leave");
    private static String tok(String type) { return TOK.getOrDefault(type, "fg3"); }
    private static boolean isTcp(String type) { return type.equals("SYN") || type.equals("SYN-ACK") || type.equals("TCP-ACK"); }

    private static final Map<String, String> NOTE = Map.of(
            "HELLO", "Application-level handshake: the client introduces itself.",
            "WELCOME", "The server accepts the client and tells it who is already in the room.",
            "JOIN", "The client announces that it has joined the room.",
            "MSG", "One protocol line written to the socket.",
            "ACK", "A receipt for a message, or the answer to a PING.",
            "PING", "Heartbeat: measures round-trip time.",
            "LEAVE", "Clean shutdown: the client says goodbye before closing the socket.",
            "TCP", "The kernel performs the 3-way handshake inside new Socket(); Java never sees these packets (illustrative).");
    private static final Map<String, String> HELP = Map.of(
            "HELLO", "Application-level handshake: the client introduces itself right after the TCP connection exists.",
            "WELCOME", "The server accepted the client; the link is now usable. The payload lists who is already in the room.",
            "JOIN", "Presence announcement. The server relays it to everyone else.",
            "MSG", "A chat message. The server queues it and the broadcaster relays it to the other clients.",
            "ACK", "Acknowledgement: \"ok:<msg>:<n>\" = the server has the message and will relay it to n clients; \"dlv:<msg>\" = one recipient got it; \"pong\" answers a PING.",
            "PING", "Heartbeat. Lets the client measure round-trip time.",
            "LEAVE", "Clean goodbye before the socket is closed.");

    // ---------------- state ----------------
    private TwoPageCore.Server server;
    private final Map<String, TwoPageCore.Client> clients = new HashMap<>();
    private final Map<String, ChatPane> panes = new HashMap<>();
    private final VBox root = new VBox(16);
    private boolean light;
    private volatile boolean tcpOverlay = true;
    private final List<Animation> running = new ArrayList<>();   // paused together with the simulation
    private volatile int inFlight;                               // animations still playing (read by the demo thread)
    private double simMs;                                        // simulated clock, frozen while paused
    private int sent, lost, retx;
    private final Label cTime = new Label("0.0s"), cSent = new Label("0"), cLost = new Label("0"), cRetx = new Label("0");
    private HBox lostBox;
    private final Deque<String> stepWaits = new ArrayDeque<>();   // packets held for Step (FX thread only)
    private final Button stepBtn = btn("Step", "sm");
    private final TextFlow narr = new TextFlow();

    // ---------------- network scene: 800 x 440 design coordinates, scaled to fit ----------------
    private static final double W = 800, H = 440;
    private static final double[] BC = {400, 290};
    /** The clients: A and C on the left, B and D on the right. */
    private static final List<String> CL = List.of("A", "B", "C", "D");
    private final Pane sc = new Pane();
    private final Group pk = new Group();
    private final Canvas grid = new Canvas();
    private final Map<String, Line> links = new HashMap<>();
    private final Map<String, Timeline> march = new HashMap<>();
    private final Map<String, Rectangle> nodes = new HashMap<>();
    private final Map<String, Circle> dots = new HashMap<>();
    private final Map<String, Text> nodeTxt = new HashMap<>(), cross = new HashMap<>();
    private final Map<String, Group> threadG = new HashMap<>();
    private final Map<String, Rectangle> threadBox = new HashMap<>();
    private final Map<String, Text> threadSt = new HashMap<>();
    private final Map<String, String> threadState = new HashMap<>();
    private final Text[] slotT = new Text[5];
    private int qLen;
    private Group bcG, accG;
    private Text bcSt;

    // ---------------- dock ----------------
    private final TableView<Row> table = new TableView<>();
    private final Pane lad = new Pane();
    private final ScrollPane ladScroll = new ScrollPane();
    private final Map<String, Line> life = new HashMap<>();
    private static final Map<String, Double> LX = Map.of("A", 80.0, "C", 190.0, "S", 320.0, "B", 450.0, "D", 560.0);
    private int ladRows, ladGen;
    private final VBox ib = new VBox(12);

    /** One row of the packet log. */
    private static final class Row {
        final double simS;
        final String time, from, to;
        final TwoPageCore.Packet pkt;
        final int retx;
        final boolean tcp;
        final SimpleStringProperty status = new SimpleStringProperty("in flight");
        Runnable markLost = () -> { };

        Row(double simS, String from, String to, TwoPageCore.Packet pkt, int retx) {
            this.simS = simS; this.from = from; this.to = to; this.pkt = pkt; this.retx = retx;
            this.time = String.format(Locale.ROOT, "%.2fs", simS);
            this.tcp = isTcp(pkt.type());
        }
        String label() { return TwoPageCore.label(pkt.type()); }
        String wire() { return tcp ? "[TCP] " + label() + " — done by the OS kernel, not by Java" : pkt.encode(); }
        int size() { return tcp ? 60 : pkt.size(); }
        String title() {
            return label() + (tcp ? " (TCP)" : "") + ": " + TwoPageCore.name(from) + " → " + TwoPageCore.name(to) + (retx > 0 ? " (retransmission #" + retx + ")" : "");
        }
    }

    // =====================================================================
    //  small widgets
    // =====================================================================
    private static Button btn(String text, String... cls) {
        Button b = new Button(text);
        b.getStyleClass().setAll("btn");
        b.getStyleClass().addAll(cls);
        return b;
    }

    private static Label label(String text, String... cls) {
        Label l = new Label(text);
        l.getStyleClass().addAll(cls);
        return l;
    }

    private static Label wrapLabel(String text, String cls) {
        Label l = label(text, cls);
        l.setWrapText(true);
        l.setMinHeight(Region.USE_PREF_SIZE);
        return l;
    }

    /** SVG-like text: (x, y) is the baseline; anchor 0 = start, .5 = middle, 1 = end. */
    private static Text txt(ObservableList<Node> parent, double x, double y, String s, double anchor, String... cls) {
        Text t = new Text(x, y, s);
        t.getStyleClass().addAll(cls);
        if (anchor > 0)
            t.translateXProperty().bind(Bindings.createDoubleBinding(() -> -t.getLayoutBounds().getWidth() * anchor, t.layoutBoundsProperty()));
        parent.add(t);
        return t;
    }

    private static Rectangle rect(double x, double y, double w, double h, double r, String cls) {
        Rectangle q = new Rectangle(x, y, w, h);
        q.setArcWidth(2 * r);
        q.setArcHeight(2 * r);
        q.getStyleClass().add(cls);
        return q;
    }

    /** Pill switch (the web design's toggle), keyboard accessible. */
    private static final class Switch extends HBox {
        final BooleanProperty on = new SimpleBooleanProperty();

        Switch(String text, boolean init) {
            getStyleClass().add("sw");
            Circle thumb = new Circle(6);
            thumb.getStyleClass().add("thumb");
            StackPane track = new StackPane(thumb);
            track.getStyleClass().add("track");
            StackPane.setAlignment(thumb, Pos.CENTER_LEFT);
            getChildren().addAll(track, label(text, "lbl"));
            setSpacing(8);
            setAlignment(Pos.CENTER_LEFT);
            setFocusTraversable(true);
            setAccessibleRole(AccessibleRole.CHECK_BOX);
            setAccessibleText(text);
            on.addListener((o, a, v) -> apply(thumb, v));
            on.set(init);
            apply(thumb, init);
            setOnMouseClicked(e -> { requestFocus(); on.set(!on.get()); });
            setOnKeyPressed(e -> {
                if (e.getCode() == KeyCode.SPACE || e.getCode() == KeyCode.ENTER) { on.set(!on.get()); e.consume(); }
            });
        }

        private void apply(Circle thumb, boolean v) {
            thumb.setTranslateX(v ? 13 : 2);
            if (v) { if (!getStyleClass().contains("on")) getStyleClass().add("on"); }
            else getStyleClass().remove("on");
        }
    }

    // =====================================================================
    //  chat pane
    // =====================================================================
    private final class ChatPane extends VBox {
        final String id;
        String state = "idle";
        boolean crashing;
        double pingAt;
        final HBox pill;
        final Label pillT = label("idle", "pill-t");
        final Circle pillDot = new Circle(3.5);
        final FadeTransition blink;
        final VBox list = new VBox(8);
        final ScrollPane scroll = new ScrollPane(list);
        final TextField input = new TextField();
        final Button send = btn("Send"), connect = btn("Connect", "sm"), leave = btn("Disconnect", "sm"),
                crash = btn("Crash", "sm", "danger"), ping = btn("Ping", "sm");
        final Map<Integer, Text> marks = new HashMap<>();     // msgId -> the ⏳ / ✓ / ✓✓ after "my" bubble
        final Map<Integer, int[]> rc = new HashMap<>();       // msgId -> {recipients (-1 = unknown), delivered}

        ChatPane(String id) {
            this.id = id;
            getStyleClass().addAll("panel", "chat");
            setPrefWidth(304); setMinWidth(260); setMaxWidth(Double.MAX_VALUE);
            setMinHeight(0);
            VBox.setVgrow(this, Priority.ALWAYS);

            Label av = label(id, "avatar-t");
            StackPane avatar = new StackPane(av);
            avatar.getStyleClass().add("avatar");
            pillDot.getStyleClass().add("pill-dot");
            pill = new HBox(6, pillDot, pillT);
            pill.getStyleClass().add("pill");
            pill.setAlignment(Pos.CENTER_LEFT);
            blink = new FadeTransition(Duration.millis(500), pillDot);
            blink.setFromValue(1); blink.setToValue(0.25);
            blink.setAutoReverse(true); blink.setCycleCount(Animation.INDEFINITE);
            HBox who = new HBox(10, avatar, new VBox(2, label("Client " + id, "nm"), pill));
            who.setAlignment(Pos.CENTER_LEFT);
            crash.setTooltip(new Tooltip("Drop the connection without sending LEAVE"));
            FlowPane btns = new FlowPane(6, 6, connect, leave, crash, ping);
            VBox head = new VBox(8, who, btns);
            head.getStyleClass().add("chead");

            list.getStyleClass().add("msgs");
            scroll.setFitToWidth(true);
            scroll.setHbarPolicy(ScrollPane.ScrollBarPolicy.NEVER);
            VBox.setVgrow(scroll, Priority.ALWAYS);
            list.heightProperty().addListener((o, a, v) -> scroll.setVvalue(1.0));

            input.setPromptText("Message as Client " + id);
            input.setTextFormatter(new TextFormatter<String>(c -> c.getControlNewText().length() <= 100 ? c : null));
            HBox cin = new HBox(8, input, send);
            cin.getStyleClass().add("cin");
            cin.setAlignment(Pos.CENTER_LEFT);
            HBox.setHgrow(input, Priority.ALWAYS);
            getChildren().addAll(head, scroll, cin);

            connect.setOnAction(e -> clients.get(id).connect(server.port(), tcpOverlay));
            leave.setOnAction(e -> clients.get(id).disconnect());
            crash.setOnAction(e -> {
                crashing = true;
                say("Client " + id + " crashed: no LEAVE was sent.", "The server only finds out when its readLine() fails.");
                clients.get(id).crash();
            });
            ping.setOnAction(e -> ping());
            input.setOnAction(e -> sendText());
            send.setOnAction(e -> sendText());
            setState("idle");
            sys("Not connected. Press Connect.");
        }

        void ping() { pingAt = simMs; clients.get(id).ping(); }

        void sendText() {
            String t = input.getText().trim();
            if (t.isEmpty()) return;
            int m = clients.get(id).sendMsg(t);
            if (m < 0) return;                     // went down in the meantime: keep the text in the box
            input.clear();
            bubble(true, t, "⏳", null, m);
        }

        void setState(String s) {
            String prev = state;
            state = s;
            pill.getStyleClass().setAll("pill", s);
            pillT.setText(switch (s) { case "up" -> "connected"; case "down" -> "disconnected"; default -> s; });
            if (s.equals("connecting")) blink.play(); else { blink.stop(); pillDot.setOpacity(1); }
            boolean up = s.equals("up");
            connect.setDisable(!(s.equals("idle") || s.equals("down")));
            leave.setDisable(!up); crash.setDisable(!up); ping.setDisable(!up);
            input.setDisable(!up); send.setDisable(!up);
            if (s.equals(prev)) return;
            switch (s) {
                case "connecting" -> sys("Connecting…");
                case "up" -> sys("Connected (WELCOME received)");
                case "down" -> { sys(crashing ? "Connection lost (crash)" : "Disconnected"); crashing = false; }
                default -> { }
            }
        }

        void receive(TwoPageCore.Packet p) {
            switch (p.type()) {
                case "MSG" -> bubble(false, p.payload().substring(p.payload().indexOf(':') + 1), null, p.sender(), null);
                case "JOIN" -> sys("Client " + p.payload() + " joined");
                case "LEAVE" -> sys(p.payload().equals("bye") ? "Client " + p.sender() + " left" : p.payload());
                case "ERR" -> sys(p.payload());
                case "WELCOME" -> {
                    String room = "";
                    for (String kv : p.payload().split(";")) if (kv.startsWith("room=")) room = kv.substring(5);
                    sys(room.isEmpty() ? "You are the first one in the room" : "Already in the room: " + room.replace(",", ", "));
                }
                case "ACK" -> {
                    if (p.payload().equals("pong")) sys("pong from server · RTT " + Math.round(simMs - pingAt) + " ms");
                    else {                          // "ok:<id>:<n>" = server has it for n recipients, "dlv:<id>" = one recipient has it
                        String[] f = p.payload().split(":");
                        try {
                            int m = Integer.parseInt(f[1]);
                            int[] r = rc.computeIfAbsent(m, k -> new int[]{-1, 0});
                            if (f[0].equals("ok")) r[0] = f.length > 2 ? Integer.parseInt(f[2]) : 1;
                            else if (f[0].equals("dlv")) r[1]++;
                            mark(m);
                        } catch (RuntimeException ignored) { }
                    }
                }
                default -> { }
            }
        }

        void bubble(boolean me, String text, String st, String sender, Integer m) {
            VBox b = new VBox(1);
            b.getStyleClass().add("msg");
            if (me) b.getStyleClass().add("me");
            if (sender != null) b.getChildren().add(label("Client " + sender, "who2"));
            Text t = new Text(text);
            t.getStyleClass().add("msg-text");
            Text s = new Text(st == null ? "" : "  " + st);
            s.getStyleClass().add("msg-st");
            b.getChildren().add(new TextFlow(t, s));
            b.maxWidthProperty().bind(scroll.widthProperty().subtract(34).multiply(0.86));
            HBox row = new HBox(b);
            row.setAlignment(me ? Pos.CENTER_RIGHT : Pos.CENTER_LEFT);
            if (m != null) marks.put(m, s);
            list.getChildren().add(row);
        }

        /** ✓ = the server has it; ✓ 1/3 = one of three recipients has it; ✓✓ = everyone in the room has it. */
        void mark(int m) {
            Text t = marks.get(m);
            int[] r = rc.get(m);
            if (t == null || r == null) return;
            int n = r[0], d = r[1];
            String s = n > 0 && d >= n ? "✓✓" : d > 0 ? "✓ " + d + (n > 0 ? "/" + n : "") : "✓";
            t.setText("  " + s);
            Tooltip.install(t.getParent(), new Tooltip(n == 0 ? "Nobody else was in the room"
                    : n < 0 ? "Delivered to " + d : "Delivered to " + Math.min(d, n) + " of " + n));
        }

        void sys(String text) {
            Label l = wrapLabel(text, "sys");
            HBox row = new HBox(l);
            row.setAlignment(Pos.CENTER);
            list.getChildren().add(row);
        }
    }

    // =====================================================================
    //  start
    // =====================================================================
    @Override public void start(Stage stage) throws Exception {
        server = new TwoPageCore.Server();
        server.start();
        light = systemPrefersLight();

        List<String> fams = Font.getFamilies();
        String ui = fams.contains("Instrument Sans") ? "Instrument Sans" : "System";
        String mono = fams.contains("JetBrains Mono") ? "JetBrains Mono" : fams.contains("Menlo") ? "Menlo" : "Monospaced";

        for (String id : CL) {
            ChatPane pane = new ChatPane(id);
            panes.put(id, pane);
            clients.put(id, new TwoPageCore.Client(id, p -> Platform.runLater(() -> pane.receive(p))));
        }
        buildScene();
        TwoPageCore.BUS.subscribe(e -> Platform.runLater(() -> onEvent(e)));

        // Page 1: the chat room, four clients in a 2 x 2 grid
        GridPane chatPage = new GridPane();
        chatPage.setHgap(16); chatPage.setVgap(16);
        for (int i = 0; i < 2; i++) {
            ColumnConstraints cc = new ColumnConstraints();
            cc.setPercentWidth(50); cc.setHgrow(Priority.ALWAYS);
            chatPage.getColumnConstraints().add(cc);
            RowConstraints rc = new RowConstraints();
            rc.setPercentHeight(50); rc.setVgrow(Priority.ALWAYS);
            chatPage.getRowConstraints().add(rc);
        }
        chatPage.add(panes.get("A"), 0, 0); chatPage.add(panes.get("B"), 1, 0);
        chatPage.add(panes.get("C"), 0, 1); chatPage.add(panes.get("D"), 1, 1);

        // Page 2: what happens underneath (network view, packet log, inspector)
        Node net = netPanel();
        VBox.setVgrow(net, Priority.ALWAYS);
        HBox lower = new HBox(16, dock(), inspector());
        lower.setPrefHeight(290);
        lower.setMinHeight(200);
        VBox netPage = new VBox(16, net, lower);

        // both pages stay laid out, so animations and the demo keep running on the hidden one
        netPage.setVisible(false);
        StackPane pages = new StackPane(chatPage, netPage);
        VBox.setVgrow(pages, Priority.ALWAYS);
        pages.setMinHeight(440);
        root.getChildren().addAll(topBar(chatPage, netPage), pages);
        root.getStyleClass().add("app");
        if (light) root.getStyleClass().add("light");
        say("Ready.", "Press Run demo, or connect any of the four clients.");

        Scene scene = new Scene(root, 1440, 960);
        scene.getStylesheets().add("data:text/css;base64,"
                + Base64.getEncoder().encodeToString(css(ui, mono).getBytes(StandardCharsets.UTF_8)));

        new AnimationTimer() {                     // the simulated clock
            long last = -1;
            String shown = "";
            @Override public void handle(long now) {
                if (last > 0 && !TwoPageCore.paused) simMs += Math.min(60, (now - last) / 1e6);
                last = now;
                String s = String.format(Locale.ROOT, "%.1fs", simMs / 1000);
                if (!s.equals(shown)) { cTime.setText(s); shown = s; }
            }
        }.start();

        stage.setTitle("Chat + Network Simulator  (server on 127.0.0.1:" + server.port() + ")");
        stage.setScene(scene);
        stage.setMinWidth(1180);
        stage.setMinHeight(760);
        stage.show();
        stage.setOnCloseRequest(e -> { Platform.exit(); System.exit(0); });
    }

    private static boolean systemPrefersLight() {
        try { return Platform.getPreferences().getColorScheme() == javafx.application.ColorScheme.LIGHT; }
        catch (Throwable t) { return false; }      // JavaFX before 22: no colour-scheme preference, start dark
    }

    // =====================================================================
    //  top bar
    // =====================================================================
    private Node topBar(Node chatPage, Node netPage) {
        Group ico = new Group(new Circle(4, 10, 2), new Circle(16, 10, 2), new Circle(10, 4, 2),
                new Line(6, 10, 14, 10), new Line(5.4, 8.6, 8.6, 5.4), new Line(14.6, 8.6, 11.4, 5.4));
        ico.getChildren().forEach(n -> n.getStyleClass().add("mark-ico"));
        StackPane mark = new StackPane(ico);
        mark.getStyleClass().add("mark");
        VBox titles = new VBox(2, label("Chat room + network inspector", "h1"), label("TYPE|SENDER|LENGTH|PAYLOAD", "tagline"));
        titles.setAlignment(Pos.CENTER_LEFT);
        HBox brand = new HBox(12, mark, titles);
        brand.setAlignment(Pos.CENTER_LEFT);
        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);
        lostBox = counter("lost", cLost);
        HBox counters = new HBox(8, counter("clock", cTime), counter("sent", cSent), lostBox, counter("retx", cRetx));
        Button theme = btn(light ? "Dark" : "Light");
        theme.setOnAction(e -> {
            light = !light;
            if (light) root.getStyleClass().add("light"); else root.getStyleClass().remove("light");
            theme.setText(light ? "Dark" : "Light");
            drawGrid();
        });
        Button demo = btn("▶  Run demo", "primary");
        demo.setOnAction(e -> runDemo(demo));
        Button tChat = btn("Chat room", "tab", "sel"), tNet = btn("Network", "tab");
        tChat.setOnAction(e -> {
            chatPage.setVisible(true); netPage.setVisible(false);
            if (!tChat.getStyleClass().contains("sel")) tChat.getStyleClass().add("sel");
            tNet.getStyleClass().remove("sel");
        });
        tNet.setOnAction(e -> {
            netPage.setVisible(true); chatPage.setVisible(false);
            if (!tNet.getStyleClass().contains("sel")) tNet.getStyleClass().add("sel");
            tChat.getStyleClass().remove("sel");
        });
        HBox tabs = new HBox(4, tChat, tNet);
        tabs.setAlignment(Pos.CENTER_LEFT);
        HBox top = new HBox(16, brand, tabs, spacer, counters, theme, demo);
        top.setAlignment(Pos.CENTER_LEFT);
        return top;
    }

    private static HBox counter(String k, Label v) {
        v.getStyleClass().add("cv");
        HBox b = new HBox(6, label(k, "ck"), v);
        b.getStyleClass().add("counter");
        b.setAlignment(Pos.BASELINE_LEFT);
        return b;
    }

    private void updStats() {
        cSent.setText(String.valueOf(sent));
        cLost.setText(String.valueOf(lost));
        cRetx.setText(String.valueOf(retx));
        if (lost > 0 && !lostBox.getStyleClass().contains("bad")) lostBox.getStyleClass().add("bad");
    }

    private void say(String bold, String rest) {
        Text b = new Text(bold);
        b.getStyleClass().add("narr-b");
        Text n = new Text(rest == null || rest.isEmpty() ? "" : "  " + rest);
        n.getStyleClass().add("narr-n");
        narr.getChildren().setAll(b, n);
    }

    // =====================================================================
    //  network panel
    // =====================================================================
    private static boolean onLeft(String id) { return id.equals("A") || id.equals("C"); }
    private static boolean topRow(String id) { return id.equals("A") || id.equals("B"); }
    private static double cx(String id) { return onLeft(id) ? 70 : 730; }
    private static double cy(String id) { return topRow(id) ? 128 : 318; }
    private static double[] cEdge(String id) { return new double[]{onLeft(id) ? 106 : 694, cy(id)}; }
    private static double[] sEdge(String id) { return new double[]{onLeft(id) ? 240 : 560, cy(id)}; }
    private static double[] threadPos(String id) { return new double[]{onLeft(id) ? 325 : 475, topRow(id) ? 88 : 136}; }
    private static double[] slotPos(int i) { return new double[]{288 + 56 * i, 212}; }
    private static double[] ep(String x, String toward) { return x.equals("S") ? sEdge(toward) : cEdge(x); }
    private static boolean known(String x) { return "S".equals(x) || CL.contains(x); }

    /** Where a server-internal hop starts or ends; null for an unknown client id. */
    private double[] spot(String name, boolean from) {
        if (name.equals("bc")) return BC;
        if (name.equals("slot")) return slotPos(from ? 0 : Math.min(qLen, 4));
        String[] p = name.split(":");
        if (p.length < 2 || !CL.contains(p[1])) return null;
        return p[0].equals("edge") ? sEdge(p[1]) : threadPos(p[1]);
    }

    private void buildScene() {
        sc.setMinSize(W, H); sc.setPrefSize(W, H); sc.setMaxSize(W, H);
        ObservableList<Node> k = sc.getChildren();
        for (String id : CL) {
            double[] c = cEdge(id), s = sEdge(id);
            Line rail = new Line(c[0], c[1], s[0], s[1]);
            rail.getStyleClass().add("rail");
            Line l = new Line(c[0], c[1], s[0], s[1]);
            k.addAll(rail, l);
            links.put(id, l);
            Timeline t = new Timeline(new KeyFrame(Duration.ZERO, new KeyValue(l.strokeDashOffsetProperty(), 13)),
                    new KeyFrame(Duration.millis(800), new KeyValue(l.strokeDashOffsetProperty(), 0)));
            t.setCycleCount(Animation.INDEFINITE);
            march.put(id, t);
            Text x = txt(k, (c[0] + s[0]) / 2, c[1] + 6, "✕", .5, "cross");
            x.setVisible(false);
            cross.put(id, x);
        }
        k.add(rect(240, 28, 320, 384, 16, "srv"));
        txt(k, 260, 56, "SERVER", 0, "s-eyebrow");
        txt(k, 540, 56, "ServerSocket(" + server.port() + ")", 1, "s-mute");
        for (String id : CL) {
            double[] p = threadPos(id);
            Group g = new Group();
            Rectangle r = rect(p[0] - 65, p[1] - 20, 130, 40, 9, "box");
            g.getChildren().add(r);
            txt(g.getChildren(), p[0], p[1] - 3, "Thread-" + id, .5, "s-text", "s-bold");
            threadSt.put(id, txt(g.getChildren(), p[0], p[1] + 12, "", .5, "s-mute"));
            threadG.put(id, g);
            threadBox.put(id, r);
            k.add(g);
            setThread(id, "none", "not running");
        }
        txt(k, 260, 176, "INBOX QUEUE", 0, "s-eyebrow");
        txt(k, 540, 176, "BlockingQueue", 1, "s-mute");
        for (int i = 0; i < 5; i++) {
            double[] p = slotPos(i);
            k.add(rect(p[0] - 24, p[1] - 18, 48, 36, 7, "slot"));
            slotT[i] = txt(k, p[0], p[1] + 3.5, "", .5, "slot-t");
        }
        bcG = new Group(rect(300, 262, 200, 56, 10, "box"));
        txt(bcG.getChildren(), 400, 286, "Broadcaster", .5, "s-text", "s-bold");
        bcSt = txt(bcG.getChildren(), 400, 304, "idle", .5, "s-mute");
        bcG.getStyleClass().add("bc");
        accG = new Group(rect(260, 344, 280, 48, 10, "box"));
        txt(accG.getChildren(), 400, 364, "accept() loop", .5, "s-text", "s-bold");
        txt(accG.getChildren(), 400, 380, "one new thread per connection", .5, "s-mute");
        k.addAll(bcG, accG);
        for (String id : CL) {
            double x = cx(id), y = cy(id);
            Rectangle n = rect(x - 36, y - 36, 72, 72, 18, "node");
            k.add(n);
            nodes.put(id, n);
            txt(k, x, y + 10, id, .5, "s-letter");
            Circle d = new Circle(x + 30, y - 30, 7);
            k.add(d);
            dots.put(id, d);
            txt(k, x, y + 56, "Client " + id, .5, "s-nm");
            nodeTxt.put(id, txt(k, x, y + 72, "", .5, "s-mute"));
            setLink(id, "idle");
        }
        k.add(pk);
    }

    private Node netPanel() {
        Scale scale = new Scale(1, 1, 0, 0);
        sc.getTransforms().add(scale);
        StackPane area = new StackPane(grid, new Group(sc));
        area.setMinSize(0, 220);
        area.setPrefSize(400, H);
        grid.setManaged(false);
        grid.widthProperty().bind(area.widthProperty());
        grid.heightProperty().bind(area.heightProperty());
        grid.widthProperty().addListener(o -> drawGrid());
        grid.heightProperty().addListener(o -> drawGrid());
        Runnable fit = () -> {
            double f = Math.min(area.getWidth() / W, area.getHeight() / H);
            scale.setX(f); scale.setY(f);
        };
        area.widthProperty().addListener(o -> fit.run());
        area.heightProperty().addListener(o -> fit.run());
        VBox.setVgrow(area, Priority.ALWAYS);

        HBox now = new HBox(12, label("NOW", "eyebrow"), narr);
        now.getStyleClass().add("now");
        HBox.setHgrow(narr, Priority.ALWAYS);
        narr.setMinWidth(0);

        FlowPane legend = new FlowPane(6, 6);
        for (String t : List.of("HELLO", "WELCOME", "JOIN", "MSG", "ACK", "PING", "LEAVE"))
            legend.getChildren().add(label(t, "chip", "bg-" + tok(t)));
        legend.getChildren().add(label("SYN / ACK · OS-level, illustrative", "chip", "chip-tcp"));
        legend.getStyleClass().add("legend");

        // ---- transport: playback, latency, loss, TCP overlay ----
        ToggleButton pause = new ToggleButton("Pause");
        pause.getStyleClass().setAll("btn", "sm");
        pause.selectedProperty().addListener((o, a, v) -> {
            TwoPageCore.paused = v;
            for (Animation an : new ArrayList<>(running)) { if (v) an.pause(); else an.play(); }
            pause.setText(v ? "Resume" : "Pause");
        });
        Switch stepSw = new Switch("Step-by-step", false);
        stepSw.on.addListener((o, a, v) -> {
            TwoPageCore.stepMode = v;
            if (v) TwoPageCore.STEP.drainPermits(); else TwoPageCore.STEP.release(1000);   // RELEASED events then empty stepWaits
        });
        stepBtn.setDisable(true);
        stepBtn.setOnAction(e -> TwoPageCore.STEP.release());

        Slider lat = new Slider(80, 2000, 600);
        Label latV = label("600 ms", "val");
        lat.valueProperty().addListener((o, a, v) -> {
            int ms = (int) Math.round(v.doubleValue() / 20) * 20;
            TwoPageCore.latencyMs = ms;
            latV.setText(ms + " ms");
        });
        Switch lossSw = new Switch("Drop packets", false);
        lossSw.on.addListener((o, a, v) -> TwoPageCore.lossOn = v);
        Slider rate = new Slider(10, 70, 30);
        Label rateV = label("30%", "val");
        rate.valueProperty().addListener((o, a, v) -> {
            int r = (int) Math.round(v.doubleValue() / 5) * 5;
            TwoPageCore.lossRate = r / 100.0;
            rateV.setText(r + "%");
        });
        Switch tcp = new Switch("Show TCP handshake", true);
        tcp.on.addListener((o, a, v) -> tcpOverlay = v);

        FlowPane transport = new FlowPane(24, 12,
                grp("PLAYBACK", pause, stepSw, stepBtn), grp("LATENCY", lat, latV),
                grp("LOSS", lossSw, rate, rateV), grp(null, tcp));
        transport.getStyleClass().add("transport");

        VBox net = new VBox(area, now, legend, transport);
        net.getStyleClass().addAll("panel", "net");
        net.setMinWidth(480);
        HBox.setHgrow(net, Priority.ALWAYS);
        roundClip(net);
        return net;
    }

    private static HBox grp(String title, Node... items) {
        HBox g = new HBox(12);
        g.setAlignment(Pos.CENTER_LEFT);
        if (title != null) g.getChildren().add(label(title, "eyebrow", "grp-t"));
        g.getChildren().addAll(items);
        return g;
    }

    private static void roundClip(Region r) {
        Rectangle clip = new Rectangle();
        clip.setArcWidth(24); clip.setArcHeight(24);
        clip.widthProperty().bind(r.widthProperty());
        clip.heightProperty().bind(r.heightProperty());
        r.setClip(clip);
    }

    private void drawGrid() {
        GraphicsContext g = grid.getGraphicsContext2D();
        double w = grid.getWidth(), h = grid.getHeight();
        g.clearRect(0, 0, w, h);
        g.setFill(Color.web((light ? LIGHT : DARK).get("grid")));
        for (double x = 0; x < w; x += 20)
            for (double y = 0; y < h; y += 20) g.fillOval(x, y, 2, 2);
    }

    // ---------------- scene state ----------------
    private void setLink(String id, String st) {
        Line l = links.get(id);
        l.getStyleClass().setAll("link", st);
        Timeline m = march.get(id);
        switch (st) {
            case "connecting" -> { l.getStrokeDashArray().setAll(7.0, 6.0); m.play(); }
            case "up" -> l.getStrokeDashArray().clear();
            case "down" -> l.getStrokeDashArray().setAll(22.0, 86.0);
            default -> l.getStrokeDashArray().setAll(2.0, 7.0);
        }
        if (!st.equals("connecting")) { m.stop(); l.setStrokeDashOffset(0); }
        cross.get(id).setVisible(st.equals("down"));
        nodes.get(id).getStyleClass().setAll("node", st);
        dots.get(id).getStyleClass().setAll("dot", st);
        nodeTxt.get(id).setText(switch (st) {
            case "connecting" -> "handshaking…"; case "up" -> "connected"; case "down" -> "disconnected";
            default -> "not connected"; });
    }

    private void setThread(String id, String st, String text) {
        threadG.get(id).getStyleClass().setAll("thread", st);
        if (st.equals("none")) threadBox.get(id).getStrokeDashArray().setAll(4.0, 4.0);
        else threadBox.get(id).getStrokeDashArray().clear();
        threadSt.get(id).setText(text);
        threadState.put(id, st);
    }

    /** The server thread is writing to its socket for a moment. */
    private void pulse(String id, String text) {
        setThread(id, "busy", text);
        PauseTransition pt = new PauseTransition(Duration.millis(Math.max(300, TwoPageCore.latencyMs)));
        play(pt, () -> { if (threadSt.get(id).getText().equals(text)) setThread(id, "idle", "blocked in read()"); });
    }

    private void flash(Group g) {
        if (!g.getStyleClass().contains("flash")) g.getStyleClass().add("flash");
        PauseTransition pt = new PauseTransition(Duration.millis(700));
        pt.setOnFinished(e -> g.getStyleClass().remove("flash"));
        pt.play();
    }

    private void renderQueue(String csv) {
        String[] types = csv.isEmpty() ? new String[0] : csv.split(",");
        qLen = types.length;
        for (int i = 0; i < 5; i++) slotT[i].setText(i < types.length ? types[i] : "");
        if (types.length > 5) slotT[4].setText("+" + (types.length - 4));
    }

    // ---------------- packets ----------------
    private Group makePkt(String type) {
        String text = TwoPageCore.label(type);
        double w = 16 + text.length() * 6.4;
        Rectangle r = rect(-w / 2, -10, w, 20, 6, "pkt-r");
        Group g = new Group(r);
        if (isTcp(type)) { g.getStyleClass().add("pkt-tcp"); r.getStrokeDashArray().setAll(3.0, 2.0); }
        else r.getStyleClass().add("fill-" + tok(type));
        txt(g.getChildren(), 0, 3.5, text, .5, "pkt-t");
        g.setMouseTransparent(true);
        return g;
    }

    /** Plays an animation that pauses with the simulation and counts as "in flight". */
    private void play(Animation a, Runnable after) {
        running.add(a);
        inFlight++;
        a.setOnFinished(e -> {
            running.remove(a);
            inFlight--;
            if (after != null) after.run();
        });
        a.play();
        if (TwoPageCore.paused) a.pause();
    }

    private void wire(String from, String to, String type, boolean drop, Runnable done) {
        if (!known(from) || !known(to) || from.equals(to)) { done.run(); return; }
        double[] a = ep(from, to), b = ep(to, from);
        Group g = makePkt(type);
        g.setTranslateX(a[0]); g.setTranslateY(a[1]);
        pk.getChildren().add(g);
        double stop = drop ? 0.35 + Math.random() * 0.35 : 1;
        TranslateTransition tt = new TranslateTransition(Duration.millis(Math.max(1, TwoPageCore.latencyMs * stop)), g);
        tt.setToX(a[0] + (b[0] - a[0]) * stop);
        tt.setToY(a[1] + (b[1] - a[1]) * stop);
        tt.setInterpolator(Interpolator.LINEAR);
        play(tt, () -> {
            done.run();
            if (!drop) { pk.getChildren().remove(g); return; }
            g.setOpacity(0.5);
            txt(g.getChildren(), 0, -15, "✕", .5, "xmark");
            play(new PauseTransition(Duration.millis(500)), () -> pk.getChildren().remove(g));
        });
    }

    private void internal(double[] a, double[] b, String type) {
        Group g = makePkt(type);
        g.setTranslateX(a[0]); g.setTranslateY(a[1]);
        pk.getChildren().add(g);
        TranslateTransition tt = new TranslateTransition(Duration.millis(TwoPageCore.hopMs()), g);
        tt.setToX(b[0]); tt.setToY(b[1]);
        tt.setInterpolator(Interpolator.EASE_BOTH);
        play(tt, () -> pk.getChildren().remove(g));
    }

    // ---------------- events from the core ----------------
    private void onEvent(TwoPageCore.NetEvent e) {
        switch (e.kind()) {
            case "SEND", "DROP" -> onPacket(e);
            case "INTERNAL" -> {
                String[] n = e.note().split("\n", 2);
                say(n[0], n.length > 1 ? n[1] : "");
                double[] a = spot(e.from(), true), b = spot(e.to(), false);
                if (a != null && b != null) internal(a, b, e.pkt().type());
            }
            case "STATE" -> {
                if (!nodes.containsKey(e.from())) return;
                setLink(e.from(), e.note());
                panes.get(e.from()).setState(e.note());
            }
            case "THREAD" -> {
                if (!threadG.containsKey(e.to())) return;
                String[] n = e.note().split(":", 2);
                setThread(e.to(), n[0], n.length > 1 ? n[1] : "");
            }
            case "QUEUE" -> renderQueue(e.note());
            case "BROADCAST" -> {
                String[] n = e.note().split(":", 2);
                bcG.getStyleClass().setAll("bc", n[0]);
                bcSt.setText(n.length > 1 ? n[1] : "");
            }
            case "ACCEPT" -> {
                flash(accG);
                say("Server: accept() returned a new Socket.", "The accept loop hands the connection to a freshly started thread.");
            }
            case "SAY" -> {
                String[] n = e.note().split("\n", 2);
                say(n[0], n.length > 1 ? n[1] : "");
            }
            // Several packets can wait at once (e.g. server -> B and server -> A): keep Step enabled until all are released.
            case "WAITING" -> { stepWaits.addLast(e.note()); updStep(); }
            case "RELEASED" -> { stepWaits.remove(e.note()); updStep(); }
            default -> { }
        }
    }

    private void onPacket(TwoPageCore.NetEvent e) {
        boolean drop = e.kind().equals("DROP");
        TwoPageCore.Packet p = e.pkt();
        int attempt = 1;
        try { attempt = Integer.parseInt(e.note().replace("attempt", "").trim()); } catch (NumberFormatException ignored) { }
        Row r = new Row(simMs / 1000, e.from(), e.to(), p, attempt - 1);
        sent++;
        if (r.retx > 0) retx++;
        updStats();
        table.getItems().add(r);
        table.scrollTo(table.getItems().size() - 1);
        ladAdd(r);
        say(r.title(), drop ? "Lost on the wire. The sender hears nothing back, waits one timeout, then retransmits."
                : NOTE.getOrDefault(r.tcp ? "TCP" : p.type(), ""));
        if ("S".equals(e.from()) && "idle".equals(threadState.get(e.to()))) pulse(e.to(), "write(" + r.label() + ")");
        wire(e.from(), e.to(), p.type(), drop, () -> {
            if (drop) { lost++; updStats(); r.status.set("LOST ✕"); r.markLost.run(); }
            else r.status.set("delivered");
        });
    }

    private void updStep() {
        int n = stepWaits.size();
        stepBtn.setDisable(n == 0);
        stepBtn.setText(n == 0 ? "Step" : "Step  (" + n + ")");
        stepBtn.setTooltip(n == 0 ? null : new Tooltip("Next: " + stepWaits.peekFirst()));
        if (TwoPageCore.stepMode && n > 0) say("Next: " + stepWaits.peekFirst(), "Press Step to run it.");
    }

    // =====================================================================
    //  dock: packet log + sequence diagram, and the packet inspector
    // =====================================================================
    private Node dock() {
        Button tLog = btn("Packet log", "tab"), tSeq = btn("Sequence diagram", "tab");
        tLog.getStyleClass().add("sel");
        HBox tabs = new HBox(2, tLog, tSeq);
        Button csv = btn("Copy as CSV", "sm"), clear = btn("Clear", "sm");
        csv.setTooltip(new Tooltip("Copy the packet log as CSV"));
        Region sp = new Region();
        HBox.setHgrow(sp, Priority.ALWAYS);
        HBox act = new HBox(6, csv, clear);
        act.setAlignment(Pos.CENTER_RIGHT);
        HBox head = new HBox(12, tabs, sp, act);
        head.getStyleClass().add("dhead");
        head.setAlignment(Pos.CENTER_LEFT);

        buildTable();
        buildLadder();
        ladScroll.setVisible(false);
        StackPane body = new StackPane(table, ladScroll);
        VBox.setVgrow(body, Priority.ALWAYS);

        tLog.setOnAction(e -> {
            tLog.getStyleClass().add("sel"); tSeq.getStyleClass().remove("sel");
            table.setVisible(true); ladScroll.setVisible(false);
        });
        tSeq.setOnAction(e -> {
            tSeq.getStyleClass().add("sel"); tLog.getStyleClass().remove("sel");
            table.setVisible(false); ladScroll.setVisible(true);
        });
        csv.setOnAction(e -> {
            StringBuilder b = new StringBuilder("time_s,source,dest,type,size_bytes,wire,status\n");
            for (Row r : table.getItems())
                b.append(String.join(",", q(r.time.replace("s", "")), q(TwoPageCore.name(r.from)), q(TwoPageCore.name(r.to)), q(r.label()),
                        q(String.valueOf(r.size())), q(r.wire()), q(r.status.get()))).append('\n');
            ClipboardContent c = new ClipboardContent();
            c.putString(b.toString());
            Clipboard.getSystemClipboard().setContent(c);
            csv.setText("Copied");
            PauseTransition pt = new PauseTransition(Duration.millis(1500));
            pt.setOnFinished(x -> csv.setText("Copy as CSV"));
            pt.play();
        });
        clear.setOnAction(e -> { table.getItems().clear(); ladInit(); hint(); });

        VBox d = new VBox(head, body);
        d.getStyleClass().addAll("panel", "dock");
        d.setMinWidth(0);
        HBox.setHgrow(d, Priority.ALWAYS);
        roundClip(d);
        return d;
    }

    private static String q(String v) { return "\"" + v.replace("\"", "\"\"") + "\""; }

    private Node inspector() {
        HBox head = new HBox(label("PACKET INSPECTOR", "eyebrow"));
        head.getStyleClass().add("ihead");
        head.setAlignment(Pos.CENTER_LEFT);
        ib.getStyleClass().add("ib");
        hint();
        ScrollPane s = new ScrollPane(ib);
        s.setFitToWidth(true);
        s.setHbarPolicy(ScrollPane.ScrollBarPolicy.NEVER);
        VBox.setVgrow(s, Priority.ALWAYS);
        VBox v = new VBox(head, s);
        v.getStyleClass().addAll("panel", "insp");
        v.setMinWidth(340); v.setPrefWidth(340); v.setMaxWidth(340);
        roundClip(v);
        return v;
    }

    private void buildTable() {
        table.getStyleClass().add("log-table");
        table.setPlaceholder(label("No packets yet. Run the demo or connect a client.", "empty"));
        table.getColumns().add(col("TIME", 72, r -> label(r.time, "cell-t")));
        table.getColumns().add(col("SOURCE", 84, r -> label(TwoPageCore.name(r.from), "cell-t")));
        table.getColumns().add(col("DEST", 84, r -> label(TwoPageCore.name(r.to), "cell-t")));
        table.getColumns().add(col("TYPE", 124, r -> label(r.label() + (r.retx > 0 ? " ↻" + r.retx : ""),
                "chip", r.tcp ? "chip-tcp" : "bg-" + tok(r.pkt.type()))));
        table.getColumns().add(col("SIZE", 64, r -> label(r.size() + " B", "cell-t")));
        TableColumn<Row, Row> wire = col("WIRE FORMAT", 380, r -> {
            Label l = label(r.wire(), "cell-wire");
            l.setTooltip(new Tooltip(r.wire()));
            return l;
        });
        wire.prefWidthProperty().bind(Bindings.max(300, table.widthProperty().subtract(72 + 84 + 84 + 124 + 64 + 112 + 18)));
        table.getColumns().add(wire);
        TableColumn<Row, String> st = new TableColumn<>("STATUS");
        st.setCellValueFactory(d -> d.getValue().status);
        st.setCellFactory(x -> new TableCell<>() {
            @Override protected void updateItem(String s, boolean empty) {
                super.updateItem(s, empty);
                setText(null);
                setGraphic(empty || s == null ? null
                        : label(s, s.startsWith("LOST") ? "st-lost" : s.equals("delivered") ? "st-ok" : "st-fly"));
            }
        });
        st.setPrefWidth(112);
        st.setSortable(false);
        st.setReorderable(false);
        table.getColumns().add(st);
        table.getSelectionModel().selectedItemProperty().addListener((o, a, r) -> { if (r != null) inspect(r); });
    }

    private static TableColumn<Row, Row> col(String title, double w, Function<Row, Node> view) {
        TableColumn<Row, Row> c = new TableColumn<>(title);
        c.setCellValueFactory(d -> new ReadOnlyObjectWrapper<>(d.getValue()));
        c.setCellFactory(x -> new TableCell<>() {
            @Override protected void updateItem(Row r, boolean empty) {
                super.updateItem(r, empty);
                setText(null);
                setGraphic(empty || r == null ? null : view.apply(r));
            }
        });
        c.setPrefWidth(w);
        c.setSortable(false);
        c.setReorderable(false);
        return c;
    }

    // ---------------- sequence (ladder) diagram ----------------
    private void buildLadder() {
        lad.setMinWidth(640); lad.setPrefWidth(640); lad.setMaxWidth(640);
        StackPane wrap = new StackPane(lad);
        wrap.setAlignment(Pos.TOP_CENTER);
        wrap.getStyleClass().add("lad-wrap");
        ladScroll.setContent(wrap);
        ladScroll.setFitToWidth(true);
        ladInit();
    }

    private void ladInit() {
        ladGen++;
        lad.getChildren().clear();
        life.clear();
        ladRows = 0;
        for (String k : List.of("A", "C", "S", "B", "D")) {
            Line l = new Line(LX.get(k), 30, LX.get(k), 36);
            l.getStyleClass().add("lad-life");
            lad.getChildren().add(l);
            life.put(k, l);
            txt(lad.getChildren(), LX.get(k), 16, TwoPageCore.name(k), .5, "lad-name");
        }
        lad.setMinHeight(40);
        lad.setPrefHeight(40);
    }

    private void ladAdd(Row r) {
        if (!LX.containsKey(r.from) || !LX.containsKey(r.to)) return;
        double y = 44 + ladRows * 24;
        ladRows++;
        double h = 44 + ladRows * 24;
        lad.setMinHeight(h);
        lad.setPrefHeight(h);
        life.values().forEach(l -> l.setEndY(h - 8));
        double x1 = LX.get(r.from), x2 = LX.get(r.to), dir = Math.signum(x2 - x1);
        String t = r.tcp ? "fg3" : tok(r.pkt.type());
        Line ln = new Line(x1, y, x2 - dir * 6, y);
        ln.getStyleClass().addAll("lad-ln", "stroke-" + t);
        if (r.tcp) ln.getStrokeDashArray().setAll(4.0, 3.0);
        Polygon hd = new Polygon(x2, y, x2 - dir * 8, y - 4, x2 - dir * 8, y + 4);
        hd.getStyleClass().addAll("lad-hd", "fill-" + t);
        lad.getChildren().addAll(ln, hd);
        Text lbl = txt(lad.getChildren(), (x1 + x2) / 2, y - 5, r.label() + (r.retx > 0 ? " ↻" + r.retx : ""), .5, "lad-lbl");
        txt(lad.getChildren(), 4, y + 4, String.format(Locale.ROOT, "%.1fs", r.simS), 0, "lad-t");
        int gen = ladGen;
        r.markLost = () -> {
            if (gen != ladGen) return;             // the diagram was cleared meanwhile
            double mx = x1 + (x2 - x1) * 0.55;
            ln.setEndX(mx);
            ln.getStyleClass().setAll("lad-ln", "stroke-err");
            ln.getStrokeDashArray().setAll(4.0, 3.0);
            lad.getChildren().remove(hd);
            lbl.getStyleClass().add("lad-lost");
            txt(lad.getChildren(), mx + dir * 8, y + 5, "✕", .5, "lad-x");
        };
        Platform.runLater(() -> ladScroll.setVvalue(1.0));
    }

    // ---------------- packet inspector ----------------
    private void hint() {
        ib.getChildren().setAll(wrapLabel("Select a row in the packet log to see its fields, size and purpose.", "ib-p"));
    }

    private void inspect(Row r) {
        ib.getChildren().setAll(wrapLabel(r.title(), "ttl"));
        if (r.tcp) {
            ib.getChildren().add(wrapLabel("Part of the real TCP three-way handshake. The operating system does this inside "
                    + "new Socket(); Java never sees these packets, so this is an explanatory overlay.", "ib-p"));
            return;
        }
        TwoPageCore.Packet p = r.pkt;
        String len = String.valueOf(p.payload().getBytes(StandardCharsets.UTF_8).length);
        String[][] parts = {{"TYPE", p.type()}, {"SENDER", p.sender()}, {"LENGTH", len},
                {"PAYLOAD", p.payload().isEmpty() ? "(empty)" : p.payload()}};
        FlowPane fp = new FlowPane(-1, -1);
        for (int i = 0; i < parts.length; i++) {
            Label v = label((i > 0 ? "|" : "") + parts[i][1], "part-v");
            v.setWrapText(true);
            VBox b = new VBox(2, label(parts[i][0], "part-k"), v);
            b.getStyleClass().add("part");
            b.setMaxWidth(290);
            if (i == 0) b.getStyleClass().addAll("ty", "first", "bg-" + tok(p.type()));
            if (i == parts.length - 1) b.getStyleClass().add("last");
            fp.getChildren().add(b);
        }
        GridPane g = new GridPane();
        g.setHgap(10); g.setVgap(6);
        String[][] rows = {{"Size", r.size() + " bytes (" + (r.size() - 1) + " text + 1 newline)"},
                {"Payload", len + " bytes UTF-8"}, {"Frame", "one line ended by \\n; readLine() splits on it"}};
        for (int i = 0; i < rows.length; i++) {
            Label k = label(rows[i][0], "fld-k");
            k.setMinWidth(64);
            g.addRow(i, k, wrapLabel(rows[i][1], "fld-v"));
        }
        ib.getChildren().addAll(fp, g, wrapLabel(HELP.getOrDefault(p.type(), ""), "ib-p"));
    }

    // =====================================================================
    //  scripted demo
    // =====================================================================
    private void runDemo(Button demoBtn) {
        demoBtn.setDisable(true);                  // one demo at a time
        Thread t = new Thread(() -> {
            try {
                Platform.runLater(() -> say("Four clients connect at once.",
                        "The accept() loop starts one thread per connection, so the handshakes run side by side."));
                for (String id : CL) {                 // staggered a little, but overlapping
                    TwoPageCore.Client c = clients.get(id);
                    if (!c.up) { c.connect(server.port(), tcpOverlay); TwoPageCore.sleepSim(350); }
                }
                settle();
                type("A", "Hi everyone, A here!"); settle();
                type("C", "Hey A, C here."); settle();
                type("D", "D here too. Hello all!"); settle();
                Platform.runLater(() -> panes.get("B").ping()); settle();
                clients.get("B").disconnect(); settle();
                type("A", "B left, still three of us."); settle();
                Platform.runLater(() -> say("Demo finished.",
                        "Try packet loss, a higher latency, step-by-step mode, or press Crash on a connected client."));
            } catch (InterruptedException ignored) {
            } finally {
                Platform.runLater(() -> demoBtn.setDisable(false));
            }
        }, "demo");
        t.setDaemon(true);
        t.start();
    }

    private void type(String id, String text) {
        Platform.runLater(() -> { panes.get(id).input.setText(text); panes.get(id).sendText(); });
    }

    /** Waits until the network has been quiet for half a (simulated) second. */
    private void settle() throws InterruptedException {
        int quiet = 0;
        while (quiet < 5) {
            TwoPageCore.sleepSim(100);
            quiet = TwoPageCore.PENDING.get() > 0 || inFlight > 0 ? 0 : quiet + 1;
        }
    }

    // =====================================================================
    //  stylesheet (tokens: primitive -> semantic -> component; colour carries meaning only)
    // =====================================================================
    private static String css(String ui, String mono) {
        StringBuilder b = new StringBuilder();
        b.append(".root{").append(vars(DARK)).append("}\n.root.light{").append(vars(LIGHT)).append("}\n");
        for (String t : List.of("msg", "join", "hello", "ack", "ping", "leave", "fg3", "err", "ok"))
            b.append(".fill-").append(t).append("{-fx-fill:t-").append(t).append(";}")
             .append(".stroke-").append(t).append("{-fx-stroke:t-").append(t).append(";}")
             .append(".chip.bg-").append(t).append(",.part.bg-").append(t).append("{-fx-background-color:t-").append(t).append(";}\n");
        b.append(STYLE.replace("$UI", ui).replace("$MONO", mono));
        return b.toString();
    }

    private static String vars(Map<String, String> m) {
        StringBuilder b = new StringBuilder();
        m.forEach((k, v) -> b.append("t-").append(k).append(':').append(v).append(';'));
        b.append("-fx-base:").append(m.get("raised")).append(';')
         .append("-fx-background:").append(m.get("bg")).append(';')
         .append("-fx-control-inner-background:").append(m.get("field")).append(';')
         .append("-fx-accent:").append(m.get("msg")).append(';')
         .append("-fx-focus-color:").append(m.get("msg")).append(';')
         .append("-fx-faint-focus-color:transparent;")
         .append("-fx-text-base-color:").append(m.get("fg")).append(';')
         .append("-fx-text-background-color:").append(m.get("fg")).append(';')
         .append("-fx-text-inner-color:").append(m.get("fg")).append(';')
         .append("-fx-prompt-text-fill:").append(m.get("fg3")).append(';');
        return b.toString();
    }

    private static final String STYLE = """
        .root { -fx-font-family: "$UI"; -fx-font-size: 14px; -fx-background-color: t-bg; }
        .app { -fx-padding: 16 24 24 24; }
        .label { -fx-text-fill: t-fg; }
        .panel { -fx-background-color: t-panel; -fx-background-radius: 12; -fx-border-color: t-lsoft; -fx-border-radius: 12; }
        .eyebrow { -fx-font-size: 11px; -fx-font-weight: bold; -fx-text-fill: t-fg3; }
        .tooltip { -fx-background-color: t-raised; -fx-text-fill: t-fg; -fx-font-size: 12px; -fx-background-radius: 6; }

        /* top bar */
        .mark { -fx-background-color: t-raised; -fx-background-radius: 8; -fx-border-color: t-line; -fx-border-radius: 8;
                -fx-min-width: 34; -fx-min-height: 34; -fx-max-width: 34; -fx-max-height: 34; }
        .mark-ico { -fx-stroke: t-fg; -fx-fill: transparent; -fx-stroke-width: 1.6; -fx-stroke-line-cap: round; }
        .h1 { -fx-font-size: 16px; -fx-font-weight: bold; }
        .tagline { -fx-font-family: "$MONO"; -fx-font-size: 12px; -fx-text-fill: t-fg3; }
        .counter { -fx-background-color: t-panel; -fx-background-radius: 8; -fx-border-color: t-lsoft; -fx-border-radius: 8; -fx-padding: 5 10 5 10; }
        .ck { -fx-font-family: "$MONO"; -fx-font-size: 12px; -fx-text-fill: t-fg3; }
        .cv { -fx-font-family: "$MONO"; -fx-font-size: 12px; -fx-font-weight: bold; -fx-text-fill: t-fg; -fx-min-width: 18; -fx-alignment: center-right; }
        .counter.bad .cv { -fx-text-fill: t-err; }

        /* buttons */
        .btn { -fx-background-color: t-raised; -fx-background-radius: 8; -fx-background-insets: 0; -fx-border-color: t-line; -fx-border-radius: 8;
               -fx-text-fill: t-fg; -fx-font-size: 13px; -fx-min-height: 32; -fx-pref-height: 32; -fx-padding: 0 12 0 12; -fx-cursor: hand; }
        .btn:hover { -fx-background-color: t-field; }
        .btn:pressed { -fx-translate-y: 1; }
        .btn:disabled { -fx-opacity: 0.38; }
        .btn:focus-visible { -fx-border-color: t-msg; }
        .btn.sm { -fx-min-height: 28; -fx-pref-height: 28; -fx-padding: 0 10 0 10; -fx-font-size: 12px; }
        .btn.primary { -fx-background-color: t-fg; -fx-text-fill: t-bg; -fx-border-color: transparent; -fx-font-weight: bold; }
        .btn.primary:hover { -fx-opacity: 0.9; }
        .btn.danger { -fx-text-fill: t-err; }
        .btn:selected { -fx-background-color: t-field; -fx-border-color: t-fg3; }

        /* switch */
        .sw { -fx-cursor: hand; }
        .sw .track { -fx-background-color: t-field; -fx-background-radius: 999; -fx-border-color: t-line; -fx-border-radius: 999;
                     -fx-min-width: 30; -fx-pref-width: 30; -fx-max-width: 30; -fx-min-height: 18; -fx-pref-height: 18; -fx-max-height: 18; }
        .sw .thumb { -fx-fill: t-fg3; }
        .sw .lbl { -fx-text-fill: t-fg2; -fx-font-size: 13px; }
        .sw.on .track { -fx-background-color: t-swon; -fx-border-color: t-msg; }
        .sw.on .thumb { -fx-fill: t-fg; }
        .sw.on .lbl { -fx-text-fill: t-fg; }
        .sw:focus-visible .track { -fx-border-color: t-msg; -fx-border-width: 2; }

        /* sliders */
        .slider { -fx-pref-width: 132; -fx-max-width: 132; }
        .slider .track { -fx-background-color: t-field; -fx-background-radius: 4; -fx-background-insets: 0; -fx-padding: 2; }
        .slider .thumb { -fx-background-color: t-panel, t-fg; -fx-background-insets: 0, 2; -fx-background-radius: 999; -fx-padding: 7; -fx-effect: null; }
        .slider:focus-visible .thumb { -fx-background-color: t-msg, t-fg; }
        .val { -fx-font-family: "$MONO"; -fx-font-size: 12px; -fx-text-fill: t-fg2; -fx-min-width: 46; }

        /* chat */
        .chead { -fx-padding: 10 14 10 14; -fx-border-color: transparent transparent t-lsoft transparent; }
        .avatar { -fx-background-color: t-raised; -fx-background-radius: 8; -fx-border-color: t-line; -fx-border-radius: 8;
                  -fx-min-width: 30; -fx-min-height: 30; -fx-max-width: 30; -fx-max-height: 30; }
        .avatar-t { -fx-font-size: 14px; -fx-font-weight: bold; }
        .nm { -fx-font-size: 14px; -fx-font-weight: bold; }
        .pill-t { -fx-font-family: "$MONO"; -fx-font-size: 11px; -fx-text-fill: t-fg3; }
        .pill-dot { -fx-fill: t-fg3; }
        .pill.up .pill-t { -fx-text-fill: t-ok; }          .pill.up .pill-dot { -fx-fill: t-ok; }
        .pill.connecting .pill-t { -fx-text-fill: t-warn; } .pill.connecting .pill-dot { -fx-fill: t-warn; }
        .pill.down .pill-t { -fx-text-fill: t-err; }       .pill.down .pill-dot { -fx-fill: t-err; }
        .msgs { -fx-padding: 10 14 10 14; }
        .msg { -fx-background-color: t-raised; -fx-background-radius: 12 12 12 4; -fx-border-color: t-lsoft; -fx-border-radius: 12 12 12 4; -fx-padding: 7 11 7 11; }
        .msg.me { -fx-background-color: t-bubble; -fx-border-color: t-bubbleline; -fx-background-radius: 12 12 4 12; -fx-border-radius: 12 12 4 12; }
        .who2 { -fx-font-family: "$MONO"; -fx-font-size: 11px; -fx-text-fill: t-fg3; }
        .msg-text { -fx-fill: t-fg; -fx-font-size: 14px; }
        .msg-st { -fx-fill: t-fg3; -fx-font-family: "$MONO"; -fx-font-size: 11px; }
        .sys { -fx-font-family: "$MONO"; -fx-font-size: 11px; -fx-text-fill: t-fg3; -fx-text-alignment: center; -fx-alignment: center; -fx-padding: 2 0 2 0; }
        .cin { -fx-padding: 8 14 8 14; -fx-border-color: t-lsoft transparent transparent transparent; }
        .cin .text-field { -fx-background-color: t-field; -fx-background-radius: 8; -fx-background-insets: 0; -fx-border-color: t-line; -fx-border-radius: 8;
                           -fx-pref-height: 34; -fx-min-height: 34; -fx-text-fill: t-fg; -fx-prompt-text-fill: t-fg3; -fx-padding: 0 12 0 12;
                           -fx-highlight-fill: t-msg; -fx-highlight-text-fill: t-onpkt; }
        .cin .text-field:focused { -fx-border-color: t-msg; }
        .cin .text-field:disabled { -fx-opacity: 0.45; }

        /* network scene */
        .s-text { -fx-fill: t-fg; -fx-font-size: 12px; }
        .s-bold { -fx-font-weight: bold; }
        .s-mute { -fx-fill: t-fg3; -fx-font-family: "$MONO"; -fx-font-size: 10.5px; }
        .s-eyebrow { -fx-fill: t-fg3; -fx-font-size: 10px; -fx-font-weight: bold; }
        .s-nm { -fx-fill: t-fg; -fx-font-size: 13px; -fx-font-weight: bold; }
        .s-letter { -fx-fill: t-fg; -fx-font-size: 28px; -fx-font-weight: bold; }
        .rail { -fx-stroke: t-lsoft; -fx-stroke-width: 12; -fx-stroke-line-cap: round; }
        .link { -fx-stroke: t-fg3; -fx-stroke-width: 3; -fx-stroke-line-cap: round; }
        .link.connecting { -fx-stroke: t-warn; }
        .link.up { -fx-stroke: t-ok; }
        .link.down { -fx-stroke: t-err; }
        .cross { -fx-fill: t-err; -fx-font-size: 18px; -fx-font-weight: bold; }
        .node { -fx-fill: t-raised; -fx-stroke: t-line; -fx-stroke-width: 2; }
        .node.connecting { -fx-stroke: t-warn; } .node.up { -fx-stroke: t-ok; } .node.down { -fx-stroke: t-err; }
        .dot { -fx-fill: t-fg3; -fx-stroke: t-raised; -fx-stroke-width: 3; }
        .dot.connecting { -fx-fill: t-warn; } .dot.up { -fx-fill: t-ok; } .dot.down { -fx-fill: t-err; }
        .srv { -fx-fill: t-panel; -fx-stroke: t-line; -fx-stroke-width: 1.5; }
        .box { -fx-fill: t-raised; -fx-stroke: t-line; -fx-stroke-width: 1.5; }
        .thread.none .box { -fx-opacity: 0.55; }
        .thread.idle .box { -fx-stroke: t-ok; }
        .thread.busy .box, .bc.busy .box { -fx-stroke: t-msg; -fx-fill: t-busy; }
        .flash .box { -fx-stroke: t-hello; -fx-fill: t-flash; }
        .slot { -fx-fill: t-bg; -fx-stroke: t-line; -fx-stroke-width: 1.5; }
        .slot-t { -fx-fill: t-fg2; -fx-font-family: "$MONO"; -fx-font-size: 9.5px; -fx-font-weight: bold; }
        .pkt-r { -fx-stroke: transparent; }
        .pkt-t { -fx-fill: t-onpkt; -fx-font-family: "$MONO"; -fx-font-size: 10px; -fx-font-weight: bold; }
        .pkt-tcp .pkt-r { -fx-fill: t-panel; -fx-stroke: t-fg3; -fx-stroke-width: 1.2; }
        .pkt-tcp .pkt-t { -fx-fill: t-fg3; }
        .xmark { -fx-fill: t-err; -fx-font-size: 16px; -fx-font-weight: bold; }

        .now { -fx-padding: 12 16 12 16; -fx-min-height: 62; -fx-border-color: t-lsoft transparent transparent transparent; }
        .narr-b { -fx-fill: t-fg; -fx-font-size: 13px; -fx-font-weight: bold; }
        .narr-n { -fx-fill: t-fg2; -fx-font-size: 13px; }
        .legend { -fx-padding: 0 16 12 16; }
        .transport { -fx-padding: 12 16 12 16; -fx-background-color: t-transport; -fx-border-color: t-lsoft transparent transparent transparent; }
        .grp-t { -fx-min-width: 64; }

        .chip { -fx-padding: 2 7 2 7; -fx-background-radius: 6; -fx-background-color: t-fg3; -fx-font-family: "$MONO"; -fx-font-size: 10.5px;
                -fx-font-weight: bold; -fx-text-fill: t-onpkt; }
        .chip.chip-tcp { -fx-background-color: transparent; -fx-text-fill: t-fg3; -fx-border-color: t-fg3; -fx-border-style: segments(3, 2); -fx-border-radius: 6; }

        /* dock */
        .dhead { -fx-padding: 0 12 0 8; -fx-min-height: 46; -fx-pref-height: 46; -fx-border-color: transparent transparent t-lsoft transparent; }
        .btn.tab { -fx-background-color: transparent; -fx-background-radius: 0; -fx-border-color: transparent; -fx-border-width: 0 0 2 0; -fx-border-radius: 0;
                   -fx-text-fill: t-fg3; -fx-font-size: 13px; -fx-min-height: 46; -fx-pref-height: 46; -fx-padding: 0 12 0 12; }
        .btn.tab:hover { -fx-text-fill: t-fg; -fx-background-color: transparent; }
        .btn.tab.sel { -fx-text-fill: t-fg; -fx-border-color: transparent transparent t-fg transparent; }
        .ihead { -fx-padding: 0 16 0 16; -fx-min-height: 46; -fx-pref-height: 46; -fx-border-color: transparent transparent t-lsoft transparent; }

        .log-table { -fx-background-color: t-panel; -fx-background-insets: 0; -fx-padding: 0; -fx-border-width: 0; -fx-table-cell-border-color: transparent; }
        .log-table .column-header-background, .log-table .column-header-background .filler { -fx-background-color: t-panel; }
        .log-table .column-header, .log-table .column-header-background .filler { -fx-background-color: t-panel; -fx-border-color: transparent transparent t-lsoft transparent; -fx-pref-height: 32; }
        .log-table .column-header .label { -fx-text-fill: t-fg3; -fx-font-size: 11px; -fx-font-weight: bold; -fx-alignment: center-left; -fx-padding: 0 12 0 12; }
        .log-table .table-row-cell { -fx-background-color: t-panel; -fx-background-insets: 0; -fx-border-color: transparent transparent t-lsoft transparent; -fx-cell-size: 30; -fx-cursor: hand; }
        .log-table .table-row-cell:hover { -fx-background-color: t-raised; }
        .log-table .table-row-cell:selected { -fx-background-color: t-msg, t-sel; -fx-background-insets: 0, 0 0 0 2; }
        .log-table .table-row-cell:empty { -fx-background-color: transparent; -fx-border-color: transparent; -fx-cursor: default; }
        .log-table .table-cell { -fx-padding: 0 12 0 12; -fx-border-color: transparent; -fx-alignment: center-left; }
        .cell-t { -fx-text-fill: t-fg2; -fx-font-size: 12px; }
        .cell-wire { -fx-font-family: "$MONO"; -fx-font-size: 11.5px; -fx-text-fill: t-fg; }
        .st-lost { -fx-text-fill: t-err; -fx-font-weight: bold; -fx-font-size: 12px; }
        .st-ok { -fx-text-fill: t-ok; -fx-font-size: 12px; }
        .st-fly { -fx-text-fill: t-fg3; -fx-font-size: 12px; }
        .empty { -fx-text-fill: t-fg3; -fx-font-size: 13px; }

        .lad-wrap { -fx-padding: 8 12 8 12; }
        .lad-name { -fx-fill: t-fg; -fx-font-family: "$MONO"; -fx-font-size: 11px; -fx-font-weight: bold; }
        .lad-life { -fx-stroke: t-line; -fx-stroke-width: 2; }
        .lad-ln { -fx-stroke-width: 2; }
        .lad-hd { -fx-stroke: transparent; }
        .lad-lbl { -fx-fill: t-fg2; -fx-font-family: "$MONO"; -fx-font-size: 11px; }
        .lad-t { -fx-fill: t-fg3; -fx-font-family: "$MONO"; -fx-font-size: 11px; }
        .lad-lost, .lad-x { -fx-fill: t-err; }
        .lad-x { -fx-font-weight: bold; -fx-font-size: 11px; }

        .ib { -fx-padding: 16; }
        .ib-p { -fx-text-fill: t-fg2; -fx-font-size: 13px; -fx-line-spacing: 3; }
        .ttl { -fx-text-fill: t-fg; -fx-font-size: 14px; -fx-font-weight: bold; }
        .part { -fx-background-color: t-raised; -fx-border-color: t-line; -fx-padding: 5 8 6 8; }
        .part.first { -fx-background-radius: 6 0 0 6; -fx-border-radius: 6 0 0 6; }
        .part.last { -fx-background-radius: 0 6 6 0; -fx-border-radius: 0 6 6 0; }
        .part.ty { -fx-border-color: transparent; }
        .part-k { -fx-font-size: 9px; -fx-font-weight: bold; -fx-text-fill: t-fg3; }
        .part-v { -fx-font-family: "$MONO"; -fx-font-size: 12px; -fx-text-fill: t-fg; }
        .part.ty .part-k, .part.ty .part-v { -fx-text-fill: t-onpkt; }
        .fld-k { -fx-text-fill: t-fg3; -fx-font-size: 12px; }
        .fld-v { -fx-font-family: "$MONO"; -fx-font-size: 12px; -fx-text-fill: t-fg; }

        /* scrolling */
        .scroll-pane, .scroll-pane:focused { -fx-background-color: transparent; -fx-background-insets: 0; -fx-padding: 0; }
        .scroll-pane > .viewport { -fx-background-color: transparent; }
        .scroll-pane > .corner { -fx-background-color: transparent; }
        .scroll-bar { -fx-background-color: transparent; -fx-background-insets: 0; -fx-padding: 0; }
        .scroll-bar:vertical { -fx-pref-width: 8; }
        .scroll-bar:horizontal { -fx-pref-height: 8; }
        .scroll-bar .track, .scroll-bar .track-background { -fx-background-color: transparent; -fx-border-color: transparent; }
        .scroll-bar .thumb { -fx-background-color: t-line; -fx-background-radius: 4; -fx-background-insets: 1; }
        .scroll-bar .increment-button, .scroll-bar .decrement-button { -fx-padding: 0; -fx-background-color: transparent; }
        .scroll-bar .increment-arrow, .scroll-bar .decrement-arrow { -fx-padding: 0; -fx-background-color: transparent; }
        """;

    public static void main(String[] args) { launch(args); }
}
