import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;

/** Headless tests of Core (server + clients over real loopback TCP sockets). */
public class CoreTests {
    static final Map<String, List<Core.Packet>> got = new ConcurrentHashMap<>();
    static final List<String> trace = new CopyOnWriteArrayList<>();
    static int pass, fail, sends, drops;
    static final long T0 = System.currentTimeMillis();

    static Core.Client client(String id) {
        got.put(id, new CopyOnWriteArrayList<>());
        return new Core.Client(id, p -> got.get(id).add(p));
    }
    static boolean has(String id, String wire) {
        return got.get(id).stream().anyMatch(p -> p.encode().equals(wire));
    }
    static List<String> wires(String id, String type) {
        List<String> l = new ArrayList<>();
        for (Core.Packet p : got.get(id)) if (p.type().equals(type)) l.add(p.encode());
        return l;
    }
    static boolean waitFor(BooleanSupplier c, long ms) throws InterruptedException {
        long end = System.currentTimeMillis() + ms;
        while (System.currentTimeMillis() < end) { if (c.getAsBoolean()) return true; Thread.sleep(20); }
        return c.getAsBoolean();
    }
    static void check(String name, boolean ok, String detail) {
        if (ok) pass++; else fail++;
        System.out.println((ok ? "[PASS] " : "[FAIL] ") + name);
        System.out.println(detail);
    }

    public static void main(String[] a) throws Exception {
        Core.latencyMs = 40;
        Core.BUS.subscribe(e -> {
            if (e.kind().equals("SEND") || e.kind().equals("DROP")) {
                if (e.kind().equals("SEND")) sends++; else drops++;
                trace.add(String.format(Locale.ROOT, "[%6.2fs] %-4s %s -> %s %s", (System.currentTimeMillis() - T0) / 1000.0,
                        e.kind(), e.from(), e.to(), e.pkt().encode()));
            }
        });
        Core.Server server = new Core.Server();
        server.start();
        int port = server.port();
        System.out.println("Server listening on 127.0.0.1:" + port);

        // 1
        Core.Client A = client("A"), B = client("B");
        A.connect(port, false);
        waitFor(() -> A.up, 5000);
        B.connect(port, false);
        boolean t1 = waitFor(() -> A.up && B.up && has("A", "JOIN|B|1|B"), 8000);
        String wb = wires("B", "WELCOME").toString();
        check("Test 1: Connect two clients (HELLO, WELCOME, JOIN)", t1 && wb.contains("room=A"),
                "A.up=" + A.up + ", B.up=" + B.up + "; A received JOIN|B|1|B; B received " + wb);

        // 2
        A.sendMsg("Hello B");
        boolean t2 = waitFor(() -> has("B", "MSG|A|9|1:Hello B") && has("A", "ACK|S|6|ok:1:1") && has("A", "ACK|S|5|dlv:1"), 8000);
        check("Test 2: Message A to B with server and delivery receipts", t2,
                "B received MSG|A|9|1:Hello B; A received ACK|S|6|ok:1:1 and ACK|S|5|dlv:1");

        // 3
        for (int i = 1; i <= 5; i++) A.sendMsg("m" + i);
        boolean t3 = waitFor(() -> wires("B", "MSG").size() >= 6, 15000);
        List<String> order = new ArrayList<>();
        for (Core.Packet p : got.get("B")) if (p.type().equals("MSG") && p.payload().contains(":m")) order.add(p.payload().substring(p.payload().indexOf(':') + 1));
        check("Test 3: Five messages arrive in sending order", t3 && order.equals(List.of("m1", "m2", "m3", "m4", "m5")),
                "B received " + order);

        // 4
        A.ping();
        boolean t4 = waitFor(() -> has("A", "ACK|S|4|pong"), 5000);
        check("Test 4: PING answered with pong", t4, "A received ACK|S|4|pong");

        // 5
        Core.Client C = client("C"), D = client("D");
        C.connect(port, false);
        waitFor(() -> C.up, 5000);
        D.connect(port, false);
        waitFor(() -> D.up && has("A", "JOIN|D|1|D") && has("C", "JOIN|D|1|D"), 8000);
        int before = got.get("A").size();
        int m = A.sendMsg("Hi all");
        String okW = "ACK|S|6|ok:" + m + ":3", dlvW = "ACK|S|5|dlv:" + m;
        boolean t5 = waitFor(() -> has("B", "MSG|A|8|" + m + ":Hi all") && has("C", "MSG|A|8|" + m + ":Hi all")
                && has("D", "MSG|A|8|" + m + ":Hi all") && has("A", okW)
                && got.get("A").stream().filter(p -> p.encode().equals(dlvW)).count() == 3, 10000);
        check("Test 5: Four clients, room list and broadcast to three receivers",
                t5 && wires("C", "WELCOME").toString().contains("room=A,B") && wires("D", "WELCOME").toString().contains("room=A,B,C"),
                "C received " + wires("C", "WELCOME") + ", D received " + wires("D", "WELCOME") + "\n"
                        + "B, C and D received MSG|A|8|" + m + ":Hi all; A received " + okW + " and " + dlvW + " three times");

        // 6
        Core.lossRate = 0.20;
        Core.lossOn = true;
        int dropsBefore = drops;
        for (int i = 1; i <= 8; i++) B.sendMsg("L" + i);
        boolean t6 = waitFor(() -> {
            for (String id : List.of("A", "C", "D")) {
                long n = got.get(id).stream().filter(p -> p.type().equals("MSG") && p.sender().equals("B")).count();
                if (n < 8) return false;
            }
            return true;
        }, 60000);
        Core.lossOn = false;
        boolean inOrder = true;
        for (String id : List.of("A", "C", "D")) {
            List<String> l = new ArrayList<>();
            for (Core.Packet p : got.get(id)) if (p.type().equals("MSG") && p.sender().equals("B")) l.add(p.payload().substring(p.payload().indexOf(':') + 1));
            inOrder &= l.equals(List.of("L1", "L2", "L3", "L4", "L5", "L6", "L7", "L8"));
        }
        int lostN = drops - dropsBefore;
        check("Test 6: 8 messages with 20% packet loss (retransmission)", t6 && inOrder,
                "A, C and D each received L1..L8 in order; " + lostN + " packets dropped and retransmitted");

        // 7
        waitFor(() -> Core.PENDING.get() == 0, 20000);
        B.disconnect();
        boolean t7 = waitFor(() -> has("A", "LEAVE|B|3|bye") && !B.up, 8000);
        check("Test 7: Clean disconnect (LEAVE)", t7, "A received LEAVE|B|3|bye; B.up=" + B.up);

        // 8
        C.crash();
        String crashW = "LEAVE|C|34|Client C dropped (connection lost)";
        boolean t8 = waitFor(() -> has("A", crashW) && has("D", crashW), 8000);
        check("Test 8: Client crash without LEAVE", t8, "server detected EOF; A and D received " + crashW);

        // 9
        try (Socket raw = new Socket(InetAddress.getLoopbackAddress(), port)) {
            raw.setSoTimeout(8000);
            PrintWriter w = new PrintWriter(new OutputStreamWriter(raw.getOutputStream(), StandardCharsets.UTF_8), true);
            BufferedReader r = new BufferedReader(new InputStreamReader(raw.getInputStream(), StandardCharsets.UTF_8));
            w.println("this line is not a packet");
            w.println("HELLO|E|10|client/1.0");
            String line = r.readLine();
            check("Test 9: Malformed line is ignored, connection keeps working",
                    line != null && line.startsWith("WELCOME|S|"), "sent a malformed line, then HELLO; received " + line);
        }

        // 10
        int dead;
        try (ServerSocket tmp = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) { dead = tmp.getLocalPort(); }
        Core.Client E = client("X");
        E.connect(dead, false);
        boolean t10 = waitFor(() -> got.get("X").stream().anyMatch(p -> p.type().equals("ERR")), 8000);
        String err = got.get("X").stream().filter(p -> p.type().equals("ERR")).map(Core.Packet::payload).findFirst().orElse("(none)");
        check("Test 10: Client started without a running server", t10 && err.contains("refused"), err);

        // 11
        Core.Client F = client("F"), G = client("G"), H = client("H");
        for (Core.Client c : List.of(F, G, H)) { c.connect(port, false); waitFor(() -> c.up, 8000); }
        waitFor(() -> Core.PENDING.get() == 0, 20000);
        int dm = F.sendDm("G", "just for you");
        String dmW = "DM|F|" + (dm + ":just for you").length() + "|" + dm + ":just for you";
        boolean t11 = waitFor(() -> has("G", dmW) && has("F", "ACK|S|" + ("ok:" + dm + ":1").length() + "|ok:" + dm + ":1")
                && has("F", "ACK|S|" + ("dlv:" + dm).length() + "|dlv:" + dm), 8000);
        waitFor(() -> Core.PENDING.get() == 0, 20000);
        boolean leaked = got.get("H").stream().anyMatch(p -> p.payload().contains("just for you"))
                || got.get("A").stream().anyMatch(p -> p.payload().contains("just for you"));
        F.sendDm("nobody", "hello?");
        boolean refused = waitFor(() -> got.get("F").stream().anyMatch(p -> p.type().equals("ERR") && p.payload().startsWith("nobody is not in the room")), 8000);
        check("Test 11: Private message (DM) reaches only its receiver", t11 && !leaked && refused,
                "G received " + dmW + "; F received ok:" + dm + ":1 and dlv:" + dm + "; H and A received nothing; DM to 'nobody' refused");

        System.out.println("PASSED=" + pass + " FAILED=" + fail + "  SENDS=" + sends + " DROPS=" + drops);
        try (PrintWriter pw = new PrintWriter(args0(a), StandardCharsets.UTF_8)) { for (String t : trace) pw.println(t); }
        System.exit(fail == 0 ? 0 : 1);
    }
    static String args0(String[] a) { return a.length > 0 ? a[0] : "trace.txt"; }
}
