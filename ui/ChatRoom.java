// ChatRoom.java  -  the real chat room of ChatScope: people on different computers chat with each other.
//
// One computer HOSTS the room: it starts the server (Core.Server) on port 5000, open to the network.
// Other computers JOIN by typing the host's address.  Everyone uses the same protocol as the simulator
// (TYPE|SENDER|LENGTH|PAYLOAD), but packets go straight onto the real network: no simulated delay,
// loss or animation (Core.realNetwork = true).
//
// Messages go to everyone, or privately to one person (DM packet): pick them in "To", or click their name.
//
// The computers must be able to reach each other: the same Wi-Fi or hotspot, or a VPN such as Tailscale.
//
// Run from the project folder, one level up (JavaFX SDK unpacked at $FX):
//   javac -d build --module-path $FX/lib --add-modules javafx.controls Core.java ui/ChatRoom.java
//   java  -cp build --module-path $FX/lib --add-modules javafx.controls ChatRoom
// or, on macOS, double-click chat.command.

import java.io.IOException;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

import javafx.application.Application;
import javafx.application.Platform;
import javafx.geometry.Pos;
import javafx.scene.Node;
import javafx.scene.Scene;
import javafx.scene.control.*;
import javafx.scene.input.Clipboard;
import javafx.scene.input.ClipboardContent;
import javafx.scene.input.KeyCode;
import javafx.scene.layout.*;
import javafx.scene.shape.Circle;
import javafx.scene.text.Font;
import javafx.stage.Stage;

public class ChatRoom extends Application {

    // same colours as the simulator
    private static final String DARK =
            "bg:#090c11 panel:#10141a raised:#171d24 field:#222831 line:#2b3138 lsoft:#1e232a fg:#edf0f4 fg2:#b2b8bf "
          + "fg3:#878d95 ok:#59d483 warn:#f1bf4e err:#ff6f69 msg:#63adf6 onpkt:#091018 bubble:#24374c bubbleline:#3a5674 dm:#ae96f1 dmbg:#1d1a2e";
    private static final String LIGHT =
            "bg:#f3f6f9 panel:#ffffff raised:#f2f5f8 field:#e5eaf0 line:#c5cbd2 lsoft:#dadee5 fg:#141b24 fg2:#414853 "
          + "fg3:#616a75 ok:#007938 warn:#a96b00 err:#c51e21 msg:#0267c7 onpkt:#ffffff bubble:#e3edfa bubbleline:#8eb0dc dm:#6c4ab3 dmbg:#efeafb";

    /** Names go into the protocol, so no | , ; or : (those separate fields). */
    private static final String NAME_RULE = "[\\p{L}\\p{N} _.-]{1,16}";

    private final StackPane root = new StackPane();

    // start page
    private final TextField nameField = field("Your name, e.g. Pruthvik");
    private final TextField hostField = field("e.g. 192.168.1.5");
    private final TextField portField = field("Port");
    private final Label startError = label("", "err-text");
    private final Button hostBtn = btn("Start hosting", "primary");
    private final Button joinBtn = btn("Join");

    // chat page
    private final VBox msgs = new VBox(8);
    private final ScrollPane scroll = new ScrollPane(msgs);
    private final VBox memberList = new VBox(6);
    private final Label memberTitle = label("", "eyebrow");
    private final Label roomInfo = label("", "info");
    private final Button leaveBtn = btn("Leave");
    private final TextField input = field("Message everyone");
    private static final String EVERYONE = "Everyone";
    private final ComboBox<String> toBox = new ComboBox<>();     // who the next message goes to

    // connection
    private Core.Server server;          // only when this computer hosts the room
    private Core.Client client;
    private String me;
    private boolean hosting, inRoom, leaving, errorShown;
    private final List<String> members = new ArrayList<>();
    private final Map<Integer, Label> ticks = new HashMap<>();
    private final Map<Integer, int[]> receipts = new HashMap<>();   // msg id -> {expected, delivered}

    public static void main(String[] args) { launch(args); }

    @Override public void start(Stage stage) {
        Core.realNetwork = true;           // no simulated delay, loss or animation steps

        List<String> fams = Font.getFamilies();
        String ui = fams.contains("Instrument Sans") ? "Instrument Sans" : "System";
        String mono = fams.contains("JetBrains Mono") ? "JetBrains Mono" : fams.contains("Menlo") ? "Menlo" : "Monospaced";

        root.getStyleClass().add("app");
        if (systemPrefersLight()) root.getStyleClass().add("light");
        showStart(null);

        // our own client going down: we left, or the connection to the host was lost
        Core.BUS.subscribe(e -> {
            if ("STATE".equals(e.kind()) && "down".equals(e.note()) && me != null && me.equals(e.from()))
                Platform.runLater(this::onDisconnected);
        });

        Scene scene = new Scene(root, 1000, 700);
        scene.getStylesheets().add("data:text/css;base64,"
                + Base64.getEncoder().encodeToString(css(ui, mono).getBytes(StandardCharsets.UTF_8)));
        stage.setTitle("ChatScope chat room");
        stage.setScene(scene);
        stage.setMinWidth(760);
        stage.setMinHeight(520);
        stage.setOnCloseRequest(e -> { Platform.exit(); System.exit(0); });
        stage.show();
    }

    // =====================================================================
    //  start page: host or join
    // =====================================================================
    private void showStart(String message) {
        inRoom = false;
        hostBtn.setDisable(false);
        joinBtn.setDisable(false);
        startError.setText(message == null ? "" : message);
        if (portField.getText().isEmpty()) portField.setText(String.valueOf(Core.Server.PORT));

        VBox titles = new VBox(4, label("ChatScope chat room", "h1"),
                label("Chat with people on other computers over TCP.", "sub"));

        VBox you = new VBox(6, label("YOUR NAME", "eyebrow"), nameField);

        hostBtn.setOnAction(e -> host());
        VBox hostCard = card(
                label("Host a room", "h2"),
                label("Starts the server on this computer. Others on the same Wi-Fi join with the address "
                        + "shown after you start.", "body"),
                grow(), hostBtn);

        joinBtn.setOnAction(e -> join());
        hostField.setOnAction(e -> join());
        portField.setPrefColumnCount(5);
        portField.setMaxWidth(90);
        HBox addr = new HBox(8, hostField, portField);
        HBox.setHgrow(hostField, Priority.ALWAYS);
        VBox joinCard = card(
                label("Join a room", "h2"),
                label("Type the address the host sees on their screen.", "body"),
                addr, grow(), joinBtn);

        HBox cards = new HBox(16, hostCard, joinCard);
        HBox.setHgrow(hostCard, Priority.ALWAYS);
        HBox.setHgrow(joinCard, Priority.ALWAYS);
        hostCard.setPrefWidth(300);
        joinCard.setPrefWidth(300);

        Label hint = label("Not on the same Wi-Fi? Turn on a phone hotspot and connect every computer to it, "
                + "or use a VPN such as Tailscale.", "hint");

        VBox page = new VBox(24, titles, you, cards, startError, hint);
        page.setMaxWidth(680);
        page.setAlignment(Pos.CENTER_LEFT);
        StackPane wrap = new StackPane(page);
        wrap.setAlignment(Pos.CENTER);
        root.getChildren().setAll(wrap);
        Platform.runLater(nameField::requestFocus);
    }

    /** The name typed in, or null after showing why it can't be used. */
    private String validName() {
        String n = nameField.getText().trim();
        if (n.isEmpty()) return fail("Type your name first.");
        if (!n.matches(NAME_RULE)) return fail("Use up to 16 letters, numbers, spaces, dots, dashes or underscores.");
        if (n.equals("S")) return fail("\"S\" is reserved for the server. Pick another name.");
        return n;
    }

    private String fail(String why) { startError.setText(why); return null; }

    private void host() {
        String name = validName();
        if (name == null) return;
        try {
            server = Core.Server.forLan();
            server.start();
        } catch (IOException ex) {
            startError.setText("Could not start the server: " + ex.getMessage());
            return;
        }
        // Connect through the network address, not 127.0.0.1: the simulator may also be
        // listening on 127.0.0.1:5000, and we must end up in our own room.
        List<String> addrs = lanAddresses();
        connectAs(name, addrs.isEmpty() ? null : addrs.get(0), server.port(), true);
    }

    private void join() {
        String name = validName();
        if (name == null) return;
        String host = hostField.getText().trim();
        if (host.isEmpty()) { startError.setText("Type the host's address, for example 192.168.1.5."); return; }
        int port;
        try { port = Integer.parseInt(portField.getText().trim()); }
        catch (NumberFormatException ex) { startError.setText("The port must be a number, usually 5000."); return; }
        connectAs(name, host, port, false);
    }

    private void connectAs(String name, String host, int port, boolean asHost) {
        me = name;
        hosting = asHost;
        leaving = false;
        errorShown = false;
        hostBtn.setDisable(true);
        joinBtn.setDisable(true);
        startError.setText(asHost ? "Starting the room..." : "Connecting to " + host + ":" + port + "...");
        roomInfo.setText(asHost
                ? "You are hosting.  Others join at  " + String.join("  or  ", withPort(lanAddresses(), port))
                : "Connected to " + host + ":" + port);
        client = new Core.Client(name, p -> Platform.runLater(() -> onPacket(p)));
        client.connect(host, port, false);
    }

    private static List<String> withPort(List<String> addrs, int port) {
        if (addrs.isEmpty()) return List.of("(no network connection) port " + port);
        List<String> out = new ArrayList<>();
        for (String a : addrs) out.add(a + " : " + port);
        return out;
    }

    // =====================================================================
    //  packets from the server
    // =====================================================================
    private void onPacket(Core.Packet p) {
        switch (p.type()) {
            case "ERR" -> {
                if (inRoom) { system(p.payload()); return; }
                // keep the first reason (e.g. "name taken"), not the "closed before WELCOME" that follows it
                if (errorShown && p.payload().startsWith("Connection closed before WELCOME")) return;
                errorShown = true;
                stopHosting();
                showStart(friendly(p.payload()));
            }
            case "WELCOME" -> {
                members.clear();
                members.add(me);
                String room = p.payload().replaceFirst(".*room=", "");
                if (!room.isEmpty()) members.addAll(Arrays.asList(room.split(",")));
                showChat();
                system(hosting ? "Room started. You joined as " + me + "." : "You joined the room as " + me + ".");
            }
            case "JOIN" -> {
                if (p.sender().equals(me)) return;
                if (!members.contains(p.sender())) members.add(p.sender());
                updateMembers();
                system(p.sender() + " joined");
            }
            case "LEAVE" -> {
                members.remove(p.sender());
                updateMembers();
                system(p.payload().equals("bye") ? p.sender() + " left" : p.sender() + " dropped (connection lost)");
            }
            case "MSG" -> {
                int i = p.payload().indexOf(':');
                bubble(false, p.sender(), i < 0 ? p.payload() : p.payload().substring(i + 1), -1, null);
            }
            case "DM" -> {                 // private: payload "<msgId>:<text>"
                int i = p.payload().indexOf(':');
                bubble(false, p.sender(), i < 0 ? p.payload() : p.payload().substring(i + 1), -1, p.sender());
            }
            case "ACK" -> receipt(p.payload());
            default -> { }
        }
    }

    /** "ok:<id>:<n>": the server has it and sends it to n people.  "dlv:<id>": one of them got it. */
    private void receipt(String payload) {
        String[] f = payload.split(":");
        if (f.length < 2) return;
        int id;
        try { id = Integer.parseInt(f[1]); } catch (NumberFormatException ex) { return; }
        int[] r = receipts.computeIfAbsent(id, k -> new int[]{-1, 0});
        if (f[0].equals("ok") && f.length == 3) r[0] = Integer.parseInt(f[2]);
        else if (f[0].equals("dlv")) r[1]++;
        else return;
        drawTick(id);
    }

    private void drawTick(int id) {
        Label t = ticks.get(id);
        int[] r = receipts.get(id);
        if (t == null || r == null || r[0] < 0) return;
        if (r[0] == 0) t.setText("✓  nobody else here");
        else if (r[1] >= r[0]) t.setText("✓✓");
        else if (r[1] == 0) t.setText("✓");
        else t.setText("✓  " + r[1] + "/" + r[0]);
    }

    private void onDisconnected() {
        if (!inRoom) return;
        if (leaving) showStart("You left the room.");
        else showStart("The connection to the room was lost. The host may have closed it.");
    }

    private void stopHosting() {
        if (server != null) {
            try { server.ss.close(); } catch (IOException ignored) { }
            server = null;
        }
    }

    private static String friendly(String err) {
        if (err.contains("Connection refused"))
            return "Nobody is hosting at that address. Check the address, and that the host pressed Start hosting.";
        if (err.contains("timed out"))
            return "No answer from that address. Check that both computers are on the same Wi-Fi or hotspot.";
        if (err.contains("UnknownHost") || err.contains("nodename nor servname"))
            return "That address doesn't exist. Type it exactly as the host's screen shows it.";
        return err;
    }

    // =====================================================================
    //  chat page
    // =====================================================================
    private void showChat() {
        inRoom = true;
        msgs.getChildren().clear();
        ticks.clear();
        receipts.clear();

        Label title = label("ChatScope chat room", "h1");
        Label who = label("You are " + me, "sub");
        VBox titles = new VBox(2, title, who);
        Region spacer = new Region();
        HBox.setHgrow(spacer, Priority.ALWAYS);
        Button copy = btn("Copy address");
        copy.setVisible(hosting);
        copy.setManaged(hosting);
        copy.setOnAction(e -> {
            List<String> a = lanAddresses();
            ClipboardContent c = new ClipboardContent();
            c.putString(a.isEmpty() ? "" : a.get(0));
            Clipboard.getSystemClipboard().setContent(c);
            copy.setText("Copied");
        });
        leaveBtn.setText(hosting ? "Close room" : "Leave");
        leaveBtn.setOnAction(e -> leave());
        HBox top = new HBox(16, titles, spacer, copy, leaveBtn);
        top.setAlignment(Pos.CENTER_LEFT);

        roomInfo.setWrapText(true);
        HBox info = new HBox(roomInfo);
        info.getStyleClass().add("infobar");

        msgs.getStyleClass().add("msgs");
        scroll.setFitToWidth(true);
        scroll.setHbarPolicy(ScrollPane.ScrollBarPolicy.NEVER);
        scroll.getStyleClass().add("scroll");
        msgs.heightProperty().addListener(o -> scroll.setVvalue(1));
        VBox.setVgrow(scroll, Priority.ALWAYS);

        Button send = btn("Send", "primary");
        send.setOnAction(e -> sendTyped());
        input.setOnKeyPressed(e -> { if (e.getCode() == KeyCode.ENTER) sendTyped(); });
        toBox.getStyleClass().add("to");
        toBox.setValue(EVERYONE);
        toBox.valueProperty().addListener((o, was, now) -> {
            boolean priv = now != null && !now.equals(EVERYONE);
            input.setPromptText(priv ? "Private message to " + now : "Message everyone");
            if (priv) bar(true); else bar(false);
        });
        Label toLabel = label("To", "to-label");
        HBox bar = new HBox(8, toLabel, toBox, input, send);
        bar.setAlignment(Pos.CENTER_LEFT);
        HBox.setHgrow(input, Priority.ALWAYS);
        inputBar = bar;
        bar.getStyleClass().add("cin");
        VBox chat = new VBox(scroll, bar);
        chat.getStyleClass().add("panel");
        HBox.setHgrow(chat, Priority.ALWAYS);

        VBox side = new VBox(12, memberTitle, memberList);
        side.getStyleClass().addAll("panel", "side");
        side.setPrefWidth(220);
        side.setMinWidth(180);
        updateMembers();

        HBox body = new HBox(16, chat, side);
        VBox.setVgrow(body, Priority.ALWAYS);
        VBox page = new VBox(16, top, info, body);
        root.getChildren().setAll(page);
        Platform.runLater(input::requestFocus);
    }

    private void updateMembers() {
        memberTitle.setText("IN THE ROOM (" + members.size() + ")");
        memberList.getChildren().clear();
        List<String> sorted = new ArrayList<>(members);
        sorted.remove(me);
        Collections.sort(sorted, String.CASE_INSENSITIVE_ORDER);
        sorted.add(0, me);
        for (String m : sorted) {
            Circle dot = new Circle(4);
            dot.getStyleClass().add("dot");
            Label l = label(m.equals(me) ? m + "  (you)" : m, "member");
            HBox row = new HBox(8, dot, l);
            row.setAlignment(Pos.CENTER_LEFT);
            row.getStyleClass().add("mrow");
            if (!m.equals(me)) {          // click a name to message them privately
                row.getStyleClass().add("member-row");
                row.setOnMouseClicked(e -> { toBox.setValue(m); input.requestFocus(); });
                Tooltip.install(row, new Tooltip("Send " + m + " a private message"));
            }
            memberList.getChildren().add(row);
        }

        // the To: menu lists everyone else; if the chosen person left, go back to Everyone
        String chosen = toBox.getValue();
        List<String> choices = new ArrayList<>();
        choices.add(EVERYONE);
        choices.addAll(sorted.subList(1, sorted.size()));
        toBox.getItems().setAll(choices);
        if (chosen != null && choices.contains(chosen)) toBox.setValue(chosen);
        else {
            toBox.setValue(EVERYONE);
            if (chosen != null && !chosen.equals(EVERYONE) && inRoom) system(chosen + " left, so your messages go to everyone again.");
        }
    }

    private HBox inputBar;

    /** Marks the input bar while a private message is being written. */
    private void bar(boolean priv) {
        if (inputBar == null) return;
        if (priv) { if (!inputBar.getStyleClass().contains("priv")) inputBar.getStyleClass().add("priv"); }
        else inputBar.getStyleClass().remove("priv");
    }

    private void sendTyped() {
        String text = input.getText().trim();
        if (text.isEmpty()) return;
        String to = toBox.getValue();
        boolean priv = to != null && !to.equals(EVERYONE);
        int id = priv ? client.sendDm(to, text) : client.sendMsg(text);
        if (id < 0) { system("Not connected."); return; }
        input.clear();
        bubble(true, me, text, id, priv ? to : null);
    }

    /** privateWith: null for a message to everyone, otherwise the other person in a private message. */
    private void bubble(boolean mine, String sender, String text, int id, String privateWith) {
        Label body = label(text, "msg-text");
        body.setWrapText(true);
        VBox b = new VBox(3);
        b.getStyleClass().add("msg");
        if (privateWith != null) b.getStyleClass().add("dm");
        if (mine) {
            b.getStyleClass().add("me");
            Label tick = label("✓", "tick");
            ticks.put(id, tick);
            if (privateWith != null) b.getChildren().add(label("PRIVATE · to " + privateWith, "dm-tag"));
            b.getChildren().addAll(body, tick);
            b.setAlignment(Pos.CENTER_RIGHT);
            drawTick(id);              // in case a receipt arrived before the bubble existed
        } else {
            b.getChildren().addAll(privateWith != null ? label(sender + " · PRIVATE · only you can see this", "dm-tag")
                                                       : label(sender, "who"), body);
        }
        b.setMaxWidth(520);
        HBox row = new HBox(b);
        row.setAlignment(mine ? Pos.CENTER_RIGHT : Pos.CENTER_LEFT);
        msgs.getChildren().add(row);
    }

    private void system(String text) {
        Label l = label(text, "sys");
        l.setMaxWidth(Double.MAX_VALUE);
        msgs.getChildren().add(l);
    }

    private void leave() {
        if (hosting) {                 // closing the room ends everyone's connection
            Platform.exit();
            System.exit(0);
        }
        leaving = true;
        client.disconnect();           // sends LEAVE "bye", then closes the socket
    }

    // =====================================================================
    //  helpers
    // =====================================================================
    /** This computer's IPv4 addresses that others can reach, local network (192.168.x, 10.x, 172.x) first. */
    static List<String> lanAddresses() {
        List<String> local = new ArrayList<>(), other = new ArrayList<>();
        try {
            for (NetworkInterface ni : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (!ni.isUp() || ni.isLoopback()) continue;
                for (InetAddress a : Collections.list(ni.getInetAddresses())) {
                    if (!(a instanceof Inet4Address) || a.isLinkLocalAddress()) continue;
                    (a.isSiteLocalAddress() ? local : other).add(a.getHostAddress());
                }
            }
        } catch (SocketException ignored) { }
        local.addAll(other);
        return local;
    }

    private static boolean systemPrefersLight() {
        try { return Platform.getPreferences().getColorScheme() == javafx.application.ColorScheme.LIGHT; }
        catch (Throwable t) { return false; }
    }

    private static VBox card(Node... kids) {
        VBox v = new VBox(12, kids);
        v.getStyleClass().addAll("panel", "card");
        return v;
    }

    private static Region grow() {
        Region r = new Region();
        VBox.setVgrow(r, Priority.ALWAYS);
        return r;
    }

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

    private static TextField field(String prompt) {
        TextField t = new TextField();
        t.setPromptText(prompt);
        t.getStyleClass().add("field");
        return t;
    }

    private static String vars(String tokens) {
        StringBuilder b = new StringBuilder();
        Map<String, String> m = new LinkedHashMap<>();
        for (String kv : tokens.split(" ")) { String[] p = kv.split(":"); m.put(p[0], p[1]); }
        m.forEach((k, v) -> b.append("t-").append(k).append(':').append(v).append(';'));
        b.append("-fx-base:").append(m.get("raised")).append(';')
         .append("-fx-background:").append(m.get("bg")).append(';')
         .append("-fx-control-inner-background:").append(m.get("field")).append(';')
         .append("-fx-accent:").append(m.get("msg")).append(';')
         .append("-fx-focus-color:").append(m.get("msg")).append(';')
         .append("-fx-faint-focus-color:transparent;")
         .append("-fx-text-base-color:").append(m.get("fg")).append(';')
         .append("-fx-text-inner-color:").append(m.get("fg")).append(';')
         .append("-fx-prompt-text-fill:").append(m.get("fg3")).append(';');
        return b.toString();
    }

    private static String css(String ui, String mono) {
        return ".root{" + vars(DARK) + "}\n.root.light{" + vars(LIGHT) + "}\n" + STYLE.replace("$UI", ui).replace("$MONO", mono);
    }

    private static final String STYLE = """
        .root { -fx-font-family: "$UI"; -fx-font-size: 14px; -fx-background-color: t-bg; }
        .app { -fx-padding: 20 24 24 24; }
        .label { -fx-text-fill: t-fg; }
        .h1 { -fx-font-size: 20px; -fx-font-weight: bold; }
        .h2 { -fx-font-size: 16px; -fx-font-weight: bold; }
        .sub { -fx-text-fill: t-fg3; }
        .body { -fx-text-fill: t-fg2; -fx-wrap-text: true; }
        .hint { -fx-text-fill: t-fg3; -fx-font-size: 12px; -fx-wrap-text: true; }
        .err-text { -fx-text-fill: t-err; -fx-wrap-text: true; }
        .eyebrow { -fx-font-size: 11px; -fx-font-weight: bold; -fx-text-fill: t-fg3; }
        .panel { -fx-background-color: t-panel; -fx-background-radius: 12; -fx-border-color: t-lsoft; -fx-border-radius: 12; }
        .card { -fx-padding: 20; -fx-min-height: 210; }
        .side { -fx-padding: 16; }
        .infobar { -fx-background-color: t-raised; -fx-background-radius: 8; -fx-padding: 8 12 8 12; }
        .info { -fx-font-family: "$MONO"; -fx-font-size: 12px; -fx-text-fill: t-fg2; }

        .btn { -fx-background-color: t-raised; -fx-background-radius: 8; -fx-background-insets: 0; -fx-border-color: t-line; -fx-border-radius: 8;
               -fx-text-fill: t-fg; -fx-font-size: 13px; -fx-min-height: 34; -fx-pref-height: 34; -fx-padding: 0 14 0 14; -fx-cursor: hand; }
        .btn:hover { -fx-background-color: t-field; }
        .btn:pressed { -fx-translate-y: 1; }
        .btn:disabled { -fx-opacity: 0.38; }
        .btn:focus-visible { -fx-border-color: t-msg; }
        .btn.primary { -fx-background-color: t-fg; -fx-text-fill: t-bg; -fx-border-color: transparent; -fx-font-weight: bold; }
        .btn.primary:hover { -fx-opacity: 0.9; }

        .field { -fx-background-color: t-field; -fx-background-radius: 8; -fx-background-insets: 0; -fx-border-color: t-line; -fx-border-radius: 8;
                 -fx-pref-height: 36; -fx-min-height: 36; -fx-text-fill: t-fg; -fx-prompt-text-fill: t-fg3; -fx-padding: 0 12 0 12;
                 -fx-highlight-fill: t-msg; -fx-highlight-text-fill: t-onpkt; }
        .field:focused { -fx-border-color: t-msg; }

        .scroll, .scroll > .viewport { -fx-background-color: transparent; -fx-background: transparent; }
        .scroll { -fx-padding: 0; -fx-background-insets: 0; }
        .msgs { -fx-padding: 14 16 14 16; }
        .msg { -fx-background-color: t-raised; -fx-background-radius: 12 12 12 4; -fx-border-color: t-lsoft; -fx-border-radius: 12 12 12 4; -fx-padding: 7 11 7 11; }
        .msg.me { -fx-background-color: t-bubble; -fx-border-color: t-bubbleline; -fx-background-radius: 12 12 4 12; -fx-border-radius: 12 12 4 12; }
        .who { -fx-font-family: "$MONO"; -fx-font-size: 11px; -fx-text-fill: t-fg3; }
        .msg-text { -fx-font-size: 14px; }
        .tick { -fx-font-family: "$MONO"; -fx-font-size: 11px; -fx-text-fill: t-fg3; }
        .sys { -fx-font-family: "$MONO"; -fx-font-size: 11px; -fx-text-fill: t-fg3; -fx-alignment: center; -fx-padding: 2 0 2 0; }
        .cin { -fx-padding: 10 14 10 14; -fx-border-color: t-lsoft transparent transparent transparent; }
        .dot { -fx-fill: t-ok; }
        .mrow { -fx-padding: 3 6 3 6; -fx-background-radius: 6; }
        .member-row { -fx-cursor: hand; }
        .member-row:hover { -fx-background-color: t-raised; }
        .msg.dm { -fx-background-color: t-dmbg; -fx-border-color: t-dm; -fx-border-style: segments(5, 3); }
        .dm-tag { -fx-font-family: "$MONO"; -fx-font-size: 11px; -fx-font-weight: bold; -fx-text-fill: t-dm; }
        .to-label { -fx-text-fill: t-fg3; -fx-font-size: 12px; }
        .cin.priv { -fx-background-color: t-dmbg; -fx-background-radius: 0 0 12 12; }
        .cin.priv .field { -fx-border-color: t-dm; }
        .to { -fx-background-color: t-field; -fx-background-radius: 8; -fx-border-color: t-line; -fx-border-radius: 8;
              -fx-pref-height: 36; -fx-min-height: 36; -fx-pref-width: 140; }
        .to .list-cell { -fx-text-fill: t-fg; -fx-background-color: transparent; -fx-padding: 0 8 0 8; }
        .to .arrow { -fx-background-color: t-fg3; }
        .to .arrow-button { -fx-background-color: transparent; }
        .cin.priv .to { -fx-border-color: t-dm; }
        .combo-box-popup .list-view { -fx-background-color: t-raised; -fx-border-color: t-line; -fx-background-radius: 8; -fx-border-radius: 8; }
        .combo-box-popup .list-cell { -fx-background-color: t-raised; -fx-text-fill: t-fg; -fx-padding: 6 10 6 10; }
        .combo-box-popup .list-cell:hover, .combo-box-popup .list-cell:selected { -fx-background-color: t-field; }
        .member { -fx-font-size: 14px; }
        """;
}
