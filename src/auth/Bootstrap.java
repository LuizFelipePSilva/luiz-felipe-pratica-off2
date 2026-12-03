package auth;

import communication.TCP;
import communication.UDP;

import java.io.IOException;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

public class Bootstrap {
  private static final long TOKEN_TTL_MILLIS = 15 * 60 * 1000L;
  private static final String SECRET = System.getenv().getOrDefault("JWT_SECRET", "eusoulindoejogobola");
  private static final String JWT_HEADER = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";

  public record EdgeInfo(String id, String zone, String host, int port) {
  }

  private final String ip;
  private final int port;
  private final Map<String, EdgeInfo> edgesByZone = new ConcurrentHashMap<>();
  private volatile boolean running = true;
  private volatile UDP udpSocket;
  private volatile TCP.Server tcpServer;

  public Bootstrap(String ip, int port) {
    this.ip = ip;
    this.port = port;
  }

  public void stop() {
    running = false;
    UDP udp = udpSocket;
    if (udp != null)
      udp.close();
    TCP.Server tcp = tcpServer;
    if (tcp != null) {
      try {
        tcp.close();
      } catch (IOException ignored) {
      }
    }
  }

  public int registeredEdgeCount() {
    return edgesByZone.size();
  }

  public void run() throws IOException {
    Thread tcpThread = new Thread(this::runTcpServer, "bootstrap-tcp");
    tcpThread.setDaemon(true);
    tcpThread.start();

    System.out.printf("[BROADCAST/AUTH] Standby em %s:%d (UDP REGISTER, TCP AUTH/TIME)%n", ip, port);
    try (UDP udp = new UDP(port)) {
      udpSocket = udp;
      while (running) {
        try {
          UDP.Received received = udp.receivePacket();
          String request = new String(received.data(), java.nio.charset.StandardCharsets.UTF_8).trim();
          String response = registerEdge(request);
          udp.send(received.host(), received.port(), response);
        } catch (SocketException exception) {
          if (running)
            throw exception;
        } catch (Exception exception) {
          System.err.println("[BROADCAST/AUTH] Registro UDP rejeitado: " + exception.getMessage());
        }
      }
    } finally {
      udpSocket = null;
    }
  }

  private String registerEdge(String request) {
    String[] fields = request.split("\\|", -1);
    if (fields.length != 5 || !fields[0].equals("REGISTER"))
      return "ERROR|REGISTER_INVALIDO";
    try {
      String host = fields[1];
      int edgePort = Integer.parseInt(fields[2]);
      String edgeId = fields[3];
      String zone = fields[4].toUpperCase();
      if (host.isBlank() || edgePort < 1 || edgePort > 65535
          || !(zone.equals("NORTH") || zone.equals("SOUTH")) || edgeId.isBlank()) {
        return "ERROR|REGISTER_INVALIDO";
      }
      EdgeInfo info = new EdgeInfo(edgeId, zone, host, edgePort);
      edgesByZone.put(zone, info);
      System.out.printf("[BROADCAST/AUTH] Borda registrada: %s zona=%s destino=%s:%d%n",
          edgeId, zone, host, edgePort);
      return "REGISTERED|" + edgeId;
    } catch (NumberFormatException exception) {
      return "ERROR|PORTA_INVALIDA";
    }
  }

  private void runTcpServer() {
    try (TCP.Server server = new TCP.Server(port)) {
      tcpServer = server;
      while (running) {
        try {
          TCP client = server.accept();
          Thread handler = new Thread(() -> handle(client), "bootstrap-client");
          handler.setDaemon(true);
          handler.start();
        } catch (IOException exception) {
          if (running)
            throw exception;
        }
      }
    } catch (IOException exception) {
      if (running)
        System.err.println("[BROADCAST/AUTH] TCP indisponível: " + exception.getMessage());
    }
  }

  private void handle(TCP client) {
    try (client) {
      String request = client.receiveText();
      if (request != null)
        client.send(process(request));
    } catch (IOException exception) {
      System.err.println("[BROADCAST/AUTH] Erro TCP: " + exception.getMessage());
    }
  }

  private String process(String request) {
    String[] fields = request.trim().split("\\|", -1);
    if (fields.length >= 1 && fields[0].equals("TIME")) {
      return "TIME|" + System.currentTimeMillis();
    }
    if (fields.length != 5 || !fields[0].equals("AUTH"))
      return "ERROR|REQUISICAO_INVALIDA";

    String sensorId = fields[1];
    String zone = fields[2].toUpperCase();
    String username = fields[3];
    String password = fields[4];
    if (!validCredentials(sensorId, zone, username, password)) {
      System.out.printf("[BROADCAST/AUTH] Credenciais rejeitadas: %s (%s)%n", sensorId, zone);
      return "ERROR|CREDENCIAIS_INVALIDAS";
    }

    EdgeInfo edge = edgesByZone.get(zone);
    if (edge == null)
      return "ERROR|BORDA_NAO_REGISTRADA";

    long now = System.currentTimeMillis();
    String token = createToken(sensorId, zone, edge.id(), now);
    return String.join("|", "OK", token, edge.id(), edge.host(), Integer.toString(edge.port()),
        Long.toString(now));
  }

  private boolean validCredentials(String sensorId, String zone, String username, String password) {
    boolean knownSensor = sensorId.matches("Sensor_(Norte|Sul)_0[1-5]");
    boolean zoneMatches = sensorId.contains("Norte") ? zone.equals("NORTH") : zone.equals("SOUTH");
    return knownSensor && zoneMatches && username.equals(sensorId)
        && password.equals("sensor-" + sensorId);
  }

  public static void main(String[] args) throws IOException {
    int port = args.length > 0 ? Integer.parseInt(args[0]) : 3009;
    String host = args.length > 1 ? args[1] : "127.0.0.1";
    new Bootstrap(host, port).run();
  }

  public static boolean verifyToken(String token, String sensorId, String zone, String edgeId,
      long clockOffsetMillis) {
    try {
      String[] parts = token.split("\\.", -1);
      if (parts.length != 3 || !JWT_HEADER.equals(parts[0]))
        return false;

      String signedContent = parts[0] + "." + parts[1];
      byte[] expected = sign(signedContent);
      byte[] actual = Base64.getUrlDecoder().decode(parts[2]);
      if (!MessageDigest.isEqual(expected, actual))
        return false;

      String payload = new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8);
      long issuedAt = numberClaim(payload, "tokenTimestamp");
      long expiresAt = numberClaim(payload, "exp");
      long now = System.currentTimeMillis() + clockOffsetMillis;
      return "broadcast-auth".equals(stringClaim(payload, "iss"))
          && sensorId.equals(stringClaim(payload, "sub"))
          && zone.equalsIgnoreCase(stringClaim(payload, "zone"))
          && edgeId.equals(stringClaim(payload, "edgeId"))
          && issuedAt > 0 && issuedAt <= now + 5_000
          && now - issuedAt < TOKEN_TTL_MILLIS && expiresAt > now;
    } catch (Exception exception) {
      return false;
    }
  }

  private static String createToken(String sensorId, String zone, String edgeId, long now) {
    String payload = "{\"iss\":\"broadcast-auth\",\"sub\":\"" + sensorId
        + "\",\"zone\":\"" + zone + "\",\"edgeId\":\"" + edgeId
        + "\",\"tokenTimestamp\":" + now + ",\"iat\":" + now + ",\"exp\":"
        + (now + TOKEN_TTL_MILLIS) + "}";
    String encodedPayload = Base64.getUrlEncoder().withoutPadding()
        .encodeToString(payload.getBytes(StandardCharsets.UTF_8));
    String signedContent = JWT_HEADER + "." + encodedPayload;
    return signedContent + "." + Base64.getUrlEncoder().withoutPadding().encodeToString(sign(signedContent));
  }

  private static byte[] sign(String value) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
      return mac.doFinal(value.getBytes(StandardCharsets.US_ASCII));
    } catch (GeneralSecurityException exception) {
      throw new IllegalStateException("HMAC-SHA256 indisponível", exception);
    }
  }

  private static String stringClaim(String json, String name) {
    String marker = "\"" + name + "\":\"";
    int start = json.indexOf(marker);
    if (start < 0)
      return null;
    start += marker.length();
    int end = json.indexOf('\"', start);
    return end < 0 ? null : json.substring(start, end);
  }

  private static long numberClaim(String json, String name) {
    String marker = "\"" + name + "\":";
    int start = json.indexOf(marker);
    if (start < 0)
      throw new IllegalArgumentException("Claim ausente: " + name);
    start += marker.length();
    int end = start;
    while (end < json.length() && Character.isDigit(json.charAt(end)))
      end++;
    return Long.parseLong(json.substring(start, end));
  }
}
