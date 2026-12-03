package server.datacenter;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import communication.TCP;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class Cluster implements ComputePeerRemote, Runnable {
  private final int id;
  private final AtomicBoolean electionRunning = new AtomicBoolean();
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private volatile int coordinatorId = -1;
  private volatile long lastCoordinatorHeartbeat = System.currentTimeMillis();
  private volatile boolean running = true;
  private volatile Registry registry;
  private volatile TCP.Server tcpServer;
  private volatile HttpServer httpServer;
  private volatile ExecutorService httpExecutor;

  public Cluster(int id) {
    if (id < 1 || id > 3)
      throw new IllegalArgumentException("ID Compute deve ser 1..3");
    this.id = id;
  }

  public void start() throws Exception {
    System.setProperty("java.rmi.server.hostname", DatacenterConfig.HOST);
    registry = LocateRegistry.createRegistry(DatacenterConfig.computeRegistryPort(id));
    ComputePeerRemote stub = (ComputePeerRemote) UnicastRemoteObject.exportObject(
        this, DatacenterConfig.computeObjectPort(id));
    registry.rebind("Server-" + id, stub);

    Thread tcpThread = new Thread(this::runTcpServer, "compute-tcp-" + id);
    tcpThread.setDaemon(true);
    tcpThread.start();
    startHttpServer();
    scheduler.scheduleAtFixedRate(this::monitorCoordinator, 250, 250, TimeUnit.MILLISECONDS);
    scheduler.scheduleAtFixedRate(this::sendHeartbeats, 200, 300, TimeUnit.MILLISECONDS);
    scheduler.schedule(() -> startElection(), ThreadLocalRandom.current().nextLong(500, 1000), TimeUnit.MILLISECONDS);
    System.out.printf("[COMPUTE-%d] RMI ativo; TCP na porta %d; HTTP na porta %d%n",
        id, DatacenterConfig.computeTcpPort(id), DatacenterConfig.computeHttpPort(id));
  }

  public void stop() {
    running = false;
    scheduler.shutdownNow();
    TCP.Server current = tcpServer;
    if (current != null) {
      try {
        current.close();
      } catch (IOException ignored) {
      }
    }
    HttpServer currentHttp = httpServer;
    if (currentHttp != null)
      currentHttp.stop(0);
    ExecutorService currentExecutor = httpExecutor;
    if (currentExecutor != null)
      currentExecutor.shutdownNow();
    try {
      UnicastRemoteObject.unexportObject(this, true);
    } catch (Exception ignored) {
    }
  }

  @Override
  public void run() {
    try {
      start();
      new CountDownLatch(1).await();
    } catch (Exception exception) {
      if (running)
        System.err.printf("[COMPUTE-%d] Inicialização falhou: %s%n", id, exception.getMessage());
    }
  }

  @Override
  public boolean election(int senderId) {
    if (senderId >= id)
      return false;
    if (coordinatorId != id)
      startElection();
    return true;
  }

  @Override
  public void announceCoordinator(int newCoordinatorId) {
    if (newCoordinatorId < 1 || newCoordinatorId > 3)
      return;
    try {
      if (computePeer(newCoordinatorId).getCoordinatorId() < 1)
        return;
    } catch (Exception ignored) {
      return;
    }
    if (coordinatorId == id && newCoordinatorId < id)
      return;
    long elapsed = System.currentTimeMillis() - lastCoordinatorHeartbeat;
    if (newCoordinatorId >= coordinatorId || elapsed > 1200) {
      coordinatorId = newCoordinatorId;
      lastCoordinatorHeartbeat = System.currentTimeMillis();
      System.out.printf("[COMPUTE-%d] Coordenador anunciado: Server-%d%n", id, newCoordinatorId);
    }
  }

  @Override
  public void heartbeat(int senderId) {
    if (senderId < coordinatorId || (coordinatorId == id && senderId < id))
      return;
    coordinatorId = senderId;
    lastCoordinatorHeartbeat = System.currentTimeMillis();
  }

  @Override
  public int getCoordinatorId() {
    return coordinatorId;
  }

  @Override
  public String analyze(String analysisName) throws RemoteException {
    if (coordinatorId != id)
      throw new RemoteException("NOT_LEADER|" + coordinatorId);
    return runAnalysis(analysisName);
  }

  private void monitorCoordinator() {
    if (!running)
      return;
    if (coordinatorId == id)
      return;
    long elapsed = System.currentTimeMillis() - lastCoordinatorHeartbeat;
    if (coordinatorId == -1 || elapsed > 1500) {
      if (coordinatorId != -1) {
        System.err.printf("[COMPUTE-%d] Heartbeat de Server-%d expirou%n", id, coordinatorId);
        coordinatorId = -1;
      }
      startElection();
    }
  }

  private void sendHeartbeats() {
    if (!running || coordinatorId != id)
      return;
    lastCoordinatorHeartbeat = System.currentTimeMillis();
    for (int peerId = 1; peerId <= 3; peerId++) {
      if (peerId == id)
        continue;
      try {
        computePeer(peerId).heartbeat(id);
      } catch (Exception ignored) {
        // O timeout de coordenador inicia nova eleição.
      }
    }
  }

  private void startElection() {
    if (!running || coordinatorId == id || !electionRunning.compareAndSet(false, true))
      return;
    Thread electionThread = new Thread(() -> {
      try {
        boolean higherProcessResponded = false;
        for (int peerId = id + 1; peerId <= 3; peerId++) {
          try {
            if (computePeer(peerId).election(id))
              higherProcessResponded = true;
          } catch (Exception ignored) {
            // Um processo maior indisponível não participa da eleição.
          }
        }
        if (!higherProcessResponded)
          announceToAll();
      } finally {
        electionRunning.set(false);
      }
    }, "bully-election-" + id);
    electionThread.setDaemon(true);
    electionThread.start();
  }

  private void announceToAll() {
    coordinatorId = id;
    lastCoordinatorHeartbeat = System.currentTimeMillis();
    System.out.printf("[COMPUTE-%d] Maior ID ativo; eleito coordenador%n", id);
    for (int peerId = 1; peerId <= 3; peerId++) {
      if (peerId == id)
        continue;
      try {
        computePeer(peerId).announceCoordinator(id);
      } catch (Exception ignored) {
        // O peer indisponível poderá descobrir o líder no próximo heartbeat.
      }
    }
  }

  private ComputePeerRemote computePeer(int peerId) throws Exception {
    Registry peerRegistry = LocateRegistry.getRegistry(DatacenterConfig.computeHost(peerId),
        DatacenterConfig.computeRegistryPort(peerId));
    return (ComputePeerRemote) peerRegistry.lookup("Server-" + peerId);
  }

  private void startHttpServer() throws IOException {
    HttpServer server = HttpServer.create(
        new InetSocketAddress(DatacenterConfig.computeHost(id), DatacenterConfig.computeHttpPort(id)), 0);
    server.createContext("/api/analyses/", this::handleAnalysisHttp);
    server.createContext("/api/history", this::handleHistoryHttp);
    server.createContext("/api/status", this::handleStatusHttp);
    ExecutorService executor = Executors.newCachedThreadPool();
    server.setExecutor(executor);
    server.start();
    httpServer = server;
    httpExecutor = executor;
  }

  private void handleAnalysisHttp(HttpExchange exchange) throws IOException {
    if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
      sendJson(exchange, 405, "{\"error\":\"metodo nao permitido\"}");
      return;
    }
    String path = exchange.getRequestURI().getPath();
    String analysis = path.substring(path.lastIndexOf('/') + 1).trim();
    if (analysis.isEmpty()) {
      sendJson(exchange, 400, "{\"error\":\"analise ausente\"}");
      return;
    }
    try {
      String result = analyzeViaLeader(analysis);
      sendJson(exchange, 200, "{\"analysis\":\"" + jsonEscape(analysis.toUpperCase())
          + "\",\"leader\":" + coordinatorId + ",\"result\":\"" + jsonEscape(result) + "\"}");
    } catch (Exception exception) {
      sendJson(exchange, 503, "{\"error\":\"" + jsonEscape(exception.getMessage()) + "\"}");
    }
  }

  private String analyzeViaLeader(String analysis) throws Exception {
    int leader = coordinatorId;
    if (leader < 1 || leader > 3)
      throw new IOException("Nenhum lider Compute eleito");
    if (leader == id)
      return runAnalysis(analysis);
    return computePeer(leader).analyze(analysis);
  }

  private void handleHistoryHttp(HttpExchange exchange) throws IOException {
    if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
      sendJson(exchange, 405, "{\"error\":\"metodo nao permitido\"}");
      return;
    }
    int leader = coordinatorId;
    if (leader < 1 || leader > 3) {
      sendJson(exchange, 503, "{\"error\":\"Nenhum lider Compute eleito\"}");
      return;
    }
    if (leader != id) {
      String location = "http://" + DatacenterConfig.computeHost(leader) + ":"
          + DatacenterConfig.computeHttpPort(leader) + "/api/history"
          + (exchange.getRequestURI().getQuery() == null ? "" : "?" + exchange.getRequestURI().getQuery());
      exchange.getResponseHeaders().set("Location", location);
      exchange.sendResponseHeaders(307, -1);
      exchange.close();
      return;
    }
    try {
      String zone = queryParameter(exchange, "zone", "ALL");
      StringBuilder json = new StringBuilder("{\"zone\":\"" + jsonEscape(zone) + "\",\"batches\":[");
      List<Batch> batches = storageHistory(zone);
      for (int i = 0; i < batches.size(); i++) {
        if (i > 0)
          json.append(',');
        json.append('"').append(jsonEscape(batches.get(i).toWire())).append('"');
      }
      json.append("]}");
      sendJson(exchange, 200, json.toString());
    } catch (Exception exception) {
      sendJson(exchange, 503, "{\"error\":\"" + jsonEscape(exception.getMessage()) + "\"}");
    }
  }

  private void handleStatusHttp(HttpExchange exchange) throws IOException {
    if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
      sendJson(exchange, 405, "{\"error\":\"metodo nao permitido\"}");
      return;
    }
    sendJson(exchange, 200, "{\"node\":" + id + ",\"coordinator\":" + coordinatorId
        + ",\"tcpPort\":" + DatacenterConfig.computeTcpPort(id)
        + ",\"httpPort\":" + DatacenterConfig.computeHttpPort(id) + "}");
  }

  private String queryParameter(HttpExchange exchange, String name, String defaultValue) {
    String query = exchange.getRequestURI().getRawQuery();
    if (query == null)
      return defaultValue;
    for (String pair : query.split("&")) {
      String[] fields = pair.split("=", 2);
      if (fields.length == 2 && fields[0].equals(name))
        return URLDecoder.decode(fields[1], StandardCharsets.UTF_8);
    }
    return defaultValue;
  }

  private void sendJson(HttpExchange exchange, int status, String json) throws IOException {
    byte[] body = json.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
    exchange.sendResponseHeaders(status, body.length);
    try (OutputStream output = exchange.getResponseBody()) {
      output.write(body);
    }
  }

  private static String jsonEscape(String value) {
    if (value == null)
      return "";
    StringBuilder escaped = new StringBuilder();
    for (char character : value.toCharArray()) {
      switch (character) {
        case '"' -> escaped.append("\\\"");
        case '\\' -> escaped.append("\\\\");
        case '\n' -> escaped.append("\\n");
        case '\r' -> escaped.append("\\r");
        case '\t' -> escaped.append("\\t");
        default -> {
          if (character < 0x20)
            escaped.append(String.format("\\u%04x", (int) character));
          else
            escaped.append(character);
        }
      }
    }
    return escaped.toString();
  }

  private void runTcpServer() {
    try (TCP.Server server = new TCP.Server(DatacenterConfig.computeTcpPort(id))) {
      tcpServer = server;
      while (running) {
        try {
          TCP client = server.accept();
          Thread worker = new Thread(() -> handleTcp(client), "compute-request-" + id);
          worker.setDaemon(true);
          worker.start();
        } catch (IOException exception) {
          if (running)
            throw exception;
        }
      }
    } catch (IOException exception) {
      if (running)
        System.err.printf("[COMPUTE-%d] TCP falhou: %s%n", id, exception.getMessage());
    }
  }

  private void handleTcp(TCP client) {
    try (client) {
      client.socket().setSoTimeout(2500);
      String request = client.receiveText();
      if (request == null)
        return;
      String response;
      if (request.startsWith("BATCH|")) {
        response = persistFromEdge(request.substring("BATCH|".length()));
      } else if (request.startsWith("ANALYSIS|")) {
        if (coordinatorId != id)
          response = leaderRedirect();
        else
          response = "ANALYSIS|" + request.substring("ANALYSIS|".length()) + "|"
              + encode(runAnalysis(request.substring("ANALYSIS|".length())));
      } else if (request.startsWith("HISTORY|")) {
        if (coordinatorId != id)
          response = leaderRedirect();
        else
          response = historyResponse(request.substring("HISTORY|".length()));
      } else {
        response = "ERROR|UNKNOWN_REQUEST";
      }
      client.send(response);
    } catch (Exception exception) {
      System.err.printf("[COMPUTE-%d] Erro TCP: %s%n", id, exception.getMessage());
    }
  }

  private String persistFromEdge(String encodedBatch) {
    if (coordinatorId != id)
      return leaderRedirect();
    try {
      Batch batch = Batch.fromWire(decode(encodedBatch));
      System.out.printf("[COMPUTE-%d] RPC PersistBatch batch=%s -> Storage%n", id, batch.id());
      RaftMessages.PersistResult result = persistOnStorage(batch);
      if (!result.committed()) {
        return "ERROR|NO_QUORUM|" + result.acknowledgements() + "|" + result.message();
      }
      return "ACK|" + batch.id() + "|raftTerm=" + result.term() + "|index=" + result.index()
          + "|quorum=" + result.acknowledgements();
    } catch (Exception exception) {
      return "ERROR|STORAGE_UNAVAILABLE|" + encode(exception.getMessage());
    }
  }

  private RaftMessages.PersistResult persistOnStorage(Batch batch) throws Exception {
    StorageRemote leader = null;
    for (int nodeId = 1; nodeId <= 3; nodeId++) {
      try {
        StorageRemote node = storageNode(nodeId);
        RaftMessages.Status status = node.status();
        if (status.role().equals("LEADER")) {
          leader = node;
          break;
        }
      } catch (Exception exception) {
        System.err.printf("[COMPUTE-%d] Storage-Node-%d indisponível%n", id, nodeId);
      }
    }
    if (leader == null)
      throw new IOException("Nenhum líder Raft de Storage disponível");
    return leader.persistBatch(batch);
  }

  private List<Batch> storageHistory(String zone) throws Exception {
    for (int nodeId = 1; nodeId <= 3; nodeId++) {
      try {
        StorageRemote node = storageNode(nodeId);
        RaftMessages.Status status = node.status();
        if (status.role().equals("LEADER"))
          return node.queryHistory(zone);
      } catch (Exception exception) {
        System.err.printf("[COMPUTE-%d] Storage-Node-%d indisponível para consulta%n", id, nodeId);
      }
    }
    throw new IOException("Nenhum líder Raft disponível para QueryHistory");
  }

  private StorageRemote storageNode(int nodeId) throws Exception {
    Registry storageRegistry = LocateRegistry.getRegistry(DatacenterConfig.storageHost(nodeId),
        DatacenterConfig.storageRegistryPort(nodeId));
    return (StorageRemote) storageRegistry.lookup("Storage-Node-" + nodeId);
  }

  private String historyResponse(String zone) {
    try {
      String content = storageHistory(zone).stream().map(Batch::toWire).reduce((a, b) -> a + "\n" + b).orElse("");
      return "HISTORY|" + encode(content);
    } catch (Exception exception) {
      return "ERROR|STORAGE_UNAVAILABLE";
    }
  }

  private String runAnalysis(String name) {
    try {
      List<Batch> history = storageHistory("ALL");
      if (history.isEmpty())
        return "Sem lotes confirmados no Storage";
      return switch (name.toUpperCase()) {
        case "NOWCASTING" -> nowcasting(history);
        case "FLOOD_RISK" -> floodRisk(history);
        case "FRONT_MOVEMENT" -> frontMovement(history);
        case "EXTREMES" -> extremes(history);
        case "SENSOR_HEALTH" -> sensorHealth(history);
        case "ATMOSPHERIC_PRESSURE" -> atmosphericPressure(history);
        default -> "Análise desconhecida: " + name;
      };
    } catch (Exception exception) {
      return "Consulta ao Storage indisponível: " + exception.getMessage();
    }
  }

  private String nowcasting(List<Batch> history) {
    Batch latest = history.stream().max(Comparator.comparingLong(Batch::windowEnd)).orElseThrow();
    boolean storm = latest.rain() > 50 || latest.wind() > 75 || latest.pressure() < 995;
    return String.format("Nowcasting %s: zona=%s chuva=%.1f vento=%.1f pressão=%.1f",
        storm ? "TEMPESTADE" : "sem tempestade severa", latest.zone(), latest.rain(), latest.wind(), latest.pressure());
  }

  private String floodRisk(List<Batch> history) {
    Batch latest = history.stream().max(Comparator.comparingLong(Batch::windowEnd)).orElseThrow();
    String risk = latest.rain() > 50 || (latest.rain() > 30 && latest.pressure() < 1000)
        ? "ALTO"
        : latest.rain() > 20 ? "MODERADO" : "BAIXO";
    return String.format("Risco de alagamento %s na zona %s (chuva=%.1f, pressão=%.1f)",
        risk, latest.zone(), latest.rain(), latest.pressure());
  }

  private String frontMovement(List<Batch> history) {
    Batch north = history.stream().filter(batch -> batch.zone().equalsIgnoreCase("NORTH"))
        .max(Comparator.comparingLong(Batch::windowEnd)).orElse(null);
    Batch south = history.stream().filter(batch -> batch.zone().equalsIgnoreCase("SOUTH"))
        .max(Comparator.comparingLong(Batch::windowEnd)).orElse(null);
    if (north == null || south == null)
      return "Deslocamento Norte↔Sul: dados insuficientes";
    if (north.rain() > south.rain() + 5)
      return "Frente deslocando Norte → Sul";
    if (south.rain() > north.rain() + 5)
      return "Frente deslocando Sul → Norte";
    return "Frente sem deslocamento predominante";
  }

  private String extremes(List<Batch> history) {
    Batch maxRain = history.stream().max(Comparator.comparingDouble(Batch::rain)).orElseThrow();
    Batch maxWind = history.stream().max(Comparator.comparingDouble(Batch::wind)).orElseThrow();
    Batch minPressure = history.stream().min(Comparator.comparingDouble(Batch::pressure)).orElseThrow();
    return String.format("Extremos: chuva %.1f (%s); vento %.1f (%s); pressão mínima %.1f (%s)",
        maxRain.rain(), maxRain.zone(), maxWind.wind(), maxWind.zone(), minPressure.pressure(), minPressure.zone());
  }

  private String sensorHealth(List<Batch> history) {
    String ids = history.stream().map(Batch::sensorIds).filter(value -> !value.isBlank())
        .flatMap(value -> List.of(value.split(",")).stream()).distinct().sorted().reduce((a, b) -> a + ", " + b)
        .orElse("");
    int anomalies = history.stream().mapToInt(Batch::anomalyCount).sum();
    return "Auditoria: sensores observados=" + (ids.isBlank() ? 0 : ids.split(", ").length)
        + "; IDs=" + ids + "; anomalias descartadas=" + anomalies;
  }

  private String atmosphericPressure(List<Batch> history) {
    Batch latest = history.stream().max(Comparator.comparingLong(Batch::windowEnd)).orElseThrow();
    String status = latest.pressure() < 995 ? "criticamente baixa"
        : latest.pressure() < 1000 ? "baixa"
        : latest.pressure() < 1010 ? "atenção" : "normal";
    return String.format("Pressão atmosférica %s: zona=%s valor=%.1f hPa",
        status, latest.zone(), latest.pressure());
  }

  private String leaderRedirect() {
    int leader = coordinatorId;
    if (leader < 1 || leader > 3)
      return "ERROR|NO_COMPUTE_LEADER";
    return "NOT_LEADER|" + DatacenterConfig.computeHost(leader) + "|" + DatacenterConfig.computeTcpPort(leader);
  }

  private static String encode(String value) {
    return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
  }

  private static String decode(String value) {
    return new String(Base64.getDecoder().decode(value), StandardCharsets.UTF_8);
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 1)
      throw new IllegalArgumentException("Uso: Cluster <id 1..3>");
    new Cluster(Integer.parseInt(args[0])).run();
  }
}
