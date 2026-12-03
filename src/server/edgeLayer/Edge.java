package server.edgeLayer;

import auth.Bootstrap;
import communication.TCP;
import communication.UDP;
import server.datacenter.Batch;
import server.datacenter.DatacenterConfig;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Base64;
import java.util.concurrent.ConcurrentHashMap;

public class Edge implements Runnable {
  private record Reading(long timestamp, double rain, double wind, double pressure,
      double temperature, double humidity) {
  }

  private interface ReadingValue {
    double get(Reading reading);
  }

  private final Map<String, Reading> latestReadings = new ConcurrentHashMap<>();
  private final Map<String, Long> countedAnomalies = new ConcurrentHashMap<>();
  private final List<Reading> windowReadings = new ArrayList<>();
  private final BD localDb;
  private volatile long lastConsensusLogAt;
  private long windowStart;
  private long lastWindowSnapshotTimestamp;
  private volatile int anomalyCount;
  private boolean stormAlertActive;
  private final String edgeId;
  private final String zone;
  private final int listenPort;
  private final String authHost;
  private final int authPort;
  private volatile boolean running = true;
  private volatile UDP socket;
  private volatile long clockOffsetMillis;
  private volatile boolean datacenterOnline = true;

  public Edge(String edgeId, int listenPort, String authHost, int authPort) {
    this.edgeId = edgeId;
    this.localDb = new BD(edgeId);
    this.zone = edgeId.toLowerCase().contains("sul") ? "SOUTH" : "NORTH";
    this.listenPort = listenPort;
    this.authHost = authHost;
    this.authPort = authPort;
  }

  public void stop() {
    running = false;
    UDP current = socket;
    if (current != null)
      current.close();
  }

  @Override
  public void run() {
    try (UDP udp = new UDP(listenPort)) {
      socket = udp;
      if (!register(udp))
        return;
      synchronizeClock();
      startControlServer();
      windowStart = System.currentTimeMillis();
      System.out.printf("[BORDA %s] Recebendo medições UDP na porta %d%n", edgeId, listenPort);
      while (running) {
        try {
          UDP.Received received = udp.receivePacket(1000);
          if (received != null) {
            String message = new String(received.data(), StandardCharsets.UTF_8).trim();
            if (!message.startsWith("REGISTERED|")) {
              String response = processMeasurement(message);
              udp.send(received.host(), received.port(), response);
            }
          }
          closeWindowIfDue();
          flushPending();
        } catch (IOException exception) {
          if (running)
            throw exception;
        }
      }
    } catch (IOException exception) {
      if (running)
        System.err.printf("[BORDA %s] Erro UDP: %s%n", edgeId, exception.getMessage());
    } finally {
      socket = null;
    }
  }

  private boolean register(UDP udp) throws IOException {
    String request = String.join("|", "REGISTER", "127.0.0.1", Integer.toString(listenPort), edgeId, zone);
    for (int attempt = 1; running && attempt <= 10; attempt++) {
      udp.send(authHost, authPort, request);
      UDP.Received reply = udp.receivePacket(1000);
      if (reply != null) {
        String response = new String(reply.data(), StandardCharsets.UTF_8).trim();
        if (response.equals("REGISTERED|" + edgeId)) {
          System.out.printf("[BORDA %s] Disponibilidade registrada no serviço Broadcast/Auth%n", edgeId);
          return true;
        }
      }
      System.err.printf("[BORDA %s] Sem resposta do Broadcast/Auth (tentativa %d/10)%n", edgeId, attempt);
    }
    return false;
  }

  private void synchronizeClock() {
    long t0 = System.currentTimeMillis();
    try (TCP tcp = TCP.connect(authHost, authPort, 1500)) {
      tcp.send("TIME|" + t0);
      String[] response = tcp.receiveText().split("\\|");
      long t2 = System.currentTimeMillis();
      long serverTime = Long.parseLong(response[1]);
      clockOffsetMillis = serverTime - (t0 + (t2 - t0) / 2);
      System.out.printf("[BORDA %s] Cristian: offset de relógio %+d ms%n", edgeId, clockOffsetMillis);
    } catch (Exception exception) {
      System.err.printf("[BORDA %s] Sincronização de relógio falhou: %s%n", edgeId, exception.getMessage());
    }
  }

  private String processMeasurement(String message) {
    try {
      String[] fields = message.split("\\|", -1);
      if (fields.length != 10 || !fields[0].equals("MEASURE")) {
        throw new IllegalArgumentException(
            "formato esperado: MEASURE|token|sensor|zona|timestamp|chuva|vento|pressao|temperatura|umidade");
      }
      String token = fields[1];
      String sensorId = fields[2];
      String sensorZone = fields[3];
      long timestamp = Long.parseLong(fields[4]);
      Reading reading = new Reading(timestamp, Double.parseDouble(fields[5]),
          Double.parseDouble(fields[6]), Double.parseDouble(fields[7]),
          Double.parseDouble(fields[8]), Double.parseDouble(fields[9]));
      if (!finite(reading) || timestamp <= 0) {
        throw new IllegalArgumentException("timestamp/valor inválido");
      }
      if (!Bootstrap.verifyToken(token, sensorId, sensorZone, edgeId, clockOffsetMillis)) {
        System.err.printf("[BORDA %s] JWT expirado/inválido de %s; solicitando renovação%n", edgeId, sensorId);
        return "TOKEN_EXPIRED|" + sensorId;
      }
      if (!zone.equals(sensorZone))
        return "REJECTED|ZONA_INVALIDA";

      long synchronizedNow = System.currentTimeMillis() + clockOffsetMillis;
      if (Math.abs(synchronizedNow - timestamp) > 120_000)
        return "REJECTED|TIMESTAMP_INVALIDO";
      latestReadings.put(sensorId, reading);
      voteAndAlert();
      return "ACK|" + sensorId + "|" + timestamp;
    } catch (Exception exception) {
      System.err.printf("[BORDA %s] Medição rejeitada: %s%n", edgeId, exception.getMessage());
      return "REJECTED|" + exception.getMessage().replace('|', '_');
    }
  }

  private void voteAndAlert() {
    List<Map.Entry<String, Reading>> readings = new ArrayList<>(latestReadings.entrySet());
    if (readings.size() < 3)
      return;

    long newestTimestamp = readings.stream().mapToLong(entry -> entry.getValue().timestamp()).max().orElse(0);
    readings.removeIf(entry -> newestTimestamp - entry.getValue().timestamp() > 8_000);
    if (readings.size() < 3)
      return;

    double rain = voteMetric("chuva", readings, Reading::rain, 10.0, 0.40);
    double wind = voteMetric("vento", readings, Reading::wind, 30.0, 0.20);
    double pressure = voteMetric("pressão", readings, Reading::pressure, 20.0, 0.02);
    double temperature = voteMetric("temperatura", readings, Reading::temperature, 5.0, 0.15);
    double humidity = voteMetric("umidade", readings, Reading::humidity, 15.0, 0.25);
    Reading consensus = new Reading(newestTimestamp, rain, wind, pressure, temperature, humidity);

    if (newestTimestamp > lastWindowSnapshotTimestamp) {
      windowReadings.add(consensus);
      lastWindowSnapshotTimestamp = newestTimestamp;
    }
    if (System.currentTimeMillis() - lastConsensusLogAt >= 10_000) {
      System.out.printf("[BORDA %s] Maioria %d/5: chuva=%.1f vento=%.1f pressão=%.1f temperatura=%.1f umidade=%.1f%n",
          edgeId, readings.size(), rain, wind, pressure, temperature, humidity);
      lastConsensusLogAt = System.currentTimeMillis();
    }
    boolean stormRisk = rain > 50 || wind > 75 || pressure < 995;
    if (stormRisk && !stormAlertActive) {
      System.out.printf("[ALERTA LOCAL %s] Risco meteorológico: chuva=%.1f mm/h, vento=%.1f km/h, pressão=%.1f hPa%n",
          edgeId, rain, wind, pressure);
    }
    stormAlertActive = stormRisk;
  }

  private double voteMetric(String metric, List<Map.Entry<String, Reading>> readings,
      ReadingValue value, double minimumTolerance, double relativeTolerance) {
    List<Double> values = readings.stream().map(entry -> value.get(entry.getValue())).sorted().toList();
    double median = values.get(values.size() / 2);
    double tolerance = Math.max(minimumTolerance, Math.abs(median) * relativeTolerance);
    double total = 0;
    int majority = 0;
    for (Map.Entry<String, Reading> entry : readings) {
      double reading = value.get(entry.getValue());
      if (Math.abs(reading - median) <= tolerance) {
        total += reading;
        majority++;
      } else {
        String anomalyKey = entry.getKey() + "|" + metric;
        long timestamp = entry.getValue().timestamp();
        Long previousTimestamp = countedAnomalies.put(anomalyKey, timestamp);
        if (previousTimestamp == null || previousTimestamp != timestamp)
          anomalyCount++;
      }
    }
    if (majority < 3) {
      System.err.printf("[BORDA %s] Sem maioria para %s (%d/5)%n", edgeId, metric, majority);
      return median;
    }
    return total / majority;
  }

  private boolean finite(Reading reading) {
    return Double.isFinite(reading.rain()) && Double.isFinite(reading.wind())
        && Double.isFinite(reading.pressure()) && Double.isFinite(reading.temperature())
        && Double.isFinite(reading.humidity());
  }

  private void closeWindowIfDue() {
    long now = System.currentTimeMillis();
    if (now - windowStart < 10_000)
      return;
    if (windowReadings.isEmpty()) {
      windowStart = now;
      return;
    }

    double rain = average(windowReadings, Reading::rain);
    double wind = average(windowReadings, Reading::wind);
    double pressure = average(windowReadings, Reading::pressure);
    double temperature = average(windowReadings, Reading::temperature);
    double humidity = average(windowReadings, Reading::humidity);
    String sensorIds = latestReadings.keySet().stream().sorted().reduce((a, b) -> a + "," + b).orElse("");
    Batch batch = new Batch(edgeId + "-" + windowStart, zone, windowStart, now,
        rain, wind, pressure, temperature, humidity, latestReadings.size(), anomalyCount, sensorIds);
    String encoded = Base64.getEncoder().encodeToString(batch.toWire().getBytes(StandardCharsets.UTF_8));
    localDb.enqueue(encoded);
    if (anomalyCount > 0)
      System.out.printf("[BORDA %s] Anomalias descartadas na janela: %d%n", edgeId, anomalyCount);
    System.out.printf("[BORDA %s] Janela de 10 s fechada; lote %s no cache local (fila=%d)%n",
        edgeId, batch.id(), localDb.pendingCount());
    windowReadings.clear();
    windowStart = now;
    anomalyCount = 0;
    flushPending();
  }

  private double average(List<Reading> readings, ReadingValue value) {
    return readings.stream().mapToDouble(value::get).average().orElse(0);
  }

  private void startControlServer() {
    int controlPort = listenPort + 100;
    Thread control = new Thread(() -> {
      try (TCP.Server server = new TCP.Server(controlPort)) {
        System.out.printf("[BORDA %s] Controle de testes TCP na porta %d%n", edgeId, controlPort);
        while (running) {
          try {
            TCP client = server.accept();
            Thread worker = new Thread(() -> handleControl(client), "edge-control-" + edgeId);
            worker.setDaemon(true);
            worker.start();
          } catch (IOException exception) {
            if (running)
              throw exception;
          }
        }
      } catch (IOException exception) {
        if (running)
          System.err.printf("[BORDA %s] Controle TCP falhou: %s%n", edgeId, exception.getMessage());
      }
    }, "edge-control-server-" + edgeId);
    control.setDaemon(true);
    control.start();
  }

  private void handleControl(TCP client) {
    try (client) {
      String command = client.receiveText();
      if (command == null)
        return;
      String[] fields = command.trim().split("\\|", -1);
      String response = switch (fields[0]) {
        case "DRIFT" -> {
          clockOffsetMillis = Long.parseLong(fields[1]);
          System.out.printf("[BORDA %s] Deriva de relógio injetada: %+d ms%n", edgeId, clockOffsetMillis);
          yield "OK";
        }
        case "SYNC" -> {
          synchronizeClock();
          yield "OFFSET|" + clockOffsetMillis;
        }
        case "OFFLINE" -> {
          datacenterOnline = false;
          System.out.printf("[BORDA %s] Link TCP com Datacenter interrompido%n", edgeId);
          yield "OK";
        }
        case "ONLINE" -> {
          datacenterOnline = true;
          System.out.printf("[BORDA %s] Link TCP com Datacenter restabelecido%n", edgeId);
          flushPending();
          yield "OK";
        }
        case "PENDING" -> "PENDING|" + localDb.pendingCount();
        case "ANOMALIES" -> "ANOMALIES|" + anomalyCount;
        default -> "ERROR|COMANDO_DESCONHECIDO";
      };
      client.send(response);
    } catch (Exception exception) {
      System.err.printf("[BORDA %s] Controle: %s%n", edgeId, exception.getMessage());
    }
  }

  private void flushPending() {
    if (!datacenterOnline)
      return;
    while (running) {
      String batch = localDb.peek();
      if (batch == null)
        return;
      boolean acknowledged = false;
      for (int nodeId = 1; nodeId <= 3 && !acknowledged; nodeId++) {
        try {
          String response = sendBatch(DatacenterConfig.computeHost(nodeId), DatacenterConfig.computeTcpPort(nodeId),
              batch);
          if (response != null && response.startsWith("NOT_LEADER|")) {
            String[] redirect = response.split("\\|", -1);
            response = sendBatch(redirect[1], Integer.parseInt(redirect[2]), batch);
          }
          if (response != null && response.startsWith("ACK|")) {
            localDb.acknowledge(batch);
            System.out.printf("[BORDA %s] ACK do Datacenter; fila local=%d%n", edgeId, localDb.pendingCount());
            acknowledged = true;
          }
        } catch (Exception exception) {
        }
      }
      if (!acknowledged)
        return;
    }
  }

  private String sendBatch(String host, int port, String batch) throws IOException {
    try (TCP tcp = TCP.connect(host, port, 800)) {
      tcp.socket().setSoTimeout(2500);
      tcp.send("BATCH|" + batch);
      return tcp.receiveText();
    }
  }

  public static void main(String[] args) {
    if (args.length < 4) {
      throw new IllegalArgumentException("Uso: Edge <nome> <portaUdp> <hostAuth> <portaAuth>");
    }
    new Edge(args[0], Integer.parseInt(args[1]), args[2], Integer.parseInt(args[3])).run();
  }
}
