package devices;

import communication.TCP;
import communication.UDP;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.concurrent.ThreadLocalRandom;

public class SensorDevice implements Runnable {
  private final DeviceModelType type;
  private final int id;
  private final int localPort;
  private final String name;
  private final String username;
  private final String password;
  private final String bootstrapHost;
  private final int bootstrapPort;
  private final String zone;
  private final ArrayDeque<String> pendingMeasurements = new ArrayDeque<>();
  private volatile boolean running = true;
  private String token;
  private String edgeId;
  private String edgeHost;
  private int edgePort;
  private long clockOffsetMillis;
  private boolean byzantine;
  private double rain = 2.0;
  private double wind = 15.0;
  private double pressure = 1015.0;
  private double temperature = 24.0;
  private double humidity = 70.0;

  public SensorDevice(DeviceModelType type, int id, int localPort, String name,
      String username, String password, String bootstrapHost, int bootstrapPort) {
    this.type = type;
    this.id = id;
    this.localPort = localPort;
    this.name = name;
    this.username = username;
    this.password = password;
    this.bootstrapHost = bootstrapHost;
    this.bootstrapPort = bootstrapPort;
    this.zone = name.toLowerCase().contains("sul") ? "SOUTH" : "NORTH";
  }

  public void stop() {
    running = false;
  }

  public void setByzantine(boolean byzantine) {
    this.byzantine = byzantine;
  }

  public void setRain(double rain) {
    this.rain = rain;
  }

  public void setWind(double wind) {
    this.wind = wind;
  }

  public void setPressure(double pressure) {
    this.pressure = pressure;
  }

  @Override
  public void run() {
    try (UDP udp = new UDP(localPort)) {
      if (!authenticate())
        return;
      synchronizeClock();
      while (running) {
        String measurement = String.join("|", name,
            Long.toString(System.currentTimeMillis() + clockOffsetMillis), readMeasurements());
        pendingMeasurements.addLast(measurement);
        sendPending(udp);
        Thread.sleep(ThreadLocalRandom.current().nextLong(2000, 3001));
      }
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
    } catch (IOException exception) {
      if (running)
        System.err.printf("[SENSOR %s] Erro de comunicação: %s%n", name, exception.getMessage());
    }
  }

  private boolean authenticate() throws IOException {
    return requestToken(false);
  }

  private boolean refreshToken() throws IOException {
    System.out.printf("[SENSOR %s] Solicitando novo JWT; %d medição(ões) aguardam reenvio%n",
        name, pendingMeasurements.size());
    return requestToken(true);
  }

  private boolean requestToken(boolean refresh) throws IOException {
    try (TCP tcp = TCP.connect(bootstrapHost, bootstrapPort, 2500)) {
      tcp.send(String.join("|", "AUTH", name, zone, username, password));
      String response = tcp.receiveText();
      if (response == null || !response.startsWith("OK|")) {
        System.err.printf("[SENSOR %s] Autenticação recusada: %s%n", name, response);
        return false;
      }
      String[] fields = response.split("\\|", -1);
      token = fields[1];
      edgeId = fields[2];
      edgeHost = fields[3];
      edgePort = Integer.parseInt(fields[4]);
      System.out.printf("[SENSOR %s] %s; JWT vinculado à Borda %s (validade 15 min)%n",
          name, refresh ? "JWT renovado" : "autenticado", edgeId);
      return true;
    }
  }

  private void synchronizeClock() {
    long t0 = System.currentTimeMillis();
    try (TCP tcp = TCP.connect(bootstrapHost, bootstrapPort, 1500)) {
      tcp.send("TIME|" + t0);
      String[] response = tcp.receiveText().split("\\|");
      long t2 = System.currentTimeMillis();
      long serverTime = Long.parseLong(response[1]);
      clockOffsetMillis = serverTime - (t0 + (t2 - t0) / 2);
    } catch (Exception exception) {
      System.err.printf("[SENSOR %s] Sincronização falhou: %s%n", name, exception.getMessage());
    }
  }

  private void sendPending(UDP udp) throws IOException {
    int attempts = 0;
    while (running && !pendingMeasurements.isEmpty() && attempts < 3) {
      String measurement = pendingMeasurements.peekFirst();
      String[] fields = measurement.split("\\|", -1);
      String packet = String.join("|", "MEASURE", token, fields[0], zone, fields[1],
          fields[2], fields[3], fields[4], fields[5], fields[6]);
      udp.send(edgeHost, edgePort, packet);
      byte[] rawResponse = udp.receive(2000);
      if (rawResponse == null) {
        System.err.printf("[SENSOR %s] Timeout da Borda; medição mantida na fila local%n", name);
        return;
      }
      String response = new String(rawResponse, StandardCharsets.UTF_8);
      if (response.startsWith("ACK|")) {
        pendingMeasurements.removeFirst();
      } else if (response.startsWith("TOKEN_EXPIRED|")) {
        if (!refreshToken())
          return;
        attempts++;
      } else {
        System.err.printf("[SENSOR %s] Borda rejeitou medição: %s%n", name, response);
        return;
      }
    }
  }

  private String readMeasurements() {
    if (byzantine) {
      return String.join("|", "600.0", "850.0", Double.toString(pressure),
          Double.toString(temperature), Double.toString(humidity));
    }
    return String.join("|", Double.toString(rain), Double.toString(wind),
        Double.toString(pressure), Double.toString(temperature), Double.toString(humidity));
  }

  public static void main(String[] args) {
    if (args.length < 6) {
      throw new IllegalArgumentException(
          "Uso: SensorDevice <id> <zona> <usuario> <senha> <hostAuth> <portaAuth> [--byzantine] [--rain=valor] [--wind=valor] [--pressure=valor]");
    }
    SensorDevice sensor = new SensorDevice(DeviceModelType.PRECIPITACAO, 0, 0, args[0],
        args[2], args[3], args[4], Integer.parseInt(args[5]));
    for (int i = 6; i < args.length; i++) {
      String option = args[i];
      if (option.equals("--byzantine"))
        sensor.setByzantine(true);
      else if (option.startsWith("--rain="))
        sensor.setRain(Double.parseDouble(option.substring(7)));
      else if (option.startsWith("--wind="))
        sensor.setWind(Double.parseDouble(option.substring(7)));
      else if (option.startsWith("--pressure="))
        sensor.setPressure(Double.parseDouble(option.substring(11)));
    }
    sensor.run();
  }
}
