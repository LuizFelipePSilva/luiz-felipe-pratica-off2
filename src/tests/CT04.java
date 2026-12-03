package tests;

import communication.TCP;
import utils.Processos;

public final class CT04 {
  public static void main(String[] args) throws Exception {
    System.out.println("===== CT-04 Store-and-Forward & Relógio =====");

    Processos.iniciar("auth.Bootstrap", "3009", "127.0.0.1");
    Thread.sleep(1_000);
    for (int id = 1; id <= 3; id++)
      Processos.iniciar("server.datacenter.StorageNode", Integer.toString(id));
    Thread.sleep(3_000);
    for (int id = 1; id <= 3; id++)
      Processos.iniciar("server.datacenter.Cluster", Integer.toString(id));
    Thread.sleep(4_000);

    Processos.iniciar("server.edgeLayer.Edge", "Borda-Norte", "10000", "127.0.0.1", "3009");
    Processos.iniciar("server.edgeLayer.Edge", "Borda-Sul", "10001", "127.0.0.1", "3009");
    Thread.sleep(3_000);
    for (int id = 1; id <= 5; id++) {
      String sensor = String.format("Sensor_Norte_%02d", id);
      Processos.iniciar("devices.SensorDevice", sensor, "NORTH", sensor, "sensor-" + sensor,
          "127.0.0.1", "3009");
    }

    Thread.sleep(5_000);
    try (TCP tcp = TCP.connect("127.0.0.1", 10100, 1_500)) {
      tcp.send("DRIFT|10000");
      System.out.println("Controle Borda-Norte: " + tcp.receiveText());
    }
    try (TCP tcp = TCP.connect("127.0.0.1", 10100, 1_500)) {
      tcp.send("SYNC");
      System.out.println("Controle Borda-Norte: " + tcp.receiveText());
    }
    try (TCP tcp = TCP.connect("127.0.0.1", 10100, 1_500)) {
      tcp.send("OFFLINE");
      System.out.println("Controle Borda-Norte: " + tcp.receiveText());
    }

    Thread.sleep(15_000);
    try (TCP tcp = TCP.connect("127.0.0.1", 10100, 1_500)) {
      tcp.send("PENDING");
      System.out.println("Controle Borda-Norte: " + tcp.receiveText());
    }
    try (TCP tcp = TCP.connect("127.0.0.1", 10100, 1_500)) {
      tcp.send("ONLINE");
      System.out.println("Controle Borda-Norte: " + tcp.receiveText());
    }

    Thread.sleep(15_000);
    Processos.encerrarTodos();
  }
}
