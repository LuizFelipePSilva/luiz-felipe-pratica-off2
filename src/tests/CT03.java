package tests;

import utils.Processos;

public final class CT03 {
  public static void main(String[] args) throws Exception {
    System.out.println("===== CT-03 Replicação Compute -> Storage =====");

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

    for (int id = 1; id <= 4; id++) {
      String sensor = String.format("Sensor_Norte_%02d", id);
      Processos.iniciar("devices.SensorDevice", sensor, "NORTH", sensor, "sensor-" + sensor,
          "127.0.0.1", "3009", "--rain=80", "--wind=90", "--pressure=990");
    }
    Processos.iniciar("devices.SensorDevice", "Sensor_Norte_05", "NORTH", "Sensor_Norte_05",
        "sensor-Sensor_Norte_05", "127.0.0.1", "3009");

    Thread.sleep(24_000);
    Processos.encerrarTodos();
  }
}
