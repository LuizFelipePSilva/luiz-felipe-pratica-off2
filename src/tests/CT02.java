package tests;

import utils.Processos;

public final class CT02 {
  public static void main(String[] args) throws Exception {
    System.out.println("===== CT-02 Ruído Bizantino =====");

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

    Process[] sensores = new Process[5];
    for (int id = 1; id <= 5; id++) {
      String sensor = String.format("Sensor_Norte_%02d", id);
      sensores[id - 1] = Processos.iniciar("devices.SensorDevice", sensor, "NORTH", sensor,
          "sensor-" + sensor, "127.0.0.1", "3009");
    }

    Thread.sleep(5_000);
    sensores[2].destroy();
    sensores[2].waitFor();
    Thread.sleep(500);
    Processos.iniciar("devices.SensorDevice", "Sensor_Norte_03", "NORTH", "Sensor_Norte_03",
        "sensor-Sensor_Norte_03", "127.0.0.1", "3009", "--byzantine");

    Thread.sleep(20_000);
    Processos.encerrarTodos();
  }
}
