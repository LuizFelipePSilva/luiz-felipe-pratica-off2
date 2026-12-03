package tests;

import utils.Processos;

public final class CT05 {
  public static void main(String[] args) throws Exception {
    System.out.println("===== CT-05 Failover do Compute =====");

    Processos.iniciar("auth.Bootstrap", "3009", "127.0.0.1");
    Thread.sleep(1_000);
    for (int id = 1; id <= 3; id++)
      Processos.iniciar("server.datacenter.StorageNode", Integer.toString(id));
    Thread.sleep(3_000);
    Process[] computes = new Process[3];
    for (int id = 1; id <= 3; id++)
      computes[id - 1] = Processos.iniciar("server.datacenter.Cluster", Integer.toString(id));
    Thread.sleep(4_000);

    Processos.iniciar("server.edgeLayer.Edge", "Borda-Norte", "10000", "127.0.0.1", "3009");
    Processos.iniciar("server.edgeLayer.Edge", "Borda-Sul", "10001", "127.0.0.1", "3009");
    Thread.sleep(3_000);

    for (int id = 1; id <= 5; id++) {
      String norte = String.format("Sensor_Norte_%02d", id);
      String sul = String.format("Sensor_Sul_%02d", id);
      Processos.iniciar("devices.SensorDevice", norte, "NORTH", norte, "sensor-" + norte,
          "127.0.0.1", "3009");
      Processos.iniciar("devices.SensorDevice", sul, "SOUTH", sul, "sensor-" + sul,
          "127.0.0.1", "3009");
    }

    Processos.iniciar("client.Dashboard", "--watch");
    Thread.sleep(15_000);
    System.out.println("Encerrando Server-3 para observar a eleição do próximo líder.");
    computes[2].destroy();
    computes[2].waitFor();

    Thread.sleep(25_000);
    Processos.encerrarTodos();
  }
}
