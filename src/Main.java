import utils.Processos;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.List;

public final class Main {
  private static final String HOST = "127.0.0.1";
  private static final int AUTH_PORT = 3009;

  private record Opcao(int numero, String rotulo, String... analises) {
  }

  private static final List<Opcao> MENU = List.of(
      new Opcao(1, "Consultar pressão e todas as análises",
          "ATMOSPHERIC_PRESSURE", "FLOOD_RISK", "NOWCASTING", "FRONT_MOVEMENT",
          "EXTREMES", "SENSOR_HEALTH"),
      new Opcao(2, "Consultar pressão atmosférica", "ATMOSPHERIC_PRESSURE"),
      new Opcao(3, "Consultar risco de alagamento (chuva)", "FLOOD_RISK"),
      new Opcao(4, "Consultar saúde dos sensores", "SENSOR_HEALTH"),
      new Opcao(5, "Consultar nowcasting", "NOWCASTING"),
      new Opcao(6, "Consultar movimento de frente", "FRONT_MOVEMENT"),
      new Opcao(7, "Consultar extremos", "EXTREMES"),
      new Opcao(0, "Encerrar a simulação"));

  private Main() {
  }

  public static void main(String[] args) throws Exception {
    System.out.println("[MAIN] Iniciando a simulação distribuída.");
    Processos.iniciar("auth.Bootstrap", Integer.toString(AUTH_PORT), HOST);
    Thread.sleep(1000);

    for (int id = 1; id <= 3; id++)
      Processos.iniciar("server.datacenter.StorageNode", Integer.toString(id));
    Thread.sleep(2000);

    for (int id = 1; id <= 3; id++)
      Processos.iniciar("server.datacenter.Cluster", Integer.toString(id));
    Thread.sleep(2000);

    Processos.iniciar("server.edgeLayer.Edge", "Borda-Norte", "10000", HOST,
        Integer.toString(AUTH_PORT));
    Processos.iniciar("server.edgeLayer.Edge", "Borda-Sul", "10001", HOST,
        Integer.toString(AUTH_PORT));
    Thread.sleep(2000);

    for (int id = 1; id <= 5; id++) {
      iniciarSensor("Norte", "NORTH", id, args);
      iniciarSensor("Sul", "SOUTH", id, args);
    }

    Thread.sleep(15000);
    Processos.definirSaidaDosServicosVisivel(false);
    limparTerminal();
    System.out.println("[MAIN] Coleta concluída. Logs dos serviços serão exibidos entre as consultas.");
    executarMenu();
    Processos.definirSaidaDosServicosVisivel(true);
    Processos.encerrarTodos();
    Processos.exibirLogsDosServicosPendentes();
  }

  private static void executarMenu() throws IOException, InterruptedException {
    BufferedReader entrada = new BufferedReader(new InputStreamReader(System.in));
    while (true) {
      exibirMenu();
      String linha;
      try {
        linha = entrada.readLine();
      } catch (IOException exception) {
        System.out.println("[MAIN] Não foi possível ler a entrada; encerrando.");
        return;
      }
      if (linha == null) {
        System.out.println("[MAIN] Entrada encerrada; executando as consultas padrão.");
        consultar("FLOOD_RISK", "ATMOSPHERIC_PRESSURE");
        exibirLogsDosServicos();
        return;
      }
      linha = linha.trim();
      if (linha.isEmpty())
        continue;
      int escolha;
      try {
        escolha = Integer.parseInt(linha);
      } catch (NumberFormatException exception) {
        System.out.println("[MAIN] Opção inválida. Digite um número do menu.");
        continue;
      }
      if (escolha == 0)
        return;
      Opcao opcao = MENU.stream()
          .filter(item -> item.numero() == escolha)
          .findFirst()
          .orElse(null);
      if (opcao == null) {
        System.out.println("[MAIN] Opção inválida. Digite um número do menu.");
        continue;
      }
      consultar(opcao.analises());
      exibirLogsDosServicos();
      limparTerminal();
    }
  }

  private static void exibirLogsDosServicos() {
    System.out.println();
    System.out.println("[MAIN] Logs acumulados dos serviços (Compute, Storage e demais processos):");
    Processos.exibirLogsDosServicosPendentes();
  }

  private static void limparTerminal() {
    if (System.console() != null)
      System.out.print("\033[H\033[2J");
    System.out.flush();
  }

  private static void exibirMenu() {
    System.out.println();
    System.out.println("========================================");
    System.out.println(" DASHBOARD");
    System.out.println("========================================");
    for (Opcao opcao : MENU)
      System.out.printf(" %d. %s%n", opcao.numero(), opcao.rotulo());
    System.out.print("Escolha uma opção: ");
  }

  private static void consultar(String... analises) throws IOException, InterruptedException {
    System.out.println();
    System.out.println("[MAIN] Consultando o Dashboard via HTTP: " + String.join(", ", analises));
    Process dashboard = Processos.iniciarVisivel("client.Dashboard", analises);
    dashboard.waitFor();
  }

  private static void iniciarSensor(String zonaNome, String zona, int id, String[] opcoes)
      throws java.io.IOException {
    String sensor = String.format("Sensor_%s_%02d", zonaNome, id);
    String[] argumentos = new String[6 + opcoes.length];
    argumentos[0] = sensor;
    argumentos[1] = zona;
    argumentos[2] = sensor;
    argumentos[3] = "sensor-" + sensor;
    argumentos[4] = HOST;
    argumentos[5] = Integer.toString(AUTH_PORT);
    System.arraycopy(opcoes, 0, argumentos, 6, opcoes.length);
    Processos.iniciar("devices.SensorDevice", argumentos);
  }
}
