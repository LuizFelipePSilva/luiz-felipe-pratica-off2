package utils;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.BooleanSupplier;

public final class Processos {
  private static final List<Process> ativos = new ArrayList<>();
  private static final ConcurrentLinkedQueue<String> logsDosServicosPendentes = new ConcurrentLinkedQueue<>();
  private static volatile boolean saidaDosServicosVisivel = true;

  static {
    Runtime.getRuntime().addShutdownHook(new Thread(Processos::encerrarTodos));
  }

  private Processos() {
  }

  public static Process iniciar(String classe, String... args) throws IOException {
    return iniciar(false, classe, args);
  }

  public static Process iniciarVisivel(String classe, String... args) throws IOException {
    return iniciar(true, classe, args);
  }

  public static void definirSaidaDosServicosVisivel(boolean visivel) {
    saidaDosServicosVisivel = visivel;
  }

  public static void exibirLogsDosServicosPendentes() {
    String linha;
    synchronized (System.out) {
      while ((linha = logsDosServicosPendentes.poll()) != null)
        System.out.println(linha);
    }
  }

  private static Process iniciar(boolean sempreVisivel, String classe, String... args)
      throws IOException {
    List<String> comando = new ArrayList<>();
    comando.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    comando.add("-cp");
    comando.add(classpathFilho());
    comando.add(classe);
    comando.addAll(Arrays.asList(args));

    Process processo = new ProcessBuilder(comando).start();
    BooleanSupplier visivel = sempreVisivel ? () -> true : () -> saidaDosServicosVisivel;
    encaminharSaida(processo.getInputStream(), System.out, visivel, classe + "-stdout");
    encaminharSaida(processo.getErrorStream(), System.err, visivel, classe + "-stderr");
    synchronized (ativos) {
      ativos.add(processo);
    }
    return processo;
  }

  private static void encaminharSaida(InputStream entrada, java.io.PrintStream destino,
      BooleanSupplier visivel, String nomeThread) {
    Thread thread = new Thread(() -> {
      try (BufferedReader leitor = new BufferedReader(
          new InputStreamReader(entrada, StandardCharsets.UTF_8))) {
        String linha;
        while ((linha = leitor.readLine()) != null) {
          if (visivel.getAsBoolean()) {
            synchronized (destino) {
              destino.println(linha);
            }
          } else {
            logsDosServicosPendentes.add(linha);
          }
        }
      } catch (IOException ignored) {
      }
    }, "process-output-" + nomeThread);
    thread.setDaemon(true);
    thread.start();
  }

  private static String classpathFilho() {
    String classpath = System.getProperty("java.class.path", ".");
    try {
      URI origem = Processos.class.getProtectionDomain().getCodeSource().getLocation().toURI();
      return classpath + File.pathSeparator + Path.of(origem);
    } catch (Exception ignored) {
      return classpath;
    }
  }

  public static void encerrarTodos() {
    List<Process> encerrando;
    synchronized (ativos) {
      encerrando = new ArrayList<>(ativos);
      ativos.clear();
    }
    encerrando.forEach(Process::destroy);
    for (Process processo : encerrando) {
      try {
        processo.waitFor();
      } catch (InterruptedException exception) {
        Thread.currentThread().interrupt();
        processo.destroyForcibly();
        return;
      }
    }
  }
}
