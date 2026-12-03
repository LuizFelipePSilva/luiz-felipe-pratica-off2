package client;

import server.datacenter.DatacenterConfig;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Cliente do Datacenter. Toda a comunicação com o cluster é feita por HTTP. */
public class Dashboard {
  private static final List<String> ANALYSES = List.of(
      "NOWCASTING", "FLOOD_RISK", "FRONT_MOVEMENT", "EXTREMES", "SENSOR_HEALTH",
      "ATMOSPHERIC_PRESSURE");
  private static final HttpClient HTTP = HttpClient.newBuilder()
      .connectTimeout(Duration.ofSeconds(2))
      .build();

  public static void main(String[] args) throws InterruptedException {
    boolean watch = Arrays.asList(args).contains("--watch");
    List<String> requested = Arrays.stream(args)
        .filter(arg -> !arg.equals("--watch"))
        .map(arg -> arg.toUpperCase(Locale.ROOT))
        .toList();
    List<String> analyses = requested.isEmpty() ? ANALYSES : requested;
    Map<String, String> previous = new HashMap<>();
    do {
      for (String analysis : analyses) {
        String result = query(analysis);
        if (!watch || !result.equals(previous.put(analysis, result)))
          System.out.println("[DASHBOARD] " + analysis + ": " + result);
      }
      if (watch)
        Thread.sleep(5000);
    } while (watch);
  }

  private static String query(String analysis) {
    long deadline = System.currentTimeMillis() + 3_000;
    do {
      for (int id = 1; id <= 3; id++) {
        try {
          URI uri = URI.create("http://" + DatacenterConfig.computeHost(id) + ":"
              + DatacenterConfig.computeHttpPort(id) + "/api/analyses/" + analysis);
          HttpRequest request = HttpRequest.newBuilder(uri)
              .timeout(Duration.ofSeconds(1))
              .GET()
              .build();
          HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
          if (response.statusCode() == 200) {
            String result = jsonStringField(response.body(), "result");
            if (result != null)
              return result;
          }
        } catch (Exception ignored) {
          // Tenta o próximo Compute ou aguarda uma nova eleição.
        }
      }
      try {
        Thread.sleep(250);
      } catch (InterruptedException exception) {
        Thread.currentThread().interrupt();
        break;
      }
    } while (System.currentTimeMillis() < deadline);
    return "Nenhum líder Compute respondeu";
  }

  private static String jsonStringField(String json, String name) {
    String marker = "\"" + name + "\":\"";
    int start = json.indexOf(marker);
    if (start < 0)
      return null;
    start += marker.length();
    StringBuilder value = new StringBuilder();
    boolean escaped = false;
    for (int index = start; index < json.length(); index++) {
      char character = json.charAt(index);
      if (escaped) {
        value.append(switch (character) {
          case 'n' -> '\n';
          case 'r' -> '\r';
          case 't' -> '\t';
          default -> character;
        });
        escaped = false;
      } else if (character == '\\') {
        escaped = true;
      } else if (character == '"') {
        return value.toString();
      } else {
        value.append(character);
      }
    }
    return null;
  }
}
