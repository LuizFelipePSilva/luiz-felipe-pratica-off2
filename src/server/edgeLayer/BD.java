package server.edgeLayer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;

public class BD {
  private final Queue<String> pending = new ArrayDeque<>();
  private final Path queueFile;

  public BD(String edgeId) {
    String safeName = edgeId.replaceAll("[^A-Za-z0-9_-]", "_");
    queueFile = Path.of("data", "edge-" + safeName + ".queue");
    try {
      Files.createDirectories(queueFile.getParent());
      if (Files.exists(queueFile)) {
        for (String line : Files.readAllLines(queueFile, StandardCharsets.UTF_8)) {
          if (!line.isBlank())
            pending.add(line);
        }
      }
    } catch (IOException exception) {
      throw new IllegalStateException("Não foi possível carregar cache local da Borda", exception);
    }
  }

  public synchronized void enqueue(String batch) {
    pending.add(batch);
    persist();
  }

  public synchronized String peek() {
    return pending.peek();
  }

  public synchronized void acknowledge(String batch) {
    if (batch.equals(pending.peek())) {
      pending.remove();
      persist();
    }
  }

  public synchronized int pendingCount() {
    return pending.size();
  }

  public synchronized List<String> pendingBatches() {
    return new ArrayList<>(pending);
  }

  private void persist() {
    try {
      String content = String.join("\n", pending);
      if (!content.isEmpty())
        content += "\n";
      Files.writeString(queueFile, content, StandardCharsets.UTF_8,
          StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
    } catch (IOException exception) {
      throw new IllegalStateException("Falha ao persistir cache local da Borda", exception);
    }
  }
}
