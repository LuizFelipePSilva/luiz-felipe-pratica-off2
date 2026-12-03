package server.datacenter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

public class StorageNode extends UnicastRemoteObject implements StorageRemote, RaftRemote, Runnable {
  private enum Role {
    FOLLOWER, CANDIDATE, LEADER
  }

  private final int id;
  private final Path directory;
  private final Path logFile;
  private final Path metadataFile;
  private final List<RaftMessages.Entry> log = new ArrayList<>();
  private final long[] nextIndex = new long[4];
  private final boolean[] peerFailureLogged = new boolean[4];
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

  private volatile boolean running = true;
  private volatile Registry registry;
  private Role role = Role.FOLLOWER;
  private long currentTerm;
  private int votedFor = -1;
  private int leaderId = -1;
  private long commitIndex;
  private long lastHeartbeatAt;
  private long electionTimeoutMillis;

  public StorageNode(int id) throws RemoteException, IOException {
    super(DatacenterConfig.storageObjectPort(id));
    if (id < 1 || id > 3)
      throw new IllegalArgumentException("ID de Storage deve ser 1..3");
    this.id = id;
    this.directory = Path.of("data", "storage-node-" + id);
    this.logFile = directory.resolve("raft.log");
    this.metadataFile = directory.resolve("raft.meta");
    Files.createDirectories(directory);
    loadState();
    lastHeartbeatAt = System.currentTimeMillis();
    resetElectionTimeout();
  }

  public void start() throws RemoteException {
    System.setProperty("java.rmi.server.hostname", DatacenterConfig.HOST);
    registry = LocateRegistry.createRegistry(DatacenterConfig.storageRegistryPort(id));
    registry.rebind("Storage-Node-" + id, this);
    System.out.printf("[STORAGE-%d] RMI ativo; estado=%s term=%d log=%d%n", id, role, currentTerm, log.size());
    scheduler.scheduleAtFixedRate(this::tick, 50, 50, TimeUnit.MILLISECONDS);
    scheduler.scheduleAtFixedRate(this::leaderHeartbeat, 100, 150, TimeUnit.MILLISECONDS);
  }

  @Override
  public void run() {
    try {
      start();
      new CountDownLatch(1).await();
    } catch (Exception exception) {
      if (running)
        System.err.printf("[STORAGE-%d] Falha ao iniciar: %s%n", id, exception.getMessage());
    }
  }

  public void stop() {
    running = false;
    scheduler.shutdownNow();
    try {
      UnicastRemoteObject.unexportObject(this, true);
    } catch (Exception ignored) {
    }
  }

  @Override
  public RaftMessages.VoteResponse requestVote(RaftMessages.VoteRequest request) throws RemoteException {
    synchronized (this) {
      if (request.term() < currentTerm)
        return new RaftMessages.VoteResponse(currentTerm, false);
      if (request.term() > currentTerm)
        becomeFollower(request.term(), -1);

      long lastIndex = log.size();
      long lastTerm = lastIndex == 0 ? 0 : log.get((int) lastIndex - 1).term();
      boolean candidateLogIsCurrent = request.lastLogTerm() > lastTerm
          || (request.lastLogTerm() == lastTerm && request.lastLogIndex() >= lastIndex);
      boolean canVote = votedFor == -1 || votedFor == request.candidateId();
      boolean granted = canVote && candidateLogIsCurrent;
      if (granted) {
        votedFor = request.candidateId();
        lastHeartbeatAt = System.currentTimeMillis();
        resetElectionTimeout();
        persistMetadata();
      }
      return new RaftMessages.VoteResponse(currentTerm, granted);
    }
  }

  @Override
  public RaftMessages.AppendResponse appendEntries(RaftMessages.AppendRequest request) throws RemoteException {
    synchronized (this) {
      if (request.term() < currentTerm)
        return new RaftMessages.AppendResponse(currentTerm, false, log.size());
      if (request.term() > currentTerm || role != Role.FOLLOWER || leaderId != request.leaderId()) {
        becomeFollower(request.term(), request.leaderId());
      }
      lastHeartbeatAt = System.currentTimeMillis();
      resetElectionTimeout();

      if (request.previousIndex() > log.size()) {
        return new RaftMessages.AppendResponse(currentTerm, false, log.size());
      }
      if (request.previousIndex() > 0) {
        RaftMessages.Entry previous = log.get((int) request.previousIndex() - 1);
        if (previous.term() != request.previousTerm()) {
          return new RaftMessages.AppendResponse(currentTerm, false, request.previousIndex() - 1);
        }
      }

      boolean changed = false;
      for (RaftMessages.Entry incoming : request.entries()) {
        if (incoming.index() <= log.size()) {
          RaftMessages.Entry existing = log.get((int) incoming.index() - 1);
          if (existing.term() == incoming.term() && existing.batch().id().equals(incoming.batch().id()))
            continue;
          if (incoming.index() <= commitIndex) {
            return new RaftMessages.AppendResponse(currentTerm, false, commitIndex);
          }
          truncateFrom(incoming.index());
          changed = true;
        }
        if (incoming.index() != log.size() + 1) {
          return new RaftMessages.AppendResponse(currentTerm, false, log.size());
        }
        log.add(incoming);
        changed = true;
      }
      if (changed)
        persistLog();

      long newCommit = Math.min(request.leaderCommit(), log.size());
      if (newCommit > commitIndex) {
        commitIndex = newCommit;
        persistMetadata();

      }
      return new RaftMessages.AppendResponse(currentTerm, true,
          request.previousIndex() + request.entries().size());
    }
  }

  @Override
  public RaftMessages.Status status() {
    synchronized (this) {
      return new RaftMessages.Status(id, role.name(), leaderId, currentTerm, commitIndex);
    }
  }

  @Override
  public RaftMessages.PersistResult persistBatch(Batch batch) throws RemoteException {
    System.out.printf("[STORAGE-%d] RPC PersistBatch batch=%s%n", id, batch.id());
    long index;
    long term;
    synchronized (this) {
      if (role != Role.LEADER) {
        return new RaftMessages.PersistResult(false, leaderId, currentTerm, -1, 0, "not-leader");
      }
      RaftMessages.Entry existing = findByBatchId(batch.id());
      if (existing != null && existing.index() <= commitIndex) {
        return new RaftMessages.PersistResult(true, id, currentTerm, existing.index(), 2, "already-committed");
      }
      term = currentTerm;
      if (existing == null) {
        index = log.size() + 1L;
        log.add(new RaftMessages.Entry(index, term, batch));
        persistLog();
      } else {
        index = existing.index();
      }
    }

    int acknowledgements = 1; // o líder conta depois de persistir localmente
    for (int followerId = 1; followerId <= 3; followerId++) {
      if (followerId == id)
        continue;
      if (replicateTo(followerId, index))
        acknowledgements++;
    }

    synchronized (this) {
      if (term != currentTerm || role != Role.LEADER) {
        return new RaftMessages.PersistResult(false, leaderId, currentTerm, index,
            acknowledgements, "leadership-changed");
      }
      if (acknowledgements >= 2) {
        commitIndex = Math.max(commitIndex, index);
        persistMetadata();
        System.out.printf("[STORAGE-%d] Batch %s COMMIT index=%d quorum=%d/3%n",
            id, batch.id(), index, acknowledgements);
      } else {
        System.err.printf("[STORAGE-%d] Batch %s sem quórum (ACK=%d/3); manterá entrada pendente%n",
            id, batch.id(), acknowledgements);
      }
    }
    if (acknowledgements >= 2) {
      for (int followerId = 1; followerId <= 3; followerId++)
        if (followerId != id)
          replicateTo(followerId, index);
      return new RaftMessages.PersistResult(true, id, term, index, acknowledgements, "committed");
    }
    return new RaftMessages.PersistResult(false, id, term, index, acknowledgements, "no-quorum");
  }

  @Override
  public List<Batch> queryHistory(String zone) {
    synchronized (this) {
      List<Batch> result = new ArrayList<>();
      long lastCommitted = Math.min(commitIndex, log.size());
      for (int i = 0; i < lastCommitted; i++) {
        Batch batch = log.get(i).batch();
        if (zone == null || zone.equalsIgnoreCase("ALL") || zone.equalsIgnoreCase(batch.zone())) {
          result.add(batch);
        }
      }
      result.sort(java.util.Comparator.comparingLong(Batch::windowStart).thenComparing(Batch::id));
      return result;
    }
  }

  private void tick() {
    if (!running)
      return;
    boolean electionDue;
    synchronized (this) {
      electionDue = role != Role.LEADER
          && System.currentTimeMillis() - lastHeartbeatAt >= electionTimeoutMillis;
    }
    if (electionDue)
      startElection();
  }

  private void startElection() {
    long term;
    RaftMessages.VoteRequest request;
    synchronized (this) {
      if (!running || role == Role.LEADER)
        return;
      role = Role.CANDIDATE;
      currentTerm++;
      term = currentTerm;
      votedFor = id;
      leaderId = -1;
      lastHeartbeatAt = System.currentTimeMillis();
      resetElectionTimeout();
      persistMetadata();
      long lastIndex = log.size();
      long lastTerm = lastIndex == 0 ? 0 : log.get((int) lastIndex - 1).term();
      request = new RaftMessages.VoteRequest(term, id, lastIndex, lastTerm);
    }

    int votes = 1;
    for (int peerId = 1; peerId <= 3; peerId++) {
      if (peerId == id)
        continue;
      try {
        RaftRemote peer = raftPeer(peerId);
        RaftMessages.VoteResponse response = peer.requestVote(request);
        synchronized (this) {
          if (response.term() > currentTerm) {
            becomeFollower(response.term(), -1);
            return;
          }
        }
        if (response.granted())
          votes++;
      } catch (Exception ignored) {
      }
    }

    synchronized (this) {
      if (role != Role.CANDIDATE || currentTerm != term || votes < 2)
        return;
      role = Role.LEADER;
      leaderId = id;
      for (int peerId = 1; peerId <= 3; peerId++)
        nextIndex[peerId] = log.size() + 1L;
      lastHeartbeatAt = System.currentTimeMillis();
      System.out.printf("[STORAGE-%d] Raft Leader term=%d votos=%d/3%n", id, term, votes);
    }
    leaderHeartbeat();
  }

  private void leaderHeartbeat() {
    long term;
    synchronized (this) {
      if (!running || role != Role.LEADER)
        return;
      term = currentTerm;
    }
    for (int peerId = 1; peerId <= 3; peerId++) {
      if (peerId != id)
        replicateTo(peerId, Long.MAX_VALUE);
    }
    synchronized (this) {
      if (role == Role.LEADER && currentTerm == term)
        lastHeartbeatAt = System.currentTimeMillis();
    }
  }

  private boolean replicateTo(int peerId, long requiredIndex) {
    for (int attempt = 0; attempt < 5; attempt++) {
      RaftMessages.AppendRequest request;
      synchronized (this) {
        if (role != Role.LEADER)
          return false;
        long next = Math.max(1,
            Math.min(nextIndex[peerId] == 0 ? log.size() + 1L : nextIndex[peerId], log.size() + 1L));
        long previous = next - 1;
        long previousTerm = previous == 0 ? 0 : log.get((int) previous - 1).term();
        List<RaftMessages.Entry> entries = new ArrayList<>();
        for (long index = next; index <= log.size(); index++)
          entries.add(log.get((int) index - 1));
        request = new RaftMessages.AppendRequest(currentTerm, id, previous, previousTerm, entries, commitIndex);
      }
      try {
        RaftMessages.AppendResponse response = raftPeer(peerId).appendEntries(request);
        synchronized (this) {
          if (response.term() > currentTerm) {
            becomeFollower(response.term(), -1);
            return false;
          }
          if (response.accepted()) {
            peerFailureLogged[peerId] = false;
            nextIndex[peerId] = response.matchIndex() + 1;
            if (requiredIndex == Long.MAX_VALUE || response.matchIndex() >= requiredIndex)
              return true;
            return false;
          }
          nextIndex[peerId] = Math.max(1, Math.min(nextIndex[peerId] - 1, response.matchIndex() + 1));
          logPeerFailure(peerId,
              "rejeitou/está atrasado; tentando reenviar log a partir do índice " + nextIndex[peerId]);
        }
      } catch (Exception exception) {
        logPeerFailure(peerId, "AppendEntries falhou: " + exception.getMessage());
        return false;
      }
    }
    return false;
  }

  private void logPeerFailure(int peerId, String message) {
    synchronized (this) {
      if (peerFailureLogged[peerId])
        return;
      peerFailureLogged[peerId] = true;
    }
    System.err.printf("[STORAGE-%d] Storage-%d %s%n", id, peerId, message);
  }

  private RaftRemote raftPeer(int peerId) throws Exception {
    Registry peerRegistry = LocateRegistry.getRegistry(DatacenterConfig.storageHost(peerId),
        DatacenterConfig.storageRegistryPort(peerId));
    return (RaftRemote) peerRegistry.lookup("Storage-Node-" + peerId);
  }

  private RaftMessages.Entry findByBatchId(String batchId) {
    for (RaftMessages.Entry entry : log)
      if (entry.batch().id().equals(batchId))
        return entry;
    return null;
  }

  private void becomeFollower(long term, int newLeaderId) {
    if (term > currentTerm) {
      currentTerm = term;
      votedFor = -1;
    }
    role = Role.FOLLOWER;
    leaderId = newLeaderId;
    lastHeartbeatAt = System.currentTimeMillis();
    resetElectionTimeout();
    persistMetadata();
  }

  private void resetElectionTimeout() {
    electionTimeoutMillis = ThreadLocalRandom.current().nextLong(700, 1201);
  }

  private void truncateFrom(long index) {
    while (log.size() >= index)
      log.remove(log.size() - 1);
  }

  private void loadState() throws IOException {
    if (Files.exists(metadataFile)) {
      String[] metadata = Files.readString(metadataFile).trim().split("\\|");
      if (metadata.length >= 3) {
        currentTerm = Long.parseLong(metadata[0]);
        votedFor = Integer.parseInt(metadata[1]);
        commitIndex = Long.parseLong(metadata[2]);
      }
    }
    if (Files.exists(logFile)) {
      for (String line : Files.readAllLines(logFile, StandardCharsets.UTF_8)) {
        if (line.isBlank())
          continue;
        String decoded = new String(Base64.getDecoder().decode(line), StandardCharsets.UTF_8);
        String[] parts = decoded.split("\\|", 3);
        Batch batch = Batch.fromWire(parts[2]);
        log.add(new RaftMessages.Entry(Long.parseLong(parts[0]), Long.parseLong(parts[1]), batch));
      }
    }
    commitIndex = Math.min(commitIndex, log.size());
  }

  private void persistLog() {
    try {
      StringBuilder contents = new StringBuilder();
      for (RaftMessages.Entry entry : log) {
        String line = entry.index() + "|" + entry.term() + "|" + entry.batch().toWire();
        contents.append(Base64.getEncoder().encodeToString(line.getBytes(StandardCharsets.UTF_8))).append('\n');
      }
      Files.writeString(logFile, contents, StandardCharsets.UTF_8,
          StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
    } catch (IOException exception) {
      throw new IllegalStateException("Falha ao persistir log do Storage-" + id, exception);
    }
  }

  private void persistMetadata() {
    try {
      Files.writeString(metadataFile, currentTerm + "|" + votedFor + "|" + commitIndex,
          StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
    } catch (IOException exception) {
      throw new IllegalStateException("Falha ao persistir metadados do Storage-" + id, exception);
    }
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 1)
      throw new IllegalArgumentException("Uso: StorageNode <id 1..3>");
    new StorageNode(Integer.parseInt(args[0])).run();
  }
}
