package server.datacenter;

import java.io.Serializable;
import java.util.List;

public final class RaftMessages {
  private RaftMessages() {
  }

  public record Entry(long index, long term, Batch batch) implements Serializable {
    private static final long serialVersionUID = 1L;
  }

  public record VoteRequest(long term, int candidateId, long lastLogIndex, long lastLogTerm)
      implements Serializable {
    private static final long serialVersionUID = 1L;
  }

  public record VoteResponse(long term, boolean granted) implements Serializable {
    private static final long serialVersionUID = 1L;
  }

  public record AppendRequest(long term, int leaderId, long previousIndex, long previousTerm,
      List<Entry> entries, long leaderCommit) implements Serializable {
    private static final long serialVersionUID = 1L;
  }

  public record AppendResponse(long term, boolean accepted, long matchIndex) implements Serializable {
    private static final long serialVersionUID = 1L;
  }

  public record Status(int nodeId, String role, int leaderId, long term, long commitIndex)
      implements Serializable {
    private static final long serialVersionUID = 1L;
  }

  public record PersistResult(boolean committed, int leaderId, long term, long index, int acknowledgements,
      String message) implements Serializable {
    private static final long serialVersionUID = 1L;
  }
}
