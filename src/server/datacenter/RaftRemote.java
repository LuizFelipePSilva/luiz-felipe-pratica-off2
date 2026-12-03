package server.datacenter;

import java.rmi.Remote;
import java.rmi.RemoteException;

public interface RaftRemote extends Remote {
  RaftMessages.VoteResponse requestVote(RaftMessages.VoteRequest request) throws RemoteException;

  RaftMessages.AppendResponse appendEntries(RaftMessages.AppendRequest request) throws RemoteException;

  RaftMessages.Status status() throws RemoteException;
}
