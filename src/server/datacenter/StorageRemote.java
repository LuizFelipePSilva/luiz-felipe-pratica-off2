package server.datacenter;

import java.rmi.Remote;
import java.rmi.RemoteException;
import java.util.List;

public interface StorageRemote extends Remote {
  RaftMessages.PersistResult persistBatch(Batch batch) throws RemoteException;

  List<Batch> queryHistory(String zone) throws RemoteException;

  RaftMessages.Status status() throws RemoteException;
}
