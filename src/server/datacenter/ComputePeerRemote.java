package server.datacenter;

import java.rmi.Remote;
import java.rmi.RemoteException;

public interface ComputePeerRemote extends Remote {
  boolean election(int senderId) throws RemoteException;

  void announceCoordinator(int coordinatorId) throws RemoteException;

  void heartbeat(int coordinatorId) throws RemoteException;

  int getCoordinatorId() throws RemoteException;

  String analyze(String analysisName) throws RemoteException;
}
