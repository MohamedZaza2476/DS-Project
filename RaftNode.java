package raft;

import java.rmi.Remote;
import java.rmi.RemoteException;

public interface RaftNode extends Remote {

    VoteResponse requestVote(int term, int candidateId) 
        throws RemoteException;

    boolean appendEntries(int term, int leaderId,
                          String key, String value, boolean isHeartbeat)
        throws RemoteException;

    String clientGet(String key) throws RemoteException;
    boolean clientPut(String key, String value) throws RemoteException;

    int getLeaderId() throws RemoteException;
}