package raft;

import java.rmi.Naming;
import java.rmi.registry.LocateRegistry;

public class RaftServer {
    public static void main(String[] args) throws Exception {
        int nodeId = Integer.parseInt(args[0]);
        int port = 1098 + nodeId;              

        LocateRegistry.createRegistry(port);

        RaftNodeImpl node = new RaftNodeImpl(nodeId);

        Naming.rebind("rmi://localhost:" + port + "/RaftNode" + nodeId, node);
        System.out.println("Node " + nodeId + " registered on port " + port);

       node.connectToPeers();
Thread.sleep(3000);
node.startElectionTimer();

        System.out.println("Node " + nodeId + " ready!");
    }
}