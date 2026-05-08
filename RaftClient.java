package raft;

import java.rmi.Naming;

public class RaftClient {
    private static final int[] ports = {1099, 1100, 1101};
    private RaftNode leader;

    public void findLeader() throws Exception {
        for (int i = 0; i < 3; i++) {
            try {
                RaftNode node = (RaftNode) Naming.lookup(
                    "rmi://localhost:" + ports[i] + "/RaftNode" + (i+1)
                );
                int leaderId = node.getLeaderId();
                if (leaderId != -1) {
                    int leaderPort = 1098 + leaderId;
                    leader = (RaftNode) Naming.lookup(
                        "rmi://localhost:" + leaderPort + "/RaftNode" + leaderId
                    );
                    System.out.println("Found leader: Node " + leaderId);
                    return;
                }
            } catch (Exception e) {}
        }
        System.out.println("No leader found yet, wait a bit...");
    }

    public static void main(String[] args) throws Exception {
        RaftClient client = new RaftClient();
        client.findLeader();

        if (client.leader == null) return;

        client.leader.clientPut("name", "Zaza");
        client.leader.clientPut("course", "Distributed Systems");

        System.out.println("GET name = " + client.leader.clientGet("name"));
        System.out.println("GET course = " + client.leader.clientGet("course"));
    }
}