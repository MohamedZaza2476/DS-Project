package raft;

import java.rmi.Naming;

public class RaftClient {
    private static final int[] ports = {1099, 1100, 1101};
    private RaftNode leader;

    public void findLeader() throws Exception {
        while (leader == null) {
            for (int i = 0; i < 3; i++) {
                try {
                    RaftNode node = (RaftNode) Naming.lookup(
                        "rmi://localhost:" + ports[i] + "/RaftNode" + (i + 1)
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
            System.out.println("Waiting for leader...");
            Thread.sleep(1000);
        }
    }

    public static void main(String[] args) throws Exception {
        RaftClient client = new RaftClient();
        client.findLeader();

        boolean ok1 = client.leader.clientPut("name", "Zaza");
        System.out.println("PUT name: " + ok1);

        boolean ok2 = client.leader.clientPut("course", "Distributed Systems");
        System.out.println("PUT course: " + ok2);

        System.out.println("GET name = " + client.leader.clientGet("name"));
        System.out.println("GET course = " + client.leader.clientGet("course"));

        try {
            client.leader.clientPut("test", "123");
        } catch (Exception e) {
            System.out.println("Leader failed, finding new one...");
            client.leader = null;
            client.findLeader();
        }
    }
}