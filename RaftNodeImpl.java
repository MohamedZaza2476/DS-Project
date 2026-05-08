package raft;

import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;
import java.rmi.Naming;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class RaftNodeImpl extends UnicastRemoteObject implements RaftNode {

    private final int myId;
    private final int[] ports = {1099, 1100, 1101};

    private volatile int currentTerm = 0;
    private volatile int votedFor = -1;
    private volatile int leaderId = -1;

    private enum State { FOLLOWER, CANDIDATE, LEADER }
    private volatile State state = State.FOLLOWER;

    private final Map<String, String> store = new ConcurrentHashMap<>();
    private volatile long lastHeartbeatTime = System.currentTimeMillis();
    private final Random random = new Random();

    private final RaftNode[] peers = new RaftNode[3];
    private final ExecutorService threadPool = Executors.newCachedThreadPool();

    public RaftNodeImpl(int id) throws RemoteException {
        super();
        this.myId = id;
    }

    public void connectToPeers() {
    new Thread(() -> {
        while (true) {
            boolean allConnected = true;
            for (int i = 0; i < 3; i++) {
                if (i + 1 == myId) continue;
                if (peers[i] == null) {
                    try {
                        peers[i] = (RaftNode) Naming.lookup("rmi://localhost:" + ports[i] + "/RaftNode" + (i + 1));
                        System.out.println("Node " + myId + " successfully connected to Node " + (i + 1));
                    } catch (Exception e) {
                        allConnected = false;
                    }
                }
            }
            if (allConnected) break;
            try { Thread.sleep(1000); } catch (InterruptedException e) {}
        }
    }).start();
}

    public void startElectionTimer() {
    new Thread(() -> {
        System.out.println("Node " + myId + " election timer started...");
        while (true) {
            try {
                Thread.sleep(50);

                long now = System.currentTimeMillis();
                int timeout = 150 + random.nextInt(150);

                if (state != State.LEADER && (now - lastHeartbeatTime) > timeout) {
                    startElection();
                }

            } catch (Exception e) {}
        }
    }).start();
}

    private synchronized void startElection() {
        if (state == State.LEADER) return;
        state = State.CANDIDATE;
        currentTerm++;
        votedFor = myId;
        lastHeartbeatTime = System.currentTimeMillis();

        final int electionTerm = currentTerm;
        AtomicInteger votes = new AtomicInteger(1);

        for (int i = 0; i < 3; i++) {
            final int peerIdx = i;
            if (peers[peerIdx] == null || (peerIdx + 1) == myId) continue;

            threadPool.execute(() -> {
                try {
                    VoteResponse resp = peers[peerIdx].requestVote(electionTerm, myId);
                    if (resp.granted) {
                        if (votes.incrementAndGet() >= 2) {
                            checkAndBecomeLeader(electionTerm);
                        }
                    } else if (resp.term > electionTerm) {
                        stepDown(resp.term);
                    }
                } catch (RemoteException e) {}
            });
        }
        System.out.println(">>> Node " + myId + " timeout! Starting Election for Term " + (currentTerm + 1));
        System.out.println("Node " + myId + " state: " + state);
    }

    private synchronized void checkAndBecomeLeader(int electionTerm) {
        if (state == State.CANDIDATE && currentTerm == electionTerm) {
            becomeLeader();
        }
    }

    private synchronized void stepDown(int newTerm) {
        currentTerm = newTerm;
        state = State.FOLLOWER;
        votedFor = -1;
        System.out.println("Node " + myId + " state: " + state);
    }

    @Override
    public synchronized VoteResponse requestVote(int term, int candidateId) {
        if (term > currentTerm) {
            stepDown(term);
        }
        if (term == currentTerm && (votedFor == -1 || votedFor == candidateId)) {
            votedFor = candidateId;
            lastHeartbeatTime = System.currentTimeMillis();
            return new VoteResponse(true, currentTerm);
        }
        return new VoteResponse(false, currentTerm);
    }

    private void becomeLeader() {
        state = State.LEADER;
        leaderId = myId;
        new Thread(() -> {
            while (state == State.LEADER) {
                for (int i = 0; i < 3; i++) {
                    final int peerIdx = i;
                    if (peers[peerIdx] == null || (peerIdx + 1) == myId) continue;
                    threadPool.execute(() -> {
                        try {
                            peers[peerIdx].appendEntries(currentTerm, myId, null, null, true);
                        } catch (RemoteException e) {}
                    });
                }
                try { Thread.sleep(50); } catch (InterruptedException e) {}
            }
        }).start();
        System.out.println("Node " + myId + " became LEADER");
        System.out.println("Node " + myId + " state: " + state);
    }

    @Override
    public synchronized boolean appendEntries(int term, int leaderId, String key, String value, boolean isHeartbeat) {
        if (term < currentTerm) return false;
        if (term > currentTerm) stepDown(term);
        
        this.leaderId = leaderId;
        this.state = State.FOLLOWER;
        this.lastHeartbeatTime = System.currentTimeMillis();

        if (!isHeartbeat && key != null) {
            store.put(key, value);
        }
        return true;
    }

    @Override
    public boolean clientPut(String key, String value) {
        if (state != State.LEADER) return false;

        AtomicInteger acks = new AtomicInteger(1);
        CountDownLatch latch = new CountDownLatch(2);

        for (int i = 0; i < 3; i++) {
            final int peerIdx = i;
            if (peers[peerIdx] == null || (peerIdx + 1) == myId) continue;
            threadPool.execute(() -> {
                try {
                    if (peers[peerIdx].appendEntries(currentTerm, myId, key, value, false)) {
                        acks.incrementAndGet();
                    }
                } catch (Exception e) {}
                latch.countDown();
            });
        }

        try { latch.await(200, TimeUnit.MILLISECONDS); } catch (InterruptedException e) {}

        if (acks.get() >= 2) {
            store.put(key, value);
            return true;
        }
        return false;
    }

    @Override
    public String clientGet(String key) {
        if (state != State.LEADER) return null;
        return store.getOrDefault(key, "NOT_FOUND");
    }

    @Override
    public int getLeaderId() {
        return leaderId;
    }
}