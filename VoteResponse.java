package raft;

import java.io.Serializable;

public class VoteResponse implements Serializable {
    public boolean granted;
    public int term;

    public VoteResponse(boolean granted, int term) {
        this.granted = granted;
        this.term = term;
    }
}