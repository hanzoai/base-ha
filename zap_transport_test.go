package main

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/litesql/go-ha"
)

func reserveBaseZAPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestBaseZAPHeartbeatElectionAndFailover(t *testing.T) {
	writerHeaderCache.Store(nil)

	addr0 := reserveBaseZAPAddr(t)
	addr1 := reserveBaseZAPAddr(t)

	zt0, err := NewBaseZAPTransport("base-0", addr0)
	if err != nil {
		t.Fatalf("NewBaseZAPTransport(0): %v", err)
	}
	if err := zt0.Start(); err != nil {
		t.Fatalf("zt0.Start: %v", err)
	}
	defer zt0.Stop()

	zt1, err := NewBaseZAPTransport("base-1", addr1)
	if err != nil {
		t.Fatalf("NewBaseZAPTransport(1): %v", err)
	}
	if err := zt1.Start(); err != nil {
		t.Fatalf("zt1.Start: %v", err)
	}
	defer zt1.Stop()

	p0, err := NewQuasarWriterProvider(QuasarWriterConfig{
		NodeID:            "base-0",
		LocalTarget:       "http://base-0:8090",
		ZAP:               zt0,
		Peers:             []string{addr1},
		HeartbeatInterval: 20 * time.Millisecond,
		LeaseTimeout:      80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewQuasarWriterProvider(0): %v", err)
	}
	defer p0.Close()

	p1, err := NewQuasarWriterProvider(QuasarWriterConfig{
		NodeID:            "base-1",
		LocalTarget:       "http://base-1:8090",
		ZAP:               zt1,
		Peers:             []string{addr0},
		HeartbeatInterval: 20 * time.Millisecond,
		LeaseTimeout:      80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewQuasarWriterProvider(1): %v", err)
	}
	defer p1.Close()

	// Both nodes exchange heartbeats strictly over native binary ZAP and agree base-0 is writer.
	waitFor(t, 1*time.Second, func() bool {
		_, id0, _, _ := p0.LeaderInfo()
		_, id1, _, _ := p1.LeaderInfo()
		return id0 == "base-0" && id1 == "base-0"
	})

	_, _, termBefore, _ := p1.LeaderInfo()

	// Stop base-0 ZAP transport and provider; base-1 must fail over to itself and bump term.
	p0.Close()
	zt0.Stop()

	waitFor(t, 1*time.Second, func() bool {
		_, id1, term1, _ := p1.LeaderInfo()
		return id1 == "base-1" && term1 > termBefore
	})
}

func TestBaseZAPReplicationAndCatchupLog(t *testing.T) {
	writerAddr := reserveBaseZAPAddr(t)
	replicaAddr := reserveBaseZAPAddr(t)

	ztWriter, err := NewBaseZAPTransport("writer-0", writerAddr)
	if err != nil {
		t.Fatalf("NewBaseZAPTransport(writer): %v", err)
	}
	if err := ztWriter.Start(); err != nil {
		t.Fatalf("ztWriter.Start: %v", err)
	}
	defer ztWriter.Stop()

	ztReplica, err := NewBaseZAPTransport("replica-1", replicaAddr)
	if err != nil {
		t.Fatalf("NewBaseZAPTransport(replica): %v", err)
	}
	if err := ztReplica.Start(); err != nil {
		t.Fatalf("ztReplica.Start: %v", err)
	}
	defer ztReplica.Stop()

	pub := NewConsensusPublisher("writer-0", ztWriter, []string{replicaAddr})
	sub := NewConsensusSubscriber(ConsensusSubscriberConfig{
		Node:          "replica-1",
		ZAP:           ztReplica,
		WriterZAPAddr: writerAddr,
	})

	// Publish a change-set over native binary ZAP.
	cs := &ha.ChangeSet{
		Node: "writer-0",
	}
	if err := pub.Publish(cs); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Verify replica received the block on its ZAP inbound queue.
	select {
	case env := <-sub.inbound:
		if env.Seq != 1 {
			t.Fatalf("received seq = %d, want 1", env.Seq)
		}
		var got ha.ChangeSet
		if err := json.Unmarshal(env.Block, &got); err != nil {
			t.Fatalf("unmarshal received changeset: %v", err)
		}
		if got.Node != "writer-0" {
			t.Fatalf("received node = %q, want writer-0", got.Node)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ZAP replicated block")
	}

	// Verify catch-up log RPC reuses the bidirectional native ZAP peer connection.
	entries, err := ztReplica.FetchLog(context.Background(), writerAddr, 0)
	if err != nil {
		t.Fatalf("FetchLog: %v", err)
	}
	if len(entries) != 1 || entries[0].Seq != 1 {
		t.Fatalf("FetchLog entries = %+v, want 1 entry with seq=1", entries)
	}
}
