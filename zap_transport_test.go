package main

import (
	"bytes"
	"context"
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

	ts := time.Date(2026, 12, 25, 16, 40, 0, 0, time.UTC)
	cs := &ha.ChangeSet{
		Node:      "writer-0",
		Filename:  "data.db",
		Timestamp: ts.UnixNano(),
		Subject:   "base",
		Changes: []ha.Change{
			{
				Database:  "main",
				Table:     "records",
				Columns:   []string{"id", "name", "active", "score", "blob", "created"},
				PKColumns: []string{"id"},
				Operation: "INSERT",
				NewRowID:  42,
				NewValues: []any{int64(42), "alpha", true, float64(99.5), []byte{0xDE, 0xAD}, ts},
				Command:   "INSERT INTO records VALUES (?, ?, ?, ?, ?, ?)",
				Args:      []any{int64(42), "alpha", true, float64(99.5), []byte{0xDE, 0xAD}, ts},
				TsNs:      ts.UnixNano(),
			},
		},
	}
	if err := pub.Publish(cs); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Verify replica received the pure-binary ZAP block (zero JSON) and decoded every field losslessly.
	select {
	case env := <-sub.inbound:
		if env.Seq != 1 {
			t.Fatalf("received seq = %d, want 1", env.Seq)
		}
		if bytes.Contains(env.Block, []byte(`"process_id"`)) || bytes.Contains(env.Block, []byte(`"changes"`)) {
			t.Fatalf("replicated block must be pure binary, found JSON field names")
		}
		got, err := decodeChangeSetBin(env.Block)
		if err != nil {
			t.Fatalf("decodeChangeSetBin: %v", err)
		}
		if got.Node != "writer-0" || got.Filename != "data.db" || len(got.Changes) != 1 {
			t.Fatalf("unexpected decoded ChangeSet: %+v", got)
		}
		ch := got.Changes[0]
		if ch.Table != "records" || ch.Operation != "INSERT" || ch.NewRowID != 42 || len(ch.NewValues) != 6 {
			t.Fatalf("unexpected decoded Change: %+v", ch)
		}
		if ch.NewValues[0] != int64(42) || ch.NewValues[1] != "alpha" || ch.NewValues[2] != true || ch.NewValues[3] != float64(99.5) {
			t.Fatalf("unexpected decoded typed values: %#v", ch.NewValues)
		}
		if !bytes.Equal(ch.NewValues[4].([]byte), []byte{0xDE, 0xAD}) {
			t.Fatalf("unexpected decoded blob: %#v", ch.NewValues[4])
		}
		if !ch.NewValues[5].(time.Time).Equal(ts) {
			t.Fatalf("unexpected decoded timestamp: %v vs %v", ch.NewValues[5], ts)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ZAP replicated block")
	}

	// Verify catch-up log RPC reuses the bidirectional native ZAP peer connection and returns pure binary entries.
	entries, err := ztReplica.FetchLog(context.Background(), writerAddr, 0)
	if err != nil {
		t.Fatalf("FetchLog: %v", err)
	}
	if len(entries) != 1 || entries[0].Seq != 1 {
		t.Fatalf("FetchLog entries = %+v, want 1 entry with seq=1", entries)
	}
	gotLog, err := decodeChangeSetBin(entries[0].Data)
	if err != nil || gotLog.Node != "writer-0" || len(gotLog.Changes) != 1 {
		t.Fatalf("decoded log entry mismatch: got=%+v err=%v", gotLog, err)
	}
}
