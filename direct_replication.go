package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/litesql/go-ha"
	"lux.network/consensus"
)

// Quasar consensus-backed replication over native binary ZAP (lux.network/zap).
// Change-sets are encoded directly in compact binary, proposed as consensus
// blocks, totally ordered by the Chain engine, broadcast to peers via
// ZAPOpBaseReplicate, and caught up via ZAPOpBaseReplicateLog.
// Pure native binary ZAP — zero gRPC, zero JSON, zero HTTP fallback, zero broker.

var replicationProcessID = time.Now().UnixNano()

// ---------------------------------------------------------------------------
// ConsensusPublisher — writer proposes change-sets as consensus blocks
// ---------------------------------------------------------------------------

type ConsensusPublisher struct {
	chain  *consensus.Chain
	zap    *BaseZAPTransport
	peers  []string
	nodeID consensus.NodeID
	seq    atomic.Uint64
	log    *changeLog
}

func NewConsensusPublisher(nodeID string, zt *BaseZAPTransport, peers []string) *ConsensusPublisher {
	cfg := consensus.DefaultConfig()
	cfg.Alpha = 1 // single-writer: self-accept is sufficient
	chain := consensus.NewChain(cfg)
	chain.Start(context.Background())

	var nid consensus.NodeID
	copy(nid[:], nodeID)

	p := &ConsensusPublisher{
		chain:  chain,
		zap:    zt,
		peers:  peers,
		nodeID: nid,
		log:    newChangeLog(4096),
	}
	if zt != nil {
		zt.RegisterLogHandler(func(since uint64) []logEntry {
			return p.log.since(since)
		})
	}
	return p
}

func (p *ConsensusPublisher) Publish(cs *ha.ChangeSet) error {
	cs.ProcessID = replicationProcessID
	seq := p.seq.Add(1)
	cs.StreamSeq = seq

	data := encodeChangeSetBin(cs)

	blockID := hashToID(data, seq)
	parentID := consensus.GenesisID
	if seq > 1 {
		parentID = hashToID(nil, seq-1)
	}

	block := &consensus.Block{
		ID:       blockID,
		ParentID: parentID,
		Height:   seq,
		Time:     time.Now(),
		Payload:  data,
	}

	ctx := context.Background()
	if err := p.chain.Add(ctx, block); err != nil {
		return fmt.Errorf("consensus add: %w", err)
	}

	// Self-vote: writer is the authority in single-writer mode.
	vote := consensus.NewVote(blockID, consensus.VoteCommit, p.nodeID)
	vote.Signature = []byte("writer-authority")
	if err := p.chain.RecordVote(ctx, vote); err != nil {
		return fmt.Errorf("consensus vote: %w", err)
	}

	p.log.append(seq, data)

	if p.zap != nil {
		env := replicateEnvelope{
			Seq:           seq,
			SenderZAPAddr: p.zap.Addr(),
			Block:         data,
		}
		var wg sync.WaitGroup
		for _, peer := range p.peers {
			wg.Add(1)
			go func(peer string) {
				defer wg.Done()
				rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := p.zap.SendReplicate(rctx, peer, env); err != nil {
					slog.Debug("replicate: zap broadcast failed", "peer", peer, "error", err)
				}
			}(peer)
		}
		wg.Wait()
	}

	slog.Debug("replicate: published via consensus zap", "seq", seq, "accepted", p.chain.IsAccepted(blockID))
	return nil
}

func (p *ConsensusPublisher) Sequence() uint64 { return p.seq.Load() }

// ---------------------------------------------------------------------------
// ConsensusSubscriber — replicas receive blocks, apply via consensus ordering
// ---------------------------------------------------------------------------

type ConsensusSubscriber struct {
	mu            sync.Mutex
	chain         *consensus.Chain
	node          string
	nodeID        consensus.NodeID
	zap           *BaseZAPTransport
	writerZAPAddr string
	db            *sql.DB
	interceptor   ha.ChangeSetInterceptor
	streamSeq     atomic.Uint64
	started       bool
	inbound       chan replicateEnvelope
	closeCh       chan struct{}
}

type ConsensusSubscriberConfig struct {
	Node          string
	ZAP           *BaseZAPTransport
	WriterZAPAddr string
	Interceptor   ha.ChangeSetInterceptor
}

func NewConsensusSubscriber(cfg ConsensusSubscriberConfig) *ConsensusSubscriber {
	ccfg := consensus.DefaultConfig()
	ccfg.Alpha = 1
	chain := consensus.NewChain(ccfg)
	chain.Start(context.Background())

	var nid consensus.NodeID
	copy(nid[:], cfg.Node)

	s := &ConsensusSubscriber{
		chain:         chain,
		node:          cfg.Node,
		nodeID:        nid,
		zap:           cfg.ZAP,
		writerZAPAddr: cfg.WriterZAPAddr,
		interceptor:   cfg.Interceptor,
		inbound:       make(chan replicateEnvelope, 4096),
		closeCh:       make(chan struct{}),
	}
	if cfg.ZAP != nil {
		cfg.ZAP.RegisterReplicateHandler(func(env replicateEnvelope) {
			s.Receive(env)
		})
	}
	return s
}

func (s *ConsensusSubscriber) SetDB(db *sql.DB)  { s.db = db }
func (s *ConsensusSubscriber) LatestSeq() uint64 { return s.streamSeq.Load() }

func (s *ConsensusSubscriber) Start() error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return nil
	}
	s.started = true
	s.mu.Unlock()

	if s.db != nil {
		conn, _ := s.db.Conn(context.Background())
		if conn != nil {
			conn.ExecContext(context.Background(),
				"CREATE TABLE IF NOT EXISTS ha_stats(subject TEXT UNIQUE, received_seq INTEGER, updated_at DATETIME)")
			var recv uint64
			if conn.QueryRowContext(context.Background(),
				"SELECT received_seq FROM ha_stats WHERE subject = 'consensus'").Scan(&recv) == nil {
				s.streamSeq.Store(recv)
			}
			conn.Close()
		}
	}

	go s.applyLoop()
	go s.catchupLoop()
	return nil
}

func (s *ConsensusSubscriber) RemoveConsumer(_ context.Context, _ string) error { return nil }
func (s *ConsensusSubscriber) DeliveredInfo(_ context.Context, _ string) (any, error) {
	return map[string]uint64{"seq": s.LatestSeq()}, nil
}

// Receive enqueues a replicated block arrived over native binary ZAP.
func (s *ConsensusSubscriber) Receive(env replicateEnvelope) {
	select {
	case s.inbound <- env:
	default:
		slog.Warn("replicate: inbound queue full")
	}
}

func (s *ConsensusSubscriber) applyLoop() {
	for s.db == nil {
		time.Sleep(50 * time.Millisecond)
	}
	for {
		select {
		case <-s.closeCh:
			return
		case env := <-s.inbound:
			s.processBlock(env)
		}
	}
}

func (s *ConsensusSubscriber) processBlock(env replicateEnvelope) {
	blockID := hashToID(env.Block, env.Seq)
	parentID := consensus.GenesisID
	if env.Seq > 1 {
		parentID = hashToID(nil, env.Seq-1)
	}

	ctx := context.Background()
	block := &consensus.Block{
		ID:       blockID,
		ParentID: parentID,
		Height:   env.Seq,
		Time:     time.Now(),
		Payload:  env.Block,
	}
	s.chain.Add(ctx, block)

	vote := consensus.NewVote(blockID, consensus.VoteCommit, s.nodeID)
	vote.Signature = []byte("replica-ack")
	s.chain.RecordVote(ctx, vote)

	cs, err := decodeChangeSetBin(env.Block)
	if err != nil {
		slog.Error("replicate: binary decode failed", "error", err)
		return
	}

	if cs.Node == s.node && cs.ProcessID == replicationProcessID {
		s.updateSeq(env.Seq)
		return
	}

	cs.SetInterceptor(s.interceptor)
	if err := cs.Apply(s.db); err != nil {
		slog.Error("replicate: apply failed", "error", err, "seq", env.Seq)
		return
	}

	s.updateSeq(env.Seq)
	slog.Debug("replicate: accepted block", "seq", env.Seq, "accepted", s.chain.IsAccepted(blockID))
}

func (s *ConsensusSubscriber) updateSeq(seq uint64) {
	s.streamSeq.Store(seq)
	if s.db != nil {
		s.db.Exec(
			"REPLACE INTO ha_stats(subject, received_seq, updated_at) VALUES('consensus', ?, ?)",
			seq, time.Now().Format(time.RFC3339Nano))
	}
}

func (s *ConsensusSubscriber) catchupLoop() {
	if s.zap == nil || s.writerZAPAddr == "" {
		return
	}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.closeCh:
			return
		case <-ticker.C:
			s.catchup()
		}
	}
}

func (s *ConsensusSubscriber) catchup() {
	since := s.LatestSeq()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	entries, err := s.zap.FetchLog(ctx, s.writerZAPAddr, since)
	cancel()
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.Seq <= since {
			continue
		}
		s.processBlock(replicateEnvelope{Seq: e.Seq, Block: e.Data})
	}
}

// ---------------------------------------------------------------------------
// Pure binary wire types (zero JSON)
// ---------------------------------------------------------------------------

type replicateEnvelope struct {
	Seq           uint64
	SenderZAPAddr string
	Block         []byte
}

type logEntry struct {
	Seq  uint64
	Data []byte
}

// ---------------------------------------------------------------------------
// Ring buffer log for catch-up
// ---------------------------------------------------------------------------

type changeLog struct {
	mu      sync.RWMutex
	entries []logEntry
	cap     int
	idx     int
	full    bool
}

func newChangeLog(cap int) *changeLog {
	return &changeLog{entries: make([]logEntry, cap), cap: cap}
}

func (l *changeLog) append(seq uint64, data []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	l.entries[l.idx] = logEntry{Seq: seq, Data: cp}
	l.idx = (l.idx + 1) % l.cap
	if l.idx == 0 {
		l.full = true
	}
}

func (l *changeLog) since(seq uint64) []logEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var result []logEntry
	n := l.cap
	if !l.full {
		n = l.idx
	}
	for i := 0; i < n; i++ {
		idx := i
		if l.full {
			idx = (l.idx + i) % l.cap
		}
		if e := l.entries[idx]; e.Seq > seq {
			result = append(result, e)
		}
	}
	return result
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func hashToID(data []byte, seq uint64) consensus.ID {
	h := sha256.New()
	h.Write(data)
	var seqBuf [8]byte
	binary.BigEndian.PutUint64(seqBuf[:], seq)
	h.Write(seqBuf[:])
	var id consensus.ID
	copy(id[:], h.Sum(nil))
	return id
}

var (
	_ ha.Publisher  = (*ConsensusPublisher)(nil)
	_ ha.Subscriber = (*ConsensusSubscriber)(nil)
)
