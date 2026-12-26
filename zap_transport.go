package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"lux.network/zap"
)

// Native binary ZAP opcodes for base-ha writer-lease heartbeats and consensus
// change-set replication (one pure ZAP path: zero gRPC, zero HTTP fallback).
const (
	ZAPOpBaseHeartbeat    uint16 = 0x61 // peer <-> peer: writer-pin heartbeat exchange
	ZAPOpBaseReplicate    uint16 = 0x62 // writer -> replica: ordered change-set block
	ZAPOpBaseReplicateLog uint16 = 0x63 // replica -> writer: catch-up log since seq
)

const (
	baseZAPPayloadField = 0
	baseZAPObjectSize   = 8
)

// BaseZAPTransport multiplexes base-ha writer heartbeats, change-set block
// replication, and catch-up log pulls over native binary ZAP (lux.network/zap).
type BaseZAPTransport struct {
	node   *zap.Node
	addr   string
	closed atomic.Bool

	mu      sync.Mutex
	peerIDs map[string]string // normalized addr -> zap peerID
}

// NewBaseZAPTransport creates a native binary ZAP node bound to listenAddr.
func NewBaseZAPTransport(nodeID, listenAddr string) (*BaseZAPTransport, error) {
	addr := normalizeBaseZAPAddr(listenAddr)
	if addr == "" {
		return nil, errors.New("base-ha zap: listenAddr is required")
	}
	if nodeID == "" {
		nodeID = fmt.Sprintf("base-ha-%d", time.Now().UnixNano())
	}
	node := zap.NewNode(zap.NodeConfig{
		NodeID:      nodeID,
		ServiceType: "_hanzo-base-ha._tcp",
		Address:     addr,
		NoDiscovery: true,
		Logger:      slog.New(slog.DiscardHandler),
	})
	return &BaseZAPTransport{
		node:    node,
		addr:    addr,
		peerIDs: make(map[string]string),
	}, nil
}

func (t *BaseZAPTransport) Start() error { return t.node.Start() }
func (t *BaseZAPTransport) Addr() string { return t.addr }

func (t *BaseZAPTransport) Stop() {
	if !t.closed.CompareAndSwap(false, true) {
		return
	}
	t.node.Stop()
}

func normalizeBaseZAPAddr(raw string) string {
	s := strings.TrimSpace(raw)
	if strings.HasPrefix(s, "unix://") {
		return strings.TrimPrefix(s, "unix://")
	}
	if strings.Contains(s, "://") {
		if u, err := url.Parse(s); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return s
}

func (t *BaseZAPTransport) recordPeer(peerAddr, peerID string) {
	addr := normalizeBaseZAPAddr(peerAddr)
	if addr == "" || peerID == "" {
		return
	}
	t.mu.Lock()
	t.peerIDs[addr] = peerID
	t.mu.Unlock()
}

func (t *BaseZAPTransport) connect(peerAddr string) (string, error) {
	addr := normalizeBaseZAPAddr(peerAddr)
	if addr == "" {
		return "", errors.New("base-ha zap: empty peer address")
	}
	t.mu.Lock()
	if pid, ok := t.peerIDs[addr]; ok {
		t.mu.Unlock()
		return pid, nil
	}
	t.mu.Unlock()

	pid, err := t.node.ConnectDirectID(addr)
	if err != nil {
		return "", err
	}
	t.mu.Lock()
	t.peerIDs[addr] = pid
	t.mu.Unlock()
	return pid, nil
}

func (t *BaseZAPTransport) dropPeer(peerAddr string) {
	addr := normalizeBaseZAPAddr(peerAddr)
	t.mu.Lock()
	delete(t.peerIDs, addr)
	t.mu.Unlock()
}

func (t *BaseZAPTransport) call(ctx context.Context, peerAddr string, op uint16, payload []byte) ([]byte, error) {
	if t.closed.Load() {
		return nil, errors.New("base-ha zap: transport closed")
	}
	pid, err := t.connect(peerAddr)
	if err != nil {
		return nil, err
	}
	reqMsg, err := encodeBaseZAPFrame(op, payload)
	if err != nil {
		return nil, err
	}
	respMsg, err := t.node.Call(ctx, pid, reqMsg)
	if err != nil {
		t.dropPeer(peerAddr)
		pid, err = t.connect(peerAddr)
		if err != nil {
			return nil, err
		}
		reqMsg, err = encodeBaseZAPFrame(op, payload)
		if err != nil {
			return nil, err
		}
		respMsg, err = t.node.Call(ctx, pid, reqMsg)
		if err != nil {
			t.dropPeer(peerAddr)
			return nil, err
		}
	}
	defer respMsg.Release()
	return decodeBaseZAPFrame(respMsg)
}

// --- Handlers & RPC calls ---

func (t *BaseZAPTransport) RegisterHeartbeatHandler(fn func(heartbeatMsg) heartbeatMsg) {
	t.node.Handle(ZAPOpBaseHeartbeat, func(_ context.Context, from string, msg *zap.Message) (*zap.Message, error) {
		raw, err := decodeBaseZAPFrame(msg)
		if err != nil {
			return nil, err
		}
		in, err := decodeHeartbeatBin(raw)
		if err != nil {
			return nil, err
		}
		if in.ZAPAddr != "" {
			t.recordPeer(in.ZAPAddr, from)
		}
		out := fn(in)
		return encodeBaseZAPFrame(ZAPOpBaseHeartbeat, encodeHeartbeatBin(out))
	})
}

func (t *BaseZAPTransport) SendHeartbeat(ctx context.Context, peerAddr string, msg heartbeatMsg) (heartbeatMsg, error) {
	raw, err := t.call(ctx, peerAddr, ZAPOpBaseHeartbeat, encodeHeartbeatBin(msg))
	if err != nil {
		return heartbeatMsg{}, err
	}
	return decodeHeartbeatBin(raw)
}

func (t *BaseZAPTransport) RegisterReplicateHandler(fn func(replicateEnvelope)) {
	t.node.Handle(ZAPOpBaseReplicate, func(_ context.Context, from string, msg *zap.Message) (*zap.Message, error) {
		raw, err := decodeBaseZAPFrame(msg)
		if err != nil {
			return nil, err
		}
		env, err := decodeReplicateBin(raw)
		if err != nil {
			return nil, err
		}
		if env.SenderZAPAddr != "" {
			t.recordPeer(env.SenderZAPAddr, from)
		}
		fn(env)
		return encodeBaseZAPFrame(ZAPOpBaseReplicate, []byte{1})
	})
}

func (t *BaseZAPTransport) SendReplicate(ctx context.Context, peerAddr string, env replicateEnvelope) error {
	if env.SenderZAPAddr == "" {
		env.SenderZAPAddr = t.addr
	}
	_, err := t.call(ctx, peerAddr, ZAPOpBaseReplicate, encodeReplicateBin(env))
	return err
}

func (t *BaseZAPTransport) RegisterLogHandler(fn func(since uint64) []logEntry) {
	t.node.Handle(ZAPOpBaseReplicateLog, func(_ context.Context, _ string, msg *zap.Message) (*zap.Message, error) {
		raw, err := decodeBaseZAPFrame(msg)
		if err != nil {
			return nil, err
		}
		if len(raw) < 8 {
			return nil, errors.New("base-ha zap: truncated log request")
		}
		since := binary.BigEndian.Uint64(raw[:8])
		entries := fn(since)
		return encodeBaseZAPFrame(ZAPOpBaseReplicateLog, encodeLogEntriesBin(entries))
	})
}

func (t *BaseZAPTransport) FetchLog(ctx context.Context, peerAddr string, since uint64) ([]logEntry, error) {
	var req [8]byte
	binary.BigEndian.PutUint64(req[:], since)
	raw, err := t.call(ctx, peerAddr, ZAPOpBaseReplicateLog, req[:])
	if err != nil {
		return nil, err
	}
	return decodeLogEntriesBin(raw)
}

// --- Zero-copy binary ZAP framing & codecs ---

func encodeBaseZAPFrame(op uint16, payload []byte) (*zap.Message, error) {
	b := zap.GetBuilder()
	ob := b.StartObject(baseZAPObjectSize)
	ob.SetBytes(baseZAPPayloadField, payload)
	ob.FinishAsRoot()
	frame := b.FinishWithFlags(op << 8)
	owned := make([]byte, len(frame))
	copy(owned, frame)
	zap.PutBuilder(b)
	return zap.Parse(owned)
}

func decodeBaseZAPFrame(msg *zap.Message) ([]byte, error) {
	if msg == nil {
		return nil, errors.New("base-ha zap: empty message")
	}
	raw := msg.Root().Bytes(baseZAPPayloadField)
	if len(raw) == 0 {
		return nil, errors.New("base-ha zap: empty payload")
	}
	return raw, nil
}

func appendBaseStr(dst []byte, s string) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(s)))
	return append(dst, s...)
}

func readBaseBytes(b []byte, pos *int) ([]byte, error) {
	if *pos+4 > len(b) {
		return nil, errors.New("base-ha zap: truncated length")
	}
	n := int(binary.BigEndian.Uint32(b[*pos : *pos+4]))
	*pos += 4
	if n < 0 || *pos+n > len(b) {
		return nil, errors.New("base-ha zap: truncated bytes")
	}
	out := make([]byte, n)
	copy(out, b[*pos:*pos+n])
	*pos += n
	return out, nil
}

func encodeHeartbeatBin(m heartbeatMsg) []byte {
	dst := make([]byte, 0, 12+len(m.NodeID)+len(m.Target)+len(m.ZAPAddr))
	dst = appendBaseStr(dst, m.NodeID)
	dst = appendBaseStr(dst, m.Target)
	dst = appendBaseStr(dst, m.ZAPAddr)
	return dst
}

func decodeHeartbeatBin(raw []byte) (heartbeatMsg, error) {
	pos := 0
	id, err := readBaseBytes(raw, &pos)
	if err != nil {
		return heartbeatMsg{}, err
	}
	target, err := readBaseBytes(raw, &pos)
	if err != nil {
		return heartbeatMsg{}, err
	}
	zapAddr, err := readBaseBytes(raw, &pos)
	if err != nil {
		return heartbeatMsg{}, err
	}
	return heartbeatMsg{
		NodeID:  string(id),
		Target:  string(target),
		ZAPAddr: string(zapAddr),
	}, nil
}

func encodeReplicateBin(env replicateEnvelope) []byte {
	dst := make([]byte, 0, 16+len(env.SenderZAPAddr)+len(env.Block))
	dst = binary.BigEndian.AppendUint64(dst, env.Seq)
	dst = appendBaseStr(dst, env.SenderZAPAddr)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(env.Block)))
	return append(dst, env.Block...)
}

func decodeReplicateBin(raw []byte) (replicateEnvelope, error) {
	if len(raw) < 16 {
		return replicateEnvelope{}, errors.New("base-ha zap: truncated replicate frame")
	}
	seq := binary.BigEndian.Uint64(raw[:8])
	pos := 8
	sender, err := readBaseBytes(raw, &pos)
	if err != nil {
		return replicateEnvelope{}, err
	}
	block, err := readBaseBytes(raw, &pos)
	if err != nil {
		return replicateEnvelope{}, err
	}
	return replicateEnvelope{
		Seq:           seq,
		SenderZAPAddr: string(sender),
		Block:         json.RawMessage(block),
	}, nil
}

func encodeLogEntriesBin(entries []logEntry) []byte {
	size := 4
	for _, e := range entries {
		size += 12 + len(e.Data)
	}
	dst := make([]byte, 0, size)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(entries)))
	for _, e := range entries {
		dst = binary.BigEndian.AppendUint64(dst, e.Seq)
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(e.Data)))
		dst = append(dst, e.Data...)
	}
	return dst
}

func decodeLogEntriesBin(raw []byte) ([]logEntry, error) {
	if len(raw) < 4 {
		return nil, errors.New("base-ha zap: truncated log response")
	}
	count := int(binary.BigEndian.Uint32(raw[:4]))
	pos := 4
	out := make([]logEntry, 0, count)
	for i := 0; i < count; i++ {
		if pos+8 > len(raw) {
			return nil, errors.New("base-ha zap: truncated log entry seq")
		}
		seq := binary.BigEndian.Uint64(raw[pos : pos+8])
		pos += 8
		data, err := readBaseBytes(raw, &pos)
		if err != nil {
			return nil, err
		}
		out = append(out, logEntry{Seq: seq, Data: json.RawMessage(data)})
	}
	return out, nil
}
