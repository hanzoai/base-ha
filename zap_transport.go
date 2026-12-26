package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/litesql/go-ha"
	"lux.network/zap"
)

// Native binary ZAP opcodes for base-ha writer-lease heartbeats and consensus
// change-set replication (one pure binary ZAP path: zero gRPC, zero JSON,
// zero HTTP fallback).
const (
	ZAPOpBaseHeartbeat    uint16 = 0x61 // peer <-> peer: writer-pin heartbeat exchange
	ZAPOpBaseReplicate    uint16 = 0x62 // writer -> replica: ordered change-set block
	ZAPOpBaseReplicateLog uint16 = 0x63 // replica -> writer: catch-up log since seq
)

const (
	baseZAPPayloadField = 0
	baseZAPObjectSize   = 8
)

// Compact binary value type tags for SQLite / ha.Change argument and column values.
const (
	binValNil     uint8 = 0x00
	binValBool    uint8 = 0x01
	binValInt64   uint8 = 0x02
	binValUint64  uint8 = 0x03
	binValFloat64 uint8 = 0x04
	binValString  uint8 = 0x05
	binValBytes   uint8 = 0x06
	binValTime    uint8 = 0x07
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

// --- Zero-copy binary ZAP framing & pure binary codecs (ZERO JSON) ---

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

func appendBaseBytes(dst, b []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(b)))
	return append(dst, b...)
}

func appendBaseStrings(dst []byte, ss []string) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(ss)))
	for _, s := range ss {
		dst = appendBaseStr(dst, s)
	}
	return dst
}

func appendBaseValue(dst []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(dst, binValNil)
	case bool:
		dst = append(dst, binValBool)
		if x {
			return append(dst, 1)
		}
		return append(dst, 0)
	case int:
		dst = append(dst, binValInt64)
		return binary.BigEndian.AppendUint64(dst, uint64(int64(x)))
	case int8:
		dst = append(dst, binValInt64)
		return binary.BigEndian.AppendUint64(dst, uint64(int64(x)))
	case int16:
		dst = append(dst, binValInt64)
		return binary.BigEndian.AppendUint64(dst, uint64(int64(x)))
	case int32:
		dst = append(dst, binValInt64)
		return binary.BigEndian.AppendUint64(dst, uint64(int64(x)))
	case int64:
		dst = append(dst, binValInt64)
		return binary.BigEndian.AppendUint64(dst, uint64(x))
	case uint:
		dst = append(dst, binValUint64)
		return binary.BigEndian.AppendUint64(dst, uint64(x))
	case uint8:
		dst = append(dst, binValUint64)
		return binary.BigEndian.AppendUint64(dst, uint64(x))
	case uint16:
		dst = append(dst, binValUint64)
		return binary.BigEndian.AppendUint64(dst, uint64(x))
	case uint32:
		dst = append(dst, binValUint64)
		return binary.BigEndian.AppendUint64(dst, uint64(x))
	case uint64:
		dst = append(dst, binValUint64)
		return binary.BigEndian.AppendUint64(dst, x)
	case float32:
		dst = append(dst, binValFloat64)
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(float64(x)))
	case float64:
		dst = append(dst, binValFloat64)
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(x))
	case string:
		dst = append(dst, binValString)
		return appendBaseStr(dst, x)
	case []byte:
		dst = append(dst, binValBytes)
		return appendBaseBytes(dst, x)
	case time.Time:
		dst = append(dst, binValTime)
		return binary.BigEndian.AppendUint64(dst, uint64(x.UTC().UnixNano()))
	default:
		dst = append(dst, binValString)
		return appendBaseStr(dst, fmt.Sprint(x))
	}
}

func appendBaseValues(dst []byte, vals []any) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(vals)))
	for _, v := range vals {
		dst = appendBaseValue(dst, v)
	}
	return dst
}

func readBaseU32(b []byte, pos *int) (uint32, error) {
	if *pos+4 > len(b) {
		return 0, errors.New("base-ha zap: truncated u32")
	}
	v := binary.BigEndian.Uint32(b[*pos : *pos+4])
	*pos += 4
	return v, nil
}

func readBaseU64(b []byte, pos *int) (uint64, error) {
	if *pos+8 > len(b) {
		return 0, errors.New("base-ha zap: truncated u64")
	}
	v := binary.BigEndian.Uint64(b[*pos : *pos+8])
	*pos += 8
	return v, nil
}

func readBaseBytes(b []byte, pos *int) ([]byte, error) {
	n, err := readBaseU32(b, pos)
	if err != nil {
		return nil, err
	}
	if int(n) < 0 || *pos+int(n) > len(b) {
		return nil, errors.New("base-ha zap: truncated bytes")
	}
	if n == 0 {
		return nil, nil
	}
	out := make([]byte, n)
	copy(out, b[*pos:*pos+int(n)])
	*pos += int(n)
	return out, nil
}

func readBaseStr(b []byte, pos *int) (string, error) {
	raw, err := readBaseBytes(b, pos)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func readBaseStrings(b []byte, pos *int) ([]string, error) {
	n, err := readBaseU32(b, pos)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	out := make([]string, n)
	for i := uint32(0); i < n; i++ {
		if out[i], err = readBaseStr(b, pos); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func readBaseValue(b []byte, pos *int) (any, error) {
	if *pos+1 > len(b) {
		return nil, errors.New("base-ha zap: truncated value tag")
	}
	tag := b[*pos]
	*pos++
	switch tag {
	case binValNil:
		return nil, nil
	case binValBool:
		if *pos+1 > len(b) {
			return nil, errors.New("base-ha zap: truncated bool")
		}
		v := b[*pos] != 0
		*pos++
		return v, nil
	case binValInt64:
		u, err := readBaseU64(b, pos)
		if err != nil {
			return nil, err
		}
		return int64(u), nil
	case binValUint64:
		return readBaseU64(b, pos)
	case binValFloat64:
		u, err := readBaseU64(b, pos)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(u), nil
	case binValString:
		return readBaseStr(b, pos)
	case binValBytes:
		return readBaseBytes(b, pos)
	case binValTime:
		u, err := readBaseU64(b, pos)
		if err != nil {
			return nil, err
		}
		return time.Unix(0, int64(u)).UTC(), nil
	default:
		return nil, fmt.Errorf("base-ha zap: unknown value tag 0x%02x", tag)
	}
}

func readBaseValues(b []byte, pos *int) ([]any, error) {
	n, err := readBaseU32(b, pos)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	out := make([]any, n)
	for i := uint32(0); i < n; i++ {
		if out[i], err = readBaseValue(b, pos); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// encodeChangeSetBin serializes ha.ChangeSet into a compact binary payload
// (zero JSON, zero reflection).
func encodeChangeSetBin(cs *ha.ChangeSet) []byte {
	dst := make([]byte, 0, 128+len(cs.Changes)*64)
	dst = appendBaseStr(dst, cs.Node)
	dst = binary.BigEndian.AppendUint64(dst, uint64(cs.ProcessID))
	dst = appendBaseStr(dst, cs.Filename)
	dst = binary.BigEndian.AppendUint64(dst, uint64(cs.Timestamp))
	dst = appendBaseStr(dst, cs.Subject)
	dst = binary.BigEndian.AppendUint64(dst, cs.StreamSeq)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(cs.Changes)))
	for _, ch := range cs.Changes {
		dst = appendBaseStr(dst, ch.Database)
		dst = appendBaseStr(dst, ch.Table)
		dst = appendBaseStrings(dst, ch.Columns)
		dst = appendBaseStrings(dst, ch.PKColumns)
		dst = appendBaseStr(dst, ch.Operation)
		dst = binary.BigEndian.AppendUint64(dst, uint64(ch.OldRowID))
		dst = binary.BigEndian.AppendUint64(dst, uint64(ch.NewRowID))
		dst = appendBaseValues(dst, ch.OldValues)
		dst = appendBaseValues(dst, ch.NewValues)
		dst = appendBaseStr(dst, ch.Command)
		dst = appendBaseValues(dst, ch.Args)
		dst = binary.BigEndian.AppendUint64(dst, uint64(ch.TsNs))
	}
	return dst
}

// decodeChangeSetBin decodes a compact binary ha.ChangeSet payload.
func decodeChangeSetBin(raw []byte) (ha.ChangeSet, error) {
	var cs ha.ChangeSet
	pos := 0
	var err error
	if cs.Node, err = readBaseStr(raw, &pos); err != nil {
		return cs, err
	}
	pid, err := readBaseU64(raw, &pos)
	if err != nil {
		return cs, err
	}
	cs.ProcessID = int64(pid)
	if cs.Filename, err = readBaseStr(raw, &pos); err != nil {
		return cs, err
	}
	ts, err := readBaseU64(raw, &pos)
	if err != nil {
		return cs, err
	}
	cs.Timestamp = int64(ts)
	if cs.Subject, err = readBaseStr(raw, &pos); err != nil {
		return cs, err
	}
	if cs.StreamSeq, err = readBaseU64(raw, &pos); err != nil {
		return cs, err
	}
	n, err := readBaseU32(raw, &pos)
	if err != nil {
		return cs, err
	}
	if n > 0 {
		cs.Changes = make([]ha.Change, n)
		for i := uint32(0); i < n; i++ {
			var ch ha.Change
			if ch.Database, err = readBaseStr(raw, &pos); err != nil {
				return cs, err
			}
			if ch.Table, err = readBaseStr(raw, &pos); err != nil {
				return cs, err
			}
			if ch.Columns, err = readBaseStrings(raw, &pos); err != nil {
				return cs, err
			}
			if ch.PKColumns, err = readBaseStrings(raw, &pos); err != nil {
				return cs, err
			}
			if ch.Operation, err = readBaseStr(raw, &pos); err != nil {
				return cs, err
			}
			oldID, err := readBaseU64(raw, &pos)
			if err != nil {
				return cs, err
			}
			ch.OldRowID = int64(oldID)
			newID, err := readBaseU64(raw, &pos)
			if err != nil {
				return cs, err
			}
			ch.NewRowID = int64(newID)
			if ch.OldValues, err = readBaseValues(raw, &pos); err != nil {
				return cs, err
			}
			if ch.NewValues, err = readBaseValues(raw, &pos); err != nil {
				return cs, err
			}
			if ch.Command, err = readBaseStr(raw, &pos); err != nil {
				return cs, err
			}
			if ch.Args, err = readBaseValues(raw, &pos); err != nil {
				return cs, err
			}
			tsNs, err := readBaseU64(raw, &pos)
			if err != nil {
				return cs, err
			}
			ch.TsNs = int64(tsNs)
			cs.Changes[i] = ch
		}
	}
	return cs, nil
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
	id, err := readBaseStr(raw, &pos)
	if err != nil {
		return heartbeatMsg{}, err
	}
	target, err := readBaseStr(raw, &pos)
	if err != nil {
		return heartbeatMsg{}, err
	}
	zapAddr, err := readBaseStr(raw, &pos)
	if err != nil {
		return heartbeatMsg{}, err
	}
	return heartbeatMsg{
		NodeID:  id,
		Target:  target,
		ZAPAddr: zapAddr,
	}, nil
}

func encodeReplicateBin(env replicateEnvelope) []byte {
	dst := make([]byte, 0, 16+len(env.SenderZAPAddr)+len(env.Block))
	dst = binary.BigEndian.AppendUint64(dst, env.Seq)
	dst = appendBaseStr(dst, env.SenderZAPAddr)
	return appendBaseBytes(dst, env.Block)
}

func decodeReplicateBin(raw []byte) (replicateEnvelope, error) {
	if len(raw) < 16 {
		return replicateEnvelope{}, errors.New("base-ha zap: truncated replicate frame")
	}
	pos := 0
	seq, err := readBaseU64(raw, &pos)
	if err != nil {
		return replicateEnvelope{}, err
	}
	sender, err := readBaseStr(raw, &pos)
	if err != nil {
		return replicateEnvelope{}, err
	}
	block, err := readBaseBytes(raw, &pos)
	if err != nil {
		return replicateEnvelope{}, err
	}
	return replicateEnvelope{
		Seq:           seq,
		SenderZAPAddr: sender,
		Block:         block,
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
		dst = appendBaseBytes(dst, e.Data)
	}
	return dst
}

func decodeLogEntriesBin(raw []byte) ([]logEntry, error) {
	if len(raw) < 4 {
		return nil, errors.New("base-ha zap: truncated log response")
	}
	pos := 0
	count, err := readBaseU32(raw, &pos)
	if err != nil {
		return nil, err
	}
	out := make([]logEntry, 0, count)
	for i := uint32(0); i < count; i++ {
		seq, err := readBaseU64(raw, &pos)
		if err != nil {
			return nil, err
		}
		data, err := readBaseBytes(raw, &pos)
		if err != nil {
			return nil, err
		}
		out = append(out, logEntry{Seq: seq, Data: data})
	}
	return out, nil
}
