// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package replica

import (
	"encoding/binary"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"kvref/internal/engine"
	"kvref/internal/raft"
)

// Commands are the data of normal log entries:
//
//	op u8 | ts i64 | flags u8 | [expected u64] [ttlMs u64] [clientId u64 | seq u64] | keyLen u32 | key | [valLen u32 | value]
//
// ts is the leader's clock when it appended the entry (unix nanoseconds,
// never decreasing along the log): every member applies the command at that
// time, so expiry, tombstone reclamation and session retention are decided
// alike everywhere, whatever the members' own clocks say.
const (
	opPut  = 1
	opDel  = 2
	opTick = 3 // only advances the clock (due expiries become visible)

	flagCond    = 1
	flagTTL     = 2
	flagSession = 4
)

// Session retention (kvp.md 1.9): the results of the 1024 highest Seqs of a
// client are kept; a client is forgotten 610 s after its latest session
// write (the card allows 600 s; the margin covers clock offsets between
// leaders).
const (
	sessionResults = 1024
	sessionTTL     = int64(610 * time.Second)
	sessionSweep   = int64(10 * time.Second)
)

type command struct {
	op       byte
	ts       int64
	cond     bool
	expected uint64
	ttl      uint64
	session  bool
	clientID uint64
	seq      uint64
	key      []byte
	value    []byte
}

func encodeHeader(op byte, cond bool, expected, ttl uint64, session bool, clientID, seq uint64, key []byte, size int) []byte {
	b := make([]byte, 0, size)
	b = append(b, op)
	b = binary.BigEndian.AppendUint64(b, 0) // ts, stamped by the leader
	var flags byte
	if cond {
		flags |= flagCond
	}
	if ttl > 0 {
		flags |= flagTTL
	}
	if session {
		flags |= flagSession
	}
	b = append(b, flags)
	if cond {
		b = binary.BigEndian.AppendUint64(b, expected)
	}
	if ttl > 0 {
		b = binary.BigEndian.AppendUint64(b, ttl)
	}
	if session {
		b = binary.BigEndian.AppendUint64(b, clientID)
		b = binary.BigEndian.AppendUint64(b, seq)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(key)))
	return append(b, key...)
}

// EncodePut encodes a PUT (ttl 0: no TTL flag).
func EncodePut(key, value []byte, cond bool, expected, ttl uint64, session bool, clientID, seq uint64) []byte {
	b := encodeHeader(opPut, cond, expected, ttl, session, clientID, seq, key, 48+len(key)+len(value))
	b = binary.BigEndian.AppendUint32(b, uint32(len(value)))
	return append(b, value...)
}

// EncodeDelete encodes a DELETE.
func EncodeDelete(key []byte, cond bool, expected uint64, session bool, clientID, seq uint64) []byte {
	return encodeHeader(opDel, cond, expected, 0, session, clientID, seq, key, 48+len(key))
}

func encodeTick() []byte { return encodeHeader(opTick, false, 0, 0, false, 0, 0, nil, 16) }

func stamp(data []byte, ts int64) { binary.BigEndian.PutUint64(data[1:], uint64(ts)) }

func commandTs(data []byte) int64 {
	if len(data) < 9 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(data[1:]))
}

func decodeCommand(b []byte) (c command, ok bool) {
	if len(b) < 10 {
		return c, false
	}
	c.op = b[0]
	c.ts = int64(binary.BigEndian.Uint64(b[1:]))
	flags := b[9]
	b = b[10:]
	u64 := func() uint64 {
		if len(b) < 8 {
			ok = false
			return 0
		}
		v := binary.BigEndian.Uint64(b)
		b = b[8:]
		return v
	}
	bytesField := func() []byte {
		if len(b) < 4 {
			ok = false
			return nil
		}
		n := int(binary.BigEndian.Uint32(b))
		if len(b) < 4+n {
			ok = false
			return nil
		}
		v := b[4 : 4+n : 4+n]
		b = b[4+n:]
		return v
	}
	ok = true
	if c.op == opTick {
		return c, ok
	}
	c.cond = flags&flagCond != 0
	c.session = flags&flagSession != 0
	if c.cond {
		c.expected = u64()
	}
	if flags&flagTTL != 0 {
		c.ttl = u64()
	}
	if c.session {
		c.clientID = u64()
		c.seq = u64()
	}
	c.key = bytesField()
	if c.op == opPut {
		c.value = bytesField()
		if c.value == nil {
			c.value = []byte{}
		}
	}
	return c, ok && len(b) == 0 && (c.op == opPut || c.op == opDel)
}

// Kind is how a replicated operation ended.
type Kind uint8

const (
	Done           Kind = iota // executed (Result, Version), or answered from a session's record
	NotLeader                  // not executed, certainly (Hint: the leader's KVP address)
	Timeout                    // outcome unknown
	NoSpace                    // not executed: the log cannot be made durable on a majority
	SessionExpired             // not executed: a repeat whose result is no longer retained
)

// Outcome is the result of Read or Write.
type Outcome struct {
	Kind    Kind
	Result  engine.Result
	Version uint64
	Hint    string
	View    ReadView
}

// ReadView carries a lower bound on the expiry clock for a confirmed
// leader read. The zero value uses only the engine clock.
type ReadView struct {
	At   int64
	node *Node
	term uint64
}

// Valid guards a deferred lookup against a change of leadership, in
// particular an installation that resets and reloads a follower's engine.
func (v ReadView) Valid() bool {
	if v.node == nil {
		return true
	}
	s := v.node.status.Load()
	return s.Role == raft.RoleLeader && s.Term == v.term
}

// ---------------------------------------------------------------- sessions

type sessResult struct {
	seq     uint64
	version uint64
	res     engine.Result
}

type session struct {
	last    int64 // ts of the latest session write
	highest uint64
	results []sessResult // ascending seq
}

func (s *session) lookup(seq uint64) (sessResult, bool) {
	i := sort.Search(len(s.results), func(i int) bool { return s.results[i].seq >= seq })
	if i < len(s.results) && s.results[i].seq == seq {
		return s.results[i], true
	}
	return sessResult{}, false
}

func (s *session) record(seq, version uint64, res engine.Result, ts int64) {
	s.results = append(s.results, sessResult{seq: seq, version: version, res: res})
	if len(s.results) > sessionResults+sessionResults/4 {
		s.results = append([]sessResult(nil), s.results[len(s.results)-sessionResults:]...)
	}
	s.highest, s.last = seq, ts
}

type sessions struct {
	m     map[uint64]*session
	swept int64
}

func newSessions() *sessions { return &sessions{m: map[uint64]*session{}} }

// get returns a client's session, forgetting it if it has expired at now.
func (ss *sessions) get(id uint64, now int64) *session {
	s := ss.m[id]
	if s != nil && now-s.last >= sessionTTL {
		delete(ss.m, id)
		return nil
	}
	return s
}

// sweep forgets expired clients, in steps of the log's clock.
func (ss *sessions) sweep(now int64) {
	step := now - now%sessionSweep
	if step <= ss.swept {
		return
	}
	ss.swept = step
	for id, s := range ss.m {
		if now-s.last >= sessionTTL {
			delete(ss.m, id)
		}
	}
}

func (ss *sessions) clone() *sessions {
	c := &sessions{m: make(map[uint64]*session, len(ss.m)), swept: ss.swept}
	for id, s := range ss.m {
		c.m[id] = &session{last: s.last, highest: s.highest, results: slices.Clone(s.results)}
	}
	return c
}

// repeat answers from retained state without modifying it. A refusal at
// log admission is not a new execution and must not advance the session clock.
func (s *session) repeat(seq uint64) (Outcome, bool) {
	if s == nil || seq > s.highest {
		return Outcome{}, false
	}
	if r, ok := s.lookup(seq); ok {
		return Outcome{Kind: Done, Result: r.res, Version: r.version}, true
	}
	return Outcome{Kind: SessionExpired}, true
}

// ---------------------------------------------------------------- state machine

// fsm is the replicated state machine: the engine, the session table and
// the configuration, as of the applied index. Only the apply loop changes it.
type fsm struct {
	eng         *engine.Engine
	clock       atomic.Int64 // ts of the latest applied command
	sess        *sessions
	voters      []string
	confIndex   uint64
	applied     uint64
	appliedTerm uint64
}

func newFSM(eng *engine.Engine, voters []string) *fsm {
	f := &fsm{eng: eng, sess: newSessions(), voters: slices.Clone(voters)}
	eng.SetClock(func() int64 { return f.clock.Load() })
	return f
}

// apply applies one committed entry; normal entries return an outcome.
func (f *fsm) apply(e *raft.Entry) (Outcome, bool) {
	f.applied, f.appliedTerm = e.Index, e.Term
	switch e.Type {
	case raft.EntryConfig:
		if v, err := raft.DecodeConfig(e.Data); err == nil {
			f.voters, f.confIndex = v, e.Index
		}
		return Outcome{}, false
	case raft.EntryNormal:
	default:
		return Outcome{}, false
	}
	c, ok := decodeCommand(e.Data)
	if !ok {
		return Outcome{Kind: Done, Result: -1}, true // never written by a leader: answered INTERNAL
	}
	if c.ts > f.clock.Load() {
		f.clock.Store(c.ts)
	}
	now := f.clock.Load()
	f.eng.Advance()
	f.sess.sweep(now)
	if c.op == opTick {
		return Outcome{}, false
	}
	var s *session
	if c.session {
		s = f.sess.get(c.clientID, now)
		if result, repeated := s.repeat(c.seq); repeated {
			return result, true
		}
	}
	var ver uint64
	var res engine.Result
	if c.op == opPut {
		ver, res, _ = f.eng.Put(c.key, c.value, c.cond, c.expected, c.ttl)
	} else {
		ver, res, _ = f.eng.Delete(c.key, c.cond, c.expected)
	}
	if c.session {
		if s == nil {
			s = &session{}
			f.sess.m[c.clientID] = s
		}
		s.record(c.seq, ver, res, now)
	}
	return Outcome{Kind: Done, Result: res, Version: ver}, true
}
