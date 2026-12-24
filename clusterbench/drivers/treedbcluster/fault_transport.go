package treedbcluster

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/transport/tcp"
)

const (
	// Wire overhead for transport/tcp frame headers (magic + version + lengths + crc).
	tcpFrameOverheadBytes = 16
	delayLinkQueueSize    = 2048
)

type meshLinkPair struct {
	from int
	to   int
}

type delayedRaftMsg struct {
	groupKey  string
	msg       *raftpb.Message
	deliverAt time.Time
}

type meshDelayLink struct {
	mesh   *FaultTCPMesh
	from   int
	to     int
	ch     chan delayedRaftMsg
	stopCh chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

func (l *meshDelayLink) close() {
	l.once.Do(func() {
		close(l.stopCh)
	})
	l.wg.Wait()
}

func (l *meshDelayLink) run() {
	defer l.wg.Done()
	var (
		timer   *time.Timer
		pending []delayedRaftMsg
	)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		var first delayedRaftMsg
		if len(pending) > 0 {
			first = pending[0]
			pending = pending[1:]
		} else {
			select {
			case <-l.stopCh:
				return
			case first = <-l.ch:
			}
		}

		if wait := time.Until(first.deliverAt); wait > 0 {
			if timer == nil {
				timer = time.NewTimer(wait)
			} else {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(wait)
			}
		waitLoop:
			for {
				select {
				case <-l.stopCh:
					return
				case <-timer.C:
					break waitLoop
				case next := <-l.ch:
					pending = append(pending, next)
					if len(pending) >= delayLinkQueueSize {
						select {
						case <-l.stopCh:
							return
						case <-timer.C:
						}
						break waitLoop
					}
				}
			}
		}

		now := time.Now()
		_ = l.mesh.sendImmediate(context.Background(), first.groupKey, l.from, l.to, first.msg)

		for len(pending) > 0 && !pending[0].deliverAt.After(now) {
			item := pending[0]
			pending = pending[1:]
			_ = l.mesh.sendImmediate(context.Background(), item.groupKey, l.from, l.to, item.msg)
		}
	}
}

// FaultTCPMesh wraps per-node production transport/tcp.TCPTransport instances
// with clusterbench.FaultyNetwork fault injection (node isolation, directed
// link drops, partition groups, majorities-ring, SIGSTOP/GC pause, crash sever,
// pipelined propagation delay/jitter) and wire-byte accounting.
type FaultTCPMesh struct {
	nodes int
	fnet  *clusterbench.FaultyNetwork

	transports map[int]*tcp.TCPTransport

	wireBytesSent atomic.Int64
	wireBytesRecv atomic.Int64
	dropped       atomic.Int64

	mu     sync.RWMutex
	closed bool
	links  map[meshLinkPair]*meshDelayLink

	rngMu sync.Mutex
	rng   *rand.Rand
}

// NewFaultTCPMesh binds one real loopback transport/tcp.TCPTransport listener
// per node (1..nodes), wires full-mesh peer routes, and attaches a FaultyNetwork
// fault-injection controller.
func NewFaultTCPMesh(nodes int, delay, jitter time.Duration) (*FaultTCPMesh, error) {
	if nodes <= 0 {
		return nil, fmt.Errorf("treedbcluster: invalid mesh node count %d", nodes)
	}
	fnet := clusterbench.NewFaultyNetwork(delay, jitter)
	transports := make(map[int]*tcp.TCPTransport, nodes)
	cleanup := func() {
		for _, tr := range transports {
			_ = tr.Close()
		}
		_ = fnet.Close()
	}

	for id := 1; id <= nodes; id++ {
		tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
			ListenAddr:    "127.0.0.1:0",
			SendQueueSize: 2048,
			DialTimeout:   500 * time.Millisecond,
			WriteTimeout:  2 * time.Second,
		})
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("treedbcluster: start tcp transport for node %d: %w", id, err)
		}
		transports[id] = tr
	}

	for from := 1; from <= nodes; from++ {
		for to := 1; to <= nodes; to++ {
			if from == to {
				continue
			}
			transports[from].AddPeer(uint64(to), transports[to].Addr())
		}
	}

	return &FaultTCPMesh{
		nodes:      nodes,
		fnet:       fnet,
		transports: transports,
		links:      make(map[meshLinkPair]*meshDelayLink),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

var (
	_ safekeeper.Transport               = (*FaultTCPMesh)(nil)
	_ safekeeper.ScopedTransportProvider = (*FaultTCPMesh)(nil)
)

// Register binds nodeID to handler on the default (unscoped) group.
func (m *FaultTCPMesh) Register(nodeID uint64, handler safekeeper.MessageHandler) {
	m.ScopedTransport("").Register(nodeID, handler)
}

// Unregister removes nodeID from routing on the default (unscoped) group.
func (m *FaultTCPMesh) Unregister(nodeID uint64) {
	m.ScopedTransport("").Unregister(nodeID)
}

// Send routes msg on the default (unscoped) group through the fault mesh.
func (m *FaultTCPMesh) Send(ctx context.Context, msg *raftpb.Message) error {
	return m.ScopedTransport("").Send(ctx, msg)
}

// ScopedTransport returns a safekeeper.Transport multiplexed under groupKey
// over the fault-injecting TCPTransport mesh.
func (m *FaultTCPMesh) ScopedTransport(groupKey string) safekeeper.Transport {
	return &scopedFaultTransport{
		mesh:     m,
		groupKey: groupKey,
	}
}

// NodeTransport returns a per-node safekeeper.Transport that implements
// safekeeper.ScopedTransportProvider for safekeeper.NewEngine, isolating every
// groupKey over this fault-injecting TCPTransport mesh.
func (m *FaultTCPMesh) NodeTransport(nodeID int) safekeeper.Transport {
	return &nodeFaultTransport{
		mesh:   m,
		nodeID: uint64(nodeID),
	}
}

type nodeFaultTransport struct {
	mesh   *FaultTCPMesh
	nodeID uint64
}

var (
	_ safekeeper.Transport               = (*nodeFaultTransport)(nil)
	_ safekeeper.ScopedTransportProvider = (*nodeFaultTransport)(nil)
)

func (n *nodeFaultTransport) ScopedTransport(groupKey string) safekeeper.Transport {
	return n.mesh.ScopedTransport(groupKey)
}

func (n *nodeFaultTransport) Register(nodeID uint64, handler safekeeper.MessageHandler) {
	n.mesh.Register(nodeID, handler)
}

func (n *nodeFaultTransport) Unregister(nodeID uint64) {
	n.mesh.Unregister(nodeID)
}

func (n *nodeFaultTransport) Send(ctx context.Context, msg *raftpb.Message) error {
	return n.mesh.Send(ctx, msg)
}

func (m *FaultTCPMesh) WireBytesSent() int64 { return m.wireBytesSent.Load() }
func (m *FaultTCPMesh) WireBytesRecv() int64 { return m.wireBytesRecv.Load() }
func (m *FaultTCPMesh) Dropped() int64       { return m.dropped.Load() }

func (m *FaultTCPMesh) CanDeliver(from, to int) bool {
	return m.fnet.CanDeliver(from, to)
}

func (m *FaultTCPMesh) CanBidirectionalReach(a, b int) bool {
	return m.fnet.CanDeliver(a, b) && m.fnet.CanDeliver(b, a)
}

func (m *FaultTCPMesh) IsNodeKilled(id int) bool      { return m.fnet.IsNodeKilled(id) }
func (m *FaultTCPMesh) IsNodePaused(id int) bool      { return m.fnet.IsNodePaused(id) }
func (m *FaultTCPMesh) IsNodeIsolated(id int) bool    { return m.fnet.IsNodeIsolated(id) }
func (m *FaultTCPMesh) IsNodePartitioned(id int) bool { return m.fnet.IsNodePartitioned(id) }

func (m *FaultTCPMesh) PartitionNode(id int)                 { m.fnet.PartitionNode(id) }
func (m *FaultTCPMesh) BlockLink(from, to int)               { m.fnet.BlockLink(from, to) }
func (m *FaultTCPMesh) SetPartitionGroups(groups [][]int)    { m.fnet.SetPartitionGroups(groups) }
func (m *FaultTCPMesh) SetMajoritiesRing(nodeIDs []int)      { m.fnet.SetMajoritiesRing(nodeIDs) }
func (m *FaultTCPMesh) PauseNode(id int)                     { m.fnet.PauseNode(id) }
func (m *FaultTCPMesh) ResumeNode(id int)                    { m.fnet.ResumeNode(id) }
func (m *FaultTCPMesh) HealAll()                             { m.fnet.HealAll() }
func (m *FaultTCPMesh) SeverNode(id int)                     { m.fnet.SeverNode(id) }
func (m *FaultTCPMesh) ReviveNode(id int)                    { m.fnet.ReviveNode(id) }
func (m *FaultTCPMesh) SetLinkDelay(d, jitter time.Duration) { m.fnet.SetLinkDelay(d, jitter) }

func (m *FaultTCPMesh) sampleOneWayDelay(from, to int) time.Duration {
	if from == to {
		return 0
	}
	rtt, jit := m.fnet.LinkDelay()
	if rtt <= 0 && jit <= 0 {
		return 0
	}
	oneWay := rtt.Nanoseconds() / 2
	if jit > 0 {
		j := jit.Nanoseconds()
		m.rngMu.Lock()
		delta := m.rng.Int63n(j+1) - j/2
		m.rngMu.Unlock()
		oneWay += delta
	}
	if oneWay < 0 {
		return 0
	}
	return time.Duration(oneWay)
}

func (m *FaultTCPMesh) sendImmediate(ctx context.Context, groupKey string, from, to int, msg *raftpb.Message) error {
	if !m.CanDeliver(from, to) {
		m.dropped.Add(1)
		return nil
	}
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil
	}
	tr := m.transports[from]
	m.mu.RUnlock()
	if tr == nil {
		m.dropped.Add(1)
		return nil
	}
	frameBytes := int64(proto.Size(msg) + tcpFrameOverheadBytes + len(groupKey))
	m.wireBytesSent.Add(frameBytes)
	return tr.ScopedTransport(groupKey).Send(ctx, msg)
}

func (m *FaultTCPMesh) sendDelayed(groupKey string, from, to int, msg *raftpb.Message, delay time.Duration) error {
	cloned, ok := proto.Clone(msg).(*raftpb.Message)
	if !ok {
		return nil
	}
	link := m.getOrCreateDelayLink(from, to)
	if link == nil {
		return nil
	}
	item := delayedRaftMsg{
		groupKey:  groupKey,
		msg:       cloned,
		deliverAt: time.Now().Add(delay),
	}
	select {
	case link.ch <- item:
		return nil
	case <-link.stopCh:
		return nil
	default:
		m.dropped.Add(1)
		return nil
	}
}

func (m *FaultTCPMesh) getOrCreateDelayLink(from, to int) *meshDelayLink {
	pair := meshLinkPair{from: from, to: to}
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil
	}
	link := m.links[pair]
	m.mu.RUnlock()
	if link != nil {
		return link
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	if link = m.links[pair]; link != nil {
		return link
	}
	link = &meshDelayLink{
		mesh:   m,
		from:   from,
		to:     to,
		ch:     make(chan delayedRaftMsg, delayLinkQueueSize),
		stopCh: make(chan struct{}),
	}
	m.links[pair] = link
	link.wg.Add(1)
	go link.run()
	return link
}

// Close shuts down all delay links, TCPTransports, and FaultyNetwork cleanly.
func (m *FaultTCPMesh) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	links := make([]*meshDelayLink, 0, len(m.links))
	for _, l := range m.links {
		links = append(links, l)
	}
	clear(m.links)
	trs := make([]*tcp.TCPTransport, 0, len(m.transports))
	for _, tr := range m.transports {
		trs = append(trs, tr)
	}
	m.mu.Unlock()

	for _, l := range links {
		l.close()
	}
	var firstErr error
	for _, tr := range trs {
		if err := tr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := m.fnet.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

type scopedFaultTransport struct {
	mesh     *FaultTCPMesh
	groupKey string
}

var _ safekeeper.Transport = (*scopedFaultTransport)(nil)

func (s *scopedFaultTransport) Register(nodeID uint64, handler safekeeper.MessageHandler) {
	id := int(nodeID)
	s.mesh.mu.RLock()
	tr := s.mesh.transports[id]
	s.mesh.mu.RUnlock()
	if tr == nil || handler == nil {
		return
	}
	wrapped := func(ctx context.Context, msg *raftpb.Message) error {
		if msg == nil {
			return nil
		}
		from := int(msg.GetFrom())
		to := id
		if from == 0 {
			from = to
		}
		frameBytes := int64(proto.Size(msg) + tcpFrameOverheadBytes + len(s.groupKey))
		s.mesh.wireBytesRecv.Add(frameBytes)
		if !s.mesh.CanDeliver(from, to) {
			s.mesh.dropped.Add(1)
			return nil
		}
		return handler(ctx, msg)
	}
	tr.ScopedTransport(s.groupKey).Register(nodeID, wrapped)
}

func (s *scopedFaultTransport) Unregister(nodeID uint64) {
	id := int(nodeID)
	s.mesh.mu.RLock()
	tr := s.mesh.transports[id]
	s.mesh.mu.RUnlock()
	if tr == nil {
		return
	}
	tr.ScopedTransport(s.groupKey).Unregister(nodeID)
}

func (s *scopedFaultTransport) Send(ctx context.Context, msg *raftpb.Message) error {
	if msg == nil {
		return nil
	}
	from := int(msg.GetFrom())
	to := int(msg.GetTo())
	if from <= 0 || from > s.mesh.nodes || to <= 0 || to > s.mesh.nodes {
		s.mesh.dropped.Add(1)
		return nil
	}
	if !s.mesh.CanDeliver(from, to) {
		s.mesh.dropped.Add(1)
		return nil
	}
	delay := s.mesh.sampleOneWayDelay(from, to)
	if delay <= 0 {
		return s.mesh.sendImmediate(ctx, s.groupKey, from, to, msg)
	}
	return s.mesh.sendDelayed(s.groupKey, from, to, msg, delay)
}

// p2pCountingReadCloser accounts HTTP body bytes transferred over P2P snapshots.
type p2pCountingReadCloser struct {
	rc      io.ReadCloser
	counter *atomic.Int64
}

func (c *p2pCountingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 {
		c.counter.Add(int64(n))
	}
	return n, err
}

func (c *p2pCountingReadCloser) Close() error {
	return c.rc.Close()
}

type p2pCountingTransport struct {
	base      http.RoundTripper
	bytesSent *atomic.Int64
	bytesRecv *atomic.Int64
}

func (t *p2pCountingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.ContentLength > 0 {
		t.bytesSent.Add(req.ContentLength)
	} else if req.Body != nil {
		cp := req.Clone(req.Context())
		cp.Body = &p2pCountingReadCloser{rc: req.Body, counter: t.bytesSent}
		req = cp
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.Body != nil && req.Method != http.MethodHead {
		resp.Body = &p2pCountingReadCloser{rc: resp.Body, counter: t.bytesRecv}
	}
	return resp, nil
}

func newP2PCountingHTTPClient(bytesSent, bytesRecv *atomic.Int64) *http.Client {
	tr := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     30 * time.Second,
	}
	return &http.Client{
		Transport: &p2pCountingTransport{
			base:      tr,
			bytesSent: bytesSent,
			bytesRecv: bytesRecv,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
