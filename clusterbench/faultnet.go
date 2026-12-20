package clusterbench

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// MaxTransportFrameBytes is the maximum single framed payload size accepted
// by FaultyNetwork connections (64 MiB).
const MaxTransportFrameBytes = 64 << 20

// FaultyNetwork is a reusable, rootless, multiplexed TCP fault-injection
// network layer supporting:
//   - per-link pipelined propagation delay (LinkDelay/2) and jitter
//   - asymmetric directed link drop matrix (BlockLink / SetMajoritiesRing / SetPartitionGroups)
//   - full node isolation (PartitionNode) and SIGSTOP/GC-pause simulation (PauseNode)
//   - instant TCP connection sever on node crash (SeverNode / ReviveNode)
//   - atomic wire byte accounting (WireBytesSent / WireBytesRecv)
//   - transparent TCP proxying (AddTCPProxy) for external transports
type FaultyNetwork struct {
	delayNS  atomic.Int64 // RTT in nanoseconds; one-way hop uses delayNS/2
	jitterNS atomic.Int64 // RTT jitter in nanoseconds

	wireBytesSent atomic.Int64
	wireBytesRecv atomic.Int64
	droppedFrames atomic.Int64

	mu           sync.RWMutex
	closed       bool
	partitioned  map[int]bool
	killed       map[int]bool
	paused       map[int]bool
	blockedLinks map[linkPair]bool
	nodes        map[int]*faultNode
	links        map[linkPair]*faultLink
	nodeConns    map[int]map[io.Closer]struct{}
	proxies      []*faultTCPProxy
	rng          *rand.Rand
	rngMu        sync.Mutex
}

type linkPair struct {
	from int
	to   int
}

type delayedFrame struct {
	payload   []byte
	deliverAt time.Time
}

type faultNode struct {
	id      int
	ln      net.Listener
	addr    string
	handler func(fromNode int, payload []byte)
	stopCh  chan struct{}
	once    sync.Once
	wg      sync.WaitGroup
}

type faultLink struct {
	net    *FaultyNetwork
	from   int
	to     int
	ch     chan delayedFrame
	stopCh chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

// NewFaultyNetwork creates a FaultyNetwork with initial RTT delay and jitter.
func NewFaultyNetwork(delay, jitter time.Duration) *FaultyNetwork {
	fn := &FaultyNetwork{
		partitioned:  make(map[int]bool),
		killed:       make(map[int]bool),
		paused:       make(map[int]bool),
		blockedLinks: make(map[linkPair]bool),
		nodes:        make(map[int]*faultNode),
		links:        make(map[linkPair]*faultLink),
		nodeConns:    make(map[int]map[io.Closer]struct{}),
		rng:          rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	fn.SetLinkDelay(delay, jitter)
	return fn
}

// SetSeed makes jitter sampling deterministic for reproducible fault runs.
func (n *FaultyNetwork) SetSeed(seed int64) {
	n.rngMu.Lock()
	n.rng = rand.New(rand.NewSource(seed))
	n.rngMu.Unlock()
}

// SetLinkDelay sets the simulated round-trip delay and jitter between distinct
// nodes. Each one-way hop adds delay/2 ± jitter/2 (clamped >= 0).
func (n *FaultyNetwork) SetLinkDelay(delay, jitter time.Duration) {
	if delay < 0 {
		delay = 0
	}
	if jitter < 0 {
		jitter = 0
	}
	n.delayNS.Store(delay.Nanoseconds())
	n.jitterNS.Store(jitter.Nanoseconds())
}

// LinkDelay returns the currently configured RTT delay and jitter.
func (n *FaultyNetwork) LinkDelay() (time.Duration, time.Duration) {
	return time.Duration(n.delayNS.Load()), time.Duration(n.jitterNS.Load())
}

// WireBytesSent returns total framed bytes written to TCP sockets.
func (n *FaultyNetwork) WireBytesSent() int64 { return n.wireBytesSent.Load() }

// WireBytesRecv returns total framed bytes read from TCP sockets.
func (n *FaultyNetwork) WireBytesRecv() int64 { return n.wireBytesRecv.Load() }

// DroppedFrames returns total frames dropped by partitions, kills, or pauses.
func (n *FaultyNetwork) DroppedFrames() int64 { return n.droppedFrames.Load() }

func (n *FaultyNetwork) sampleOneWayDelay() time.Duration {
	rtt := n.delayNS.Load()
	jit := n.jitterNS.Load()
	if rtt == 0 && jit == 0 {
		return 0
	}
	oneWay := rtt / 2
	if jit > 0 {
		n.rngMu.Lock()
		delta := n.rng.Int63n(jit+1) - jit/2
		n.rngMu.Unlock()
		oneWay += delta
	}
	if oneWay < 0 {
		return 0
	}
	return time.Duration(oneWay)
}

// RegisterNode binds a loopback TCP listener for nodeID and delivers framed
// payloads arriving from peers to handler.
func (n *FaultyNetwork) RegisterNode(nodeID int, handler func(fromNode int, payload []byte)) (string, error) {
	if handler == nil {
		return "", errors.New("faultnet: nil handler")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("faultnet: listen node %d: %w", nodeID, err)
	}

	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		_ = ln.Close()
		return "", ErrClosed
	}
	if old, ok := n.nodes[nodeID]; ok {
		delete(n.nodes, nodeID)
		n.mu.Unlock()
		old.close()
		n.mu.Lock()
	}
	delete(n.killed, nodeID)
	delete(n.paused, nodeID)
	fn := &faultNode{
		id:      nodeID,
		ln:      ln,
		addr:    ln.Addr().String(),
		handler: handler,
		stopCh:  make(chan struct{}),
	}
	n.nodes[nodeID] = fn
	n.mu.Unlock()

	fn.wg.Add(1)
	go n.acceptLoop(fn)
	return fn.addr, nil
}

// UnregisterNode stops accepting traffic for nodeID and closes its listener.
func (n *FaultyNetwork) UnregisterNode(nodeID int) {
	n.mu.Lock()
	fn, ok := n.nodes[nodeID]
	delete(n.nodes, nodeID)
	var toStop []*faultLink
	for pair, link := range n.links {
		if pair.from == nodeID || pair.to == nodeID {
			toStop = append(toStop, link)
			delete(n.links, pair)
		}
	}
	n.mu.Unlock()

	n.severConnsLocked(nodeID)
	for _, link := range toStop {
		link.close()
	}
	if ok {
		fn.close()
	}
}

func (fn *faultNode) close() {
	fn.once.Do(func() {
		close(fn.stopCh)
		_ = fn.ln.Close()
	})
	fn.wg.Wait()
}

func (n *FaultyNetwork) acceptLoop(fn *faultNode) {
	defer fn.wg.Done()
	for {
		conn, err := fn.ln.Accept()
		if err != nil {
			select {
			case <-fn.stopCh:
				return
			default:
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					continue
				}
				return
			}
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		n.trackConn(fn.id, conn)
		fn.wg.Add(1)
		go n.serveConn(fn, conn)
	}
}

func (n *FaultyNetwork) serveConn(fn *faultNode, conn net.Conn) {
	defer fn.wg.Done()
	defer func() {
		n.untrackConn(fn.id, conn)
		_ = conn.Close()
	}()

	br := bufio.NewReaderSize(conn, 64*1024)
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return
		}
		fromNode := int(int32(binary.BigEndian.Uint32(hdr[0:4])))
		size := binary.BigEndian.Uint32(hdr[4:8])
		if size > MaxTransportFrameBytes {
			return
		}
		payload := make([]byte, size)
		if size > 0 {
			if _, err := io.ReadFull(br, payload); err != nil {
				return
			}
		}
		n.wireBytesRecv.Add(int64(8 + len(payload)))
		if !n.CanDeliver(fromNode, fn.id) {
			n.droppedFrames.Add(1)
			continue
		}
		fn.handler(fromNode, payload)
	}
}

// CanDeliver reports whether traffic from src to dst is currently permitted
// (neither node killed, paused, or isolated, and the directed link is unblocked).
func (n *FaultyNetwork) CanDeliver(fromNode, toNode int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.closed {
		return false
	}
	if n.killed[fromNode] || n.killed[toNode] {
		return false
	}
	if n.paused[fromNode] || n.paused[toNode] {
		return false
	}
	if fromNode == toNode {
		return true
	}
	if n.partitioned[fromNode] || n.partitioned[toNode] {
		return false
	}
	if n.blockedLinks[linkPair{from: fromNode, to: toNode}] {
		return false
	}
	return true
}

// IsNodePaused reports whether nodeID is currently paused (SIGSTOP/GC pause).
func (n *FaultyNetwork) IsNodePaused(nodeID int) bool {
	n.mu.RLock()
	paused := n.paused[nodeID]
	n.mu.RUnlock()
	return paused
}

// IsNodeKilled reports whether nodeID is currently marked killed/severed.
func (n *FaultyNetwork) IsNodeKilled(nodeID int) bool {
	n.mu.RLock()
	killed := n.killed[nodeID]
	n.mu.RUnlock()
	return killed
}

// IsNodeIsolated reports whether nodeID is symmetrically isolated via PartitionNode.
func (n *FaultyNetwork) IsNodeIsolated(nodeID int) bool {
	n.mu.RLock()
	iso := n.partitioned[nodeID]
	n.mu.RUnlock()
	return iso
}

// IsNodePartitioned reports whether nodeID is isolated or has blocked links.
func (n *FaultyNetwork) IsNodePartitioned(nodeID int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.partitioned[nodeID] {
		return true
	}
	for pair := range n.blockedLinks {
		if pair.from == nodeID || pair.to == nodeID {
			return true
		}
	}
	return false
}

// Send transmits payload from fromNode to toNode over a multiplexed loopback
// TCP connection, applying simulated pipelined one-way propagation delay +
// jitter and enforcing partition/kill/pause faults.
func (n *FaultyNetwork) Send(fromNode, toNode int, payload []byte) error {
	_, err := n.SendChecked(fromNode, toNode, payload)
	return err
}

// SendChecked behaves like Send and also reports whether the frame was accepted
// into the outbound link queue (accepted=true) or dropped due to a partition,
// node kill/pause, or congested link queue (accepted=false, err=nil).
func (n *FaultyNetwork) SendChecked(fromNode, toNode int, payload []byte) (bool, error) {
	if len(payload) > MaxTransportFrameBytes {
		return false, fmt.Errorf("faultnet: frame size %d exceeds max transport frame %d bytes", len(payload), MaxTransportFrameBytes)
	}
	if !n.CanDeliver(fromNode, toNode) {
		n.droppedFrames.Add(1)
		return false, nil
	}

	cp := make([]byte, len(payload))
	copy(cp, payload)

	link, err := n.getOrCreateLink(fromNode, toNode)
	if err != nil {
		return false, err
	}

	delay := n.sampleOneWayDelay()
	frame := delayedFrame{
		payload:   cp,
		deliverAt: time.Now().Add(delay),
	}

	select {
	case link.ch <- frame:
		return true, nil
	case <-link.stopCh:
		return false, nil
	default:
		// Outbound buffer full: drop like congested UDP/TCP queue rather than
		// deadlocking Raft worker loops.
		n.droppedFrames.Add(1)
		return false, nil
	}
}

func (n *FaultyNetwork) getOrCreateLink(fromNode, toNode int) (*faultLink, error) {
	pair := linkPair{from: fromNode, to: toNode}
	n.mu.RLock()
	if n.closed {
		n.mu.RUnlock()
		return nil, ErrClosed
	}
	link, ok := n.links[pair]
	n.mu.RUnlock()
	if ok {
		return link, nil
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, ErrClosed
	}
	if link, ok = n.links[pair]; ok {
		return link, nil
	}
	link = &faultLink{
		net:    n,
		from:   fromNode,
		to:     toNode,
		ch:     make(chan delayedFrame, 4096),
		stopCh: make(chan struct{}),
	}
	n.links[pair] = link
	link.wg.Add(1)
	go link.run()
	return link, nil
}

func (l *faultLink) close() {
	l.once.Do(func() {
		close(l.stopCh)
	})
	l.wg.Wait()
}

func (l *faultLink) run() {
	defer l.wg.Done()

	var (
		conn    net.Conn
		bw      *bufio.Writer
		timer   *time.Timer
		pending []delayedFrame
	)
	closeConn := func() {
		if conn != nil {
			l.net.untrackConn(l.from, conn)
			l.net.untrackConn(l.to, conn)
			_ = conn.Close()
			conn = nil
			bw = nil
		}
	}
	defer func() {
		closeConn()
		if timer != nil {
			timer.Stop()
		}
	}()

	ensureConn := func() bool {
		if conn != nil {
			return true
		}
		l.net.mu.RLock()
		dst, ok := l.net.nodes[l.to]
		var addr string
		if ok {
			addr = dst.addr
		}
		l.net.mu.RUnlock()
		if !ok || addr == "" {
			return false
		}
		d := net.Dialer{Timeout: 500 * time.Millisecond}
		c, err := d.Dial("tcp", addr)
		if err != nil {
			return false
		}
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		l.net.trackConn(l.from, c)
		l.net.trackConn(l.to, c)
		conn = c
		bw = bufio.NewWriterSize(c, 64*1024)
		return true
	}

	var hdr [8]byte
	writeBatch := func(batch []delayedFrame) bool {
		if len(batch) == 0 {
			return true
		}
		if !l.net.CanDeliver(l.from, l.to) {
			l.net.droppedFrames.Add(int64(len(batch)))
			return true
		}
		if !ensureConn() {
			l.net.droppedFrames.Add(int64(len(batch)))
			return false
		}
		for _, f := range batch {
			if !l.net.CanDeliver(l.from, l.to) {
				l.net.droppedFrames.Add(1)
				continue
			}
			binary.BigEndian.PutUint32(hdr[0:4], uint32(int32(l.from)))
			binary.BigEndian.PutUint32(hdr[4:8], uint32(len(f.payload)))
			// Account wireBytesSent strictly BEFORE writing to bw so even
			// intermediate >64 KiB bufio flushes or immediate loopback wakeups
			// on serveConn observe wireBytesSent happens-before delivery.
			l.net.wireBytesSent.Add(int64(8 + len(f.payload)))
			if _, err := bw.Write(hdr[:]); err != nil {
				closeConn()
				return false
			}
			if len(f.payload) > 0 {
				if _, err := bw.Write(f.payload); err != nil {
					closeConn()
					return false
				}
			}
		}
		if err := bw.Flush(); err != nil {
			closeConn()
			return false
		}
		return true
	}

	var readyBatch []delayedFrame
	for {
		var first delayedFrame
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

		// Wait for propagation delay of the head-of-line frame while draining
		// newly enqueued frames in flight (true pipelining!).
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
					if len(pending) >= 2048 {
						// Avoid unbounded slice growth if queue is saturated.
						<-timer.C
						break waitLoop
					}
				}
			}
		}

		now := time.Now()
		readyBatch = append(readyBatch[:0], first)

		// Drain any additional frames whose propagation delay has already elapsed.
		for len(pending) > 0 && !pending[0].deliverAt.After(now) {
			readyBatch = append(readyBatch, pending[0])
			pending = pending[1:]
		}
	drainCh:
		for i := 0; i < 128; i++ {
			select {
			case next := <-l.ch:
				if !next.deliverAt.After(now) {
					readyBatch = append(readyBatch, next)
				} else {
					pending = append(pending, next)
					break drainCh
				}
			default:
				break drainCh
			}
		}

		// Write batch; if a cached socket broke (e.g. after SeverNode+ReviveNode),
		// redial once and resend so revived peers reconnect seamlessly.
		if !writeBatch(readyBatch) && l.net.CanDeliver(l.from, l.to) {
			writeBatch(readyBatch)
		}
	}
}

// PartitionNode isolates nodeID symmetrically from all other nodes.
func (n *FaultyNetwork) PartitionNode(nodeID int) {
	n.mu.Lock()
	n.partitioned[nodeID] = true
	n.mu.Unlock()
}

// BlockLink blocks directed traffic from -> to (asymmetric fault injection).
func (n *FaultyNetwork) BlockLink(from, to int) {
	n.mu.Lock()
	n.blockedLinks[linkPair{from: from, to: to}] = true
	n.mu.Unlock()
}

// AllowLink unblocks directed traffic from -> to.
func (n *FaultyNetwork) AllowLink(from, to int) {
	n.mu.Lock()
	delete(n.blockedLinks, linkPair{from: from, to: to})
	n.mu.Unlock()
}

// SetPartitionGroups partitions nodes into disjoint communication groups (such
// as partition-halves): nodes in different groups cannot communicate.
func (n *FaultyNetwork) SetPartitionGroups(groups [][]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.partitioned)
	clear(n.blockedLinks)
	groupOf := make(map[int]int)
	var all []int
	for gi, g := range groups {
		for _, id := range g {
			groupOf[id] = gi
			all = append(all, id)
		}
	}
	for _, a := range all {
		for _, b := range all {
			if groupOf[a] != groupOf[b] {
				n.blockedLinks[linkPair{from: a, to: b}] = true
			}
		}
	}
}

// SetMajoritiesRing configures a Jepsen partition-majorities-ring topology over
// nodeIDs: each node can communicate with itself and its immediate ring
// neighbors (creating overlapping majorities on 3 or 5 nodes).
func (n *FaultyNetwork) SetMajoritiesRing(nodeIDs []int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.partitioned)
	clear(n.blockedLinks)
	m := len(nodeIDs)
	if m < 3 {
		return
	}
	if m == 3 {
		// On 3 nodes, block (0 <-> 2) while node 1 bridges both -> overlapping
		// majorities {0,1} and {1,2}.
		n.blockedLinks[linkPair{from: nodeIDs[0], to: nodeIDs[2]}] = true
		n.blockedLinks[linkPair{from: nodeIDs[2], to: nodeIDs[0]}] = true
		return
	}
	// On >= 4 nodes (e.g. 5 nodes), each node i talks only to i-1, i, i+1 mod m.
	for i := 0; i < m; i++ {
		prev := (i - 1 + m) % m
		next := (i + 1) % m
		for j := 0; j < m; j++ {
			if j == i || j == prev || j == next {
				continue
			}
			n.blockedLinks[linkPair{from: nodeIDs[i], to: nodeIDs[j]}] = true
		}
	}
}

// PauseNode freezes network delivery to/from nodeID (simulating SIGSTOP or a
// stop-the-world GC pause).
func (n *FaultyNetwork) PauseNode(nodeID int) {
	n.mu.Lock()
	n.paused[nodeID] = true
	n.mu.Unlock()
}

// ResumeNode unfreezes network delivery for nodeID.
func (n *FaultyNetwork) ResumeNode(nodeID int) {
	n.mu.Lock()
	delete(n.paused, nodeID)
	n.mu.Unlock()
}

// HealAll clears all node partitions, asymmetric link blocks, and pauses.
func (n *FaultyNetwork) HealAll() {
	n.mu.Lock()
	clear(n.partitioned)
	clear(n.blockedLinks)
	clear(n.paused)
	n.mu.Unlock()
}

// SeverNode marks nodeID killed and immediately closes every active TCP
// connection involving nodeID (producing instant EOF/reset rather than waiting
// for OS TCP timeouts).
func (n *FaultyNetwork) SeverNode(nodeID int) {
	n.mu.Lock()
	n.killed[nodeID] = true
	n.mu.Unlock()
	n.severConnsLocked(nodeID)
}

// ReviveNode clears the killed state for nodeID so a restarted node can
// communicate again.
func (n *FaultyNetwork) ReviveNode(nodeID int) {
	n.mu.Lock()
	delete(n.killed, nodeID)
	delete(n.paused, nodeID)
	n.mu.Unlock()
}

func (n *FaultyNetwork) trackConn(nodeID int, c io.Closer) {
	n.mu.Lock()
	if n.closed || n.killed[nodeID] {
		n.mu.Unlock()
		_ = c.Close()
		return
	}
	m, ok := n.nodeConns[nodeID]
	if !ok {
		m = make(map[io.Closer]struct{})
		n.nodeConns[nodeID] = m
	}
	m[c] = struct{}{}
	n.mu.Unlock()
}

func (n *FaultyNetwork) untrackConn(nodeID int, c io.Closer) {
	n.mu.Lock()
	if m, ok := n.nodeConns[nodeID]; ok {
		delete(m, c)
	}
	n.mu.Unlock()
}

func (n *FaultyNetwork) severConnsLocked(nodeID int) {
	n.mu.Lock()
	m := n.nodeConns[nodeID]
	delete(n.nodeConns, nodeID)
	var closers []io.Closer
	for c := range m {
		closers = append(closers, c)
	}
	n.mu.Unlock()

	for _, c := range closers {
		_ = c.Close()
	}
}

// Close shuts down all listeners, peer links, proxies, and active connections.
func (n *FaultyNetwork) Close() error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil
	}
	n.closed = true
	nodes := make([]*faultNode, 0, len(n.nodes))
	for _, fn := range n.nodes {
		nodes = append(nodes, fn)
	}
	clear(n.nodes)
	links := make([]*faultLink, 0, len(n.links))
	for _, l := range n.links {
		links = append(links, l)
	}
	clear(n.links)
	proxies := append([]*faultTCPProxy(nil), n.proxies...)
	n.proxies = nil
	var closers []io.Closer
	for _, m := range n.nodeConns {
		for c := range m {
			closers = append(closers, c)
		}
	}
	clear(n.nodeConns)
	n.mu.Unlock()

	for _, c := range closers {
		_ = c.Close()
	}
	for _, p := range proxies {
		p.close()
	}
	for _, l := range links {
		l.close()
	}
	for _, fn := range nodes {
		fn.close()
	}
	return nil
}

// faultTCPProxy provides a transparent TCP proxy endpoint for external Raft
// transports (such as Dragonboat) so they inherit FaultyNetwork delay,
// partitions, severs, and wire-byte accounting.
type faultTCPProxy struct {
	net        *FaultyNetwork
	targetNode int
	targetAddr string
	ln         net.Listener
	stopCh     chan struct{}
	once       sync.Once
	wg         sync.WaitGroup
}

// AddTCPProxy creates a loopback TCP proxy forwarding to targetAddr on behalf
// of targetNode, enforcing FaultyNetwork delay, partition/kill/pause faults,
// and wire-byte accounting. Returns the proxy listen address.
func (n *FaultyNetwork) AddTCPProxy(targetNode int, targetAddr string) (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	p := &faultTCPProxy{
		net:        n,
		targetNode: targetNode,
		targetAddr: targetAddr,
		ln:         ln,
		stopCh:     make(chan struct{}),
	}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		_ = ln.Close()
		return "", ErrClosed
	}
	n.proxies = append(n.proxies, p)
	n.mu.Unlock()

	p.wg.Add(1)
	go p.acceptLoop()
	return ln.Addr().String(), nil
}

func (p *faultTCPProxy) close() {
	p.once.Do(func() {
		close(p.stopCh)
		_ = p.ln.Close()
	})
	p.wg.Wait()
}

func (p *faultTCPProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		clientConn, err := p.ln.Accept()
		if err != nil {
			select {
			case <-p.stopCh:
				return
			default:
				return
			}
		}
		if p.net.IsNodeKilled(p.targetNode) || p.net.IsNodePartitioned(p.targetNode) || p.net.IsNodePaused(p.targetNode) {
			_ = clientConn.Close()
			continue
		}
		backendConn, err := net.DialTimeout("tcp", p.targetAddr, 500*time.Millisecond)
		if err != nil {
			_ = clientConn.Close()
			continue
		}
		p.net.trackConn(p.targetNode, clientConn)
		p.net.trackConn(p.targetNode, backendConn)
		p.wg.Add(2)
		go p.pipe(clientConn, backendConn, true)
		go p.pipe(backendConn, clientConn, false)
	}
}

func (p *faultTCPProxy) pipe(src, dst net.Conn, inbound bool) {
	defer p.wg.Done()
	defer func() {
		p.net.untrackConn(p.targetNode, src)
		p.net.untrackConn(p.targetNode, dst)
		_ = src.Close()
		_ = dst.Close()
	}()

	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if p.net.IsNodeKilled(p.targetNode) || p.net.IsNodePartitioned(p.targetNode) || p.net.IsNodePaused(p.targetNode) {
				p.net.droppedFrames.Add(1)
				return
			}
			if d := p.net.sampleOneWayDelay(); d > 0 {
				t := time.NewTimer(d)
				select {
				case <-p.stopCh:
					t.Stop()
					return
				case <-t.C:
				}
			}
			if inbound {
				p.net.wireBytesRecv.Add(int64(n))
			} else {
				p.net.wireBytesSent.Add(int64(n))
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// SleepContext sleeps for d or returns early if ctx is cancelled.
func SleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
