package rtclient

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/subiz/header"
	"github.com/subiz/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	fastTimeout     = 2 * time.Second // PublishFast
	batchTimeout    = 5 * time.Second // one attempt to send a batch
	fullSyncTimeout = 5 * time.Second // sync while holding no topics
	leaveTimeout    = time.Second
	closeTimeout    = 5 * time.Second

	maxBatchEvents = 1000
	maxBatchBytes  = 1 << 20
	maxQueueEvents = 20_000
	maxQueueBytes  = 32 << 20

	minRetryDelay = 200 * time.Millisecond
	maxRetryDelay = 2 * time.Second

	// changes kept while waiting for the full list
	maxPendingChanges = 1000
)

var errBadSync = errors.New("rtclient: realtime did not send a full list")
var errOtherProcess = errors.New("rtclient: message for another process")

type entry struct {
	accid  string
	topics []string
	event  *header.Event
	size   int
	at     time.Time
}

// peer is the relation with one realtime pod.
type peer struct {
	h      *helper
	addr   string
	client header.PubsubClient

	lock sync.Mutex
	// synced tells that topics is current, so events can be dropped. While it is
	// false every event is sent.
	synced  bool
	bootID  string
	version int64
	topics  map[string]struct{}
	// Changes received while not synced. The full list being fetched may be
	// older than them, and realtime counts on them being applied.
	pending []*header.RealtimeInterest
	// generation changes when the list stops being current, so the answer of a
	// sync that started before is not used.
	generation int64
	// batching tells that realtime understands PsMessage.messages: older
	// versions accept the call but ignore the field.
	batching bool

	queue      []*entry
	queueBytes int
	sending    bool

	resync chan struct{} // sync now
	wake   chan struct{} // the queue has changed
	left   chan struct{} // closed once realtime knows this process is leaving

	lastSyncError string // only used by syncLoop
}

func newPeer(h *helper, addr string, client header.PubsubClient) *peer {
	return &peer{
		h: h, addr: addr, client: client,
		resync: make(chan struct{}, 1),
		wake:   make(chan struct{}, 1),
		left:   make(chan struct{}),
	}
}

func randomID() string {
	b := make([]byte, 12)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func notify(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// ---- topics ----

// match returns the topics that have a listener. sure is false when that is
// unknown: all the topics are returned.
func (p *peer) match(accid string, topics []string) (matched []string, sure bool) {
	if !p.h.ownAccount(accid) {
		return topics, false
	}
	p.lock.Lock()
	defer p.lock.Unlock()
	if !p.synced {
		return topics, false
	}
	for _, topic := range topics {
		if _, has := p.topics[topic]; has {
			matched = append(matched, topic)
		}
	}
	return matched, true
}

// filter returns the topics to publish to, none to drop the event.
func (p *peer) filter(path, accid string, topics []string) []string {
	matched, sure := p.match(accid, topics)
	if !sure {
		return topics
	}
	if len(matched) > 0 {
		return matched
	}
	if p.h.cfg.dryRun {
		p.checkSkip(accid, topics)
		return topics
	}
	return nil
}

// at most this many IsSubscribed run at once during a dry run
var dryRunSlots = make(chan struct{}, 32)

// checkSkip asks realtime whether an event was right to be dropped.
func (p *peer) checkSkip(accid string, topics []string) {
	select {
	case dryRunSlots <- struct{}{}:
	default:
		return
	}
	topics = slices.Clone(topics)
	go func() {
		defer func() { <-dryRunSlots }()
		ctx, cancel := context.WithTimeout(context.Background(), fastTimeout)
		defer cancel()
		out, err := p.client.IsSubscribed(ctx, &header.PsMessage{AccountId: accid, Topics: topics})
		switch {
		case err != nil:
		case out.GetId() == "":
		default:
			log.Err(accid, errors.New("rtclient: would drop an event with a listener"), "RTCLIENT_DRY_RUN", topics)
		}
	}()
}

// Subscribe receives the topics that got their first listener. Answering
// without error promises that no later event of these topics will be dropped.
func (h *helper) Subscribe(ctx context.Context, in *header.RealtimeInterest) (*header.Response, error) {
	if in.GetProcessId() != h.processID {
		// the ip belonged to another pod
		return nil, status.Error(codes.FailedPrecondition, errOtherProcess.Error())
	}
	p := h.peerOfBoot(in)
	if p == nil {
		// No list from this boot: realtime has restarted, or this process is
		// still starting. Which pod is calling is unknown, so none is trusted.
		for _, p := range h.peers {
			p.receiveUnknown(in)
		}
		return &header.Response{}, nil
	}
	p.receive(in)
	return &header.Response{}, nil
}

func (h *helper) peerOfBoot(in *header.RealtimeInterest) *peer {
	for _, p := range h.peers {
		p.lock.Lock()
		found := p.synced && p.bootID == in.GetBootId()
		p.lock.Unlock()
		if found {
			return p
		}
	}
	return nil
}

// receive applies a change sent by the pod this peer is synced with.
func (p *peer) receive(in *header.RealtimeInterest) {
	p.lock.Lock()
	defer p.lock.Unlock()
	if !p.synced {
		p.keepPending(in) // lost the list in between
		return
	}
	if p.bootID != in.GetBootId() {
		return // realtime restarted in between, the change is void
	}
	if !p.apply(in) {
		p.invalidate()
		p.keepPending(in)
	}
}

func (p *peer) receiveUnknown(in *header.RealtimeInterest) {
	p.lock.Lock()
	defer p.lock.Unlock()
	if p.synced {
		p.invalidate()
	}
	p.keepPending(in)
}

// keepPending requires lock.
func (p *peer) keepPending(in *header.RealtimeInterest) {
	if len(p.pending) >= maxPendingChanges {
		// too many to keep: fetch a list that is newer than all of them
		p.invalidate()
	}
	p.pending = append(p.pending, in)
	notify(p.resync)
}

// apply requires lock. It returns false if a change was missed.
func (p *peer) apply(in *header.RealtimeInterest) bool {
	if in.GetFull() {
		p.topics = make(map[string]struct{}, len(in.GetAdd()))
		for _, topic := range in.GetAdd() {
			p.topics[topic] = struct{}{}
		}
		p.bootID, p.version = in.GetBootId(), in.GetVersion()
		return true
	}
	if in.GetVersion() <= p.version {
		return true // already applied
	}
	if in.GetFromVersion() != p.version {
		return false
	}
	for _, topic := range in.GetRemove() {
		delete(p.topics, topic)
	}
	for _, topic := range in.GetAdd() {
		p.topics[topic] = struct{}{}
	}
	p.version = in.GetVersion()
	return true
}

// invalidate requires lock. Every event is sent until the next sync.
func (p *peer) invalidate() {
	p.synced = false
	p.generation++
	p.bootID, p.version, p.topics, p.pending = "", 0, nil, nil
}

// ---- sync ----

func (p *peer) syncLoop() {
	defer close(p.left)
	for {
		err := p.sync()
		if !p.h.closing() {
			p.reportSync(err)
		}
		timer := time.NewTimer(p.h.cfg.syncInterval)
		select {
		case <-timer.C:
		case <-p.resync:
			if err != nil {
				// do not spin while realtime is failing
				select {
				case <-time.After(minRetryDelay):
				case <-p.h.ctx.Done():
				}
			}
		case <-p.h.ctx.Done():
		}
		timer.Stop()
		if p.h.closing() {
			p.leave()
			return
		}
	}
}

func (p *peer) reportSync(err error) {
	message := ""
	if err != nil {
		message = err.Error()
	}
	if message != p.lastSyncError {
		p.lastSyncError = message
		if err != nil {
			log.Info("RTCLIENT: every event is sent, cannot sync with", p.addr, message)
		} else {
			log.Info("RTCLIENT: synced with", p.addr)
		}
	}
}

func (p *peer) request() (*header.RealtimeSubSyncRequest, error) {
	address, err := p.h.listen()
	if err != nil {
		return nil, err
	}
	// account_id must stay empty: realtime would forward the call to the pod of
	// that account
	return &header.RealtimeSubSyncRequest{
		ProcessId:  p.h.processID,
		Address:    address,
		ShardIndex: int32(p.h.cfg.shardIndex),
		ShardTotal: int32(p.h.cfg.shardTotal),
	}, nil
}

// sync registers this process and makes the list of topics current. It is also
// the heartbeat: a failure means the list can no longer be trusted.
func (p *peer) sync() error {
	req, err := p.request()
	if err != nil {
		return err
	}
	p.lock.Lock()
	generation := p.generation
	timeout := fullSyncTimeout
	if p.synced {
		// Realtime counts on this to be short: after a restart it waits 5
		// seconds for every publisher to notice.
		timeout = p.h.cfg.syncTimeout
		req.BootId, req.Version = p.bootID, p.version
	}
	p.lock.Unlock()

	ctx, cancel := context.WithTimeout(p.h.ctx, timeout)
	defer cancel()
	res, err := p.client.SyncInterest(ctx, req)

	p.lock.Lock()
	defer p.lock.Unlock()
	if err != nil {
		p.batching = false
		if p.synced {
			p.invalidate()
		}
		return err
	}
	p.batching = true
	if generation != p.generation {
		notify(p.resync) // the list was dropped while waiting
		return nil
	}
	return p.applySync(res)
}

// applySync requires lock.
func (p *peer) applySync(res *header.RealtimeInterest) error {
	if !p.synced {
		// version 0 means "holds no list" to realtime
		if !res.GetFull() || res.GetVersion() <= 0 {
			return errBadSync
		}
		pending := p.pending
		p.pending = nil
		p.apply(res)
		for _, in := range pending {
			// changes of another pod are kept too, see Subscribe
			if in.GetBootId() == p.bootID && !p.apply(in) {
				p.invalidate()
				notify(p.resync)
				return nil
			}
		}
		p.synced = true
		return nil
	}

	if res.GetFull() {
		if res.GetVersion() <= 0 {
			p.invalidate()
			return errBadSync
		}
		// a change may have come in while realtime was answering
		if res.GetBootId() != p.bootID || res.GetVersion() >= p.version {
			p.apply(res)
		}
		return nil
	}
	if res.GetVersion() == 0 && res.GetBootId() == "" {
		return nil // nothing new
	}
	if res.GetBootId() != p.bootID || !p.apply(res) {
		p.invalidate()
		notify(p.resync)
	}
	return nil
}

func (p *peer) leave() {
	p.lock.Lock()
	p.invalidate() // realtime stops reporting topics
	p.lock.Unlock()
	req, err := p.request()
	if err != nil {
		return
	}
	req.Leaving = true
	ctx, cancel := context.WithTimeout(context.Background(), leaveTimeout)
	defer cancel()
	p.client.SyncInterest(ctx, req)
}

// ---- batch ----

func (p *peer) enqueue(e *entry) {
	e.at = time.Now()
	e.size = proto.Size(e.event)
	for _, topic := range e.topics {
		e.size += len(topic)
	}
	dropped := 0
	p.lock.Lock()
	p.queue = append(p.queue, e)
	p.queueBytes += e.size
	for len(p.queue) > 1 && (len(p.queue) > maxQueueEvents || p.queueBytes > maxQueueBytes) {
		p.queueBytes -= p.queue[0].size
		p.queue[0] = nil
		p.queue = p.queue[1:]
		dropped++
	}
	// the loop sleeps until the first event is due, or the batch is full
	first, full := len(p.queue) == 1, p.batchFull()
	p.lock.Unlock()
	if first || full {
		notify(p.wake)
	}
}

// batchFull requires lock.
func (p *peer) batchFull() bool {
	return len(p.queue) >= maxBatchEvents || p.queueBytes >= maxBatchBytes
}

func (p *peer) idle() bool {
	p.lock.Lock()
	defer p.lock.Unlock()
	return len(p.queue) == 0 && !p.sending
}

// take returns the next batch, or how long to wait for it. A negative wait
// means there is nothing to wait for.
func (p *peer) take() ([]*entry, time.Duration) {
	closing := p.h.closing()
	p.lock.Lock()
	defer p.lock.Unlock()
	if len(p.queue) == 0 {
		return nil, -1
	}
	if wait := p.h.cfg.batchDelay - time.Since(p.queue[0].at); wait > 0 && !closing && !p.batchFull() {
		return nil, wait
	}
	n, size := 0, 0
	for n < len(p.queue) && n < maxBatchEvents && (n == 0 || size+p.queue[n].size <= maxBatchBytes) {
		size += p.queue[n].size
		n++
	}
	batch := slices.Clone(p.queue[:n])
	clear(p.queue[:n])
	p.queue = p.queue[n:]
	p.queueBytes -= size
	if len(p.queue) == 0 {
		p.queue = nil // release the array
	}
	p.sending = true
	return batch, 0
}

// batchLoop sends one batch at a time, which keeps events in order.
func (p *peer) batchLoop() {
	closing := p.h.ctx.Done()
	for {
		batch, wait := p.take()
		if len(batch) > 0 {
			p.sendBatch(batch)
			p.lock.Lock()
			p.sending = false
			p.lock.Unlock()
			continue
		}
		var due <-chan time.Time
		var timer *time.Timer
		if wait >= 0 {
			timer = time.NewTimer(wait)
			due = timer.C
		}
		select {
		case <-p.wake:
		case <-due:
		case <-closing:
			closing = nil // look at the queue once more, then only wake up for new events
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (p *peer) sendBatch(batch []*entry) {
	delay := minRetryDelay
	for {
		batch = p.refilter(batch)
		if len(batch) == 0 {
			return
		}
		sent, err := p.sendOnce(batch)
		batch = batch[sent:]
		if err == nil {
			return
		}
		if !p.h.cfg.inCluster || !retryable(err) {
			log.Err(batch[0].accid, err, "RTCLIENT_BATCH", len(batch), batch[0].event.GetType())
			return
		}
		time.Sleep(delay)
		delay = min(2*delay, maxRetryDelay)
	}
}

func (p *peer) sendOnce(batch []*entry) (sent int, err error) {
	if p.canBatch() {
		ctx, cancel := context.WithTimeout(context.Background(), batchTimeout)
		defer cancel()
		if err := p.fire(ctx, batch); err != nil {
			return 0, err
		}
		return len(batch), nil
	}
	for i := range batch {
		ctx, cancel := context.WithTimeout(context.Background(), batchTimeout)
		err := p.fire(ctx, batch[i:i+1])
		cancel()
		if err != nil {
			return i, err
		}
	}
	return len(batch), nil
}

// refilter drops the events that turn out to have no listener: some were
// queued before the topics were known.
func (p *peer) refilter(batch []*entry) []*entry {
	if p.h.cfg.dryRun {
		return batch
	}
	kept := batch[:0]
	for _, e := range batch {
		topics, _ := p.match(e.accid, e.topics)
		if len(topics) == 0 {
			continue
		}
		e.topics = topics
		kept = append(kept, e)
	}
	return kept
}

func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	}
	return false
}

func (p *peer) canBatch() bool {
	p.lock.Lock()
	defer p.lock.Unlock()
	return p.batching
}

// fire calls realtime once. Entries must be alone unless realtime understands
// PsMessage.messages.
func (p *peer) fire(ctx context.Context, entries []*entry) error {
	msg := &header.PsMessage{}
	if len(entries) == 1 && !p.canBatch() {
		e := entries[0]
		msg.AccountId, msg.Topics, msg.Event = e.accid, e.topics, e.event
	} else {
		// account_id must stay empty: the entries have several accounts
		msg.Messages = make([]*header.PsEntry, len(entries))
		for i, e := range entries {
			msg.Messages[i] = &header.PsEntry{Event: e.event, Topics: e.topics}
		}
	}
	_, err := p.client.Fire(ctx, msg, grpc.WaitForReady(p.h.cfg.inCluster))
	return err
}
