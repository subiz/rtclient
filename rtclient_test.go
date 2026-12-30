package rtclient

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/subiz/header"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// fakeRealtime is one realtime pod. It keeps one publisher.
type fakeRealtime struct {
	header.UnimplementedPubsubServer
	t    *testing.T
	addr string
	srv  *grpc.Server

	lock     sync.Mutex
	old      bool // a version without SyncInterest and messages
	bootID   string
	version  int64
	topics   []string
	last     *header.RealtimeSubSyncRequest
	syncs    int
	fulls    int
	left     bool
	calls    []*header.PsMessage
	fireErr  error
	onSync   func() // runs after the answer is computed, before it is sent
	received chan string
}

func startRealtime(t *testing.T, addr string) *fakeRealtime {
	t.Helper()
	f := &fakeRealtime{t: t, bootID: randomID(), version: 1, received: make(chan string, 100_000)}
	f.listen(addr)
	t.Cleanup(func() { f.srv.Stop() })
	return f
}

func (f *fakeRealtime) listen(addr string) {
	var lis net.Listener
	var err error
	for range 50 {
		if lis, err = net.Listen("tcp", addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		f.t.Fatal(err)
	}
	f.addr = lis.Addr().String()
	f.srv = grpc.NewServer()
	header.RegisterPubsubServer(f.srv, f)
	go f.srv.Serve(lis)
}

func (f *fakeRealtime) Fire(ctx context.Context, m *header.PsMessage) (*header.Empty, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if f.fireErr != nil {
		return nil, f.fireErr
	}
	f.calls = append(f.calls, m)
	if len(m.Topics) > 0 {
		f.received <- m.Event.Id
	}
	if !f.old {
		for _, e := range m.Messages {
			f.received <- e.Event.Id
		}
	}
	return &header.Empty{}, nil
}

func (f *fakeRealtime) IsSubscribed(ctx context.Context, m *header.PsMessage) (*header.Id, error) {
	return &header.Id{}, nil
}

func (f *fakeRealtime) SyncInterest(ctx context.Context, r *header.RealtimeSubSyncRequest) (*header.RealtimeInterest, error) {
	f.lock.Lock()
	if f.old {
		f.lock.Unlock()
		return nil, status.Error(codes.Unimplemented, "old")
	}
	f.syncs++
	f.last = r
	f.left = f.left || r.Leaving
	out := &header.RealtimeInterest{ProcessId: r.ProcessId, BootId: f.bootID, FromVersion: f.version, Version: f.version}
	if r.BootId != f.bootID || r.Version != f.version {
		f.fulls++
		out.Full, out.Add = true, slices.Clone(f.topics)
	}
	onSync := f.onSync
	f.onSync = nil
	f.lock.Unlock()
	if onSync != nil {
		onSync()
	}
	return out, nil
}

// add gives a topic its first listener, like /subs: it returns once the
// publisher has confirmed.
func (f *fakeRealtime) add(topic string) error {
	f.lock.Lock()
	from := f.version
	f.version++
	f.topics = append(f.topics, topic)
	in := &header.RealtimeInterest{ProcessId: f.last.GetProcessId(), BootId: f.bootID, FromVersion: from, Version: f.version, Add: []string{topic}}
	addr := f.last.GetAddress()
	f.lock.Unlock()
	return call(f.t, addr, in)
}

func call(t *testing.T, addr string, in *header.RealtimeInterest) error {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = header.NewRealtimePublisherClient(conn).Subscribe(ctx, in)
	return err
}

func (f *fakeRealtime) do(fn func()) {
	f.lock.Lock()
	defer f.lock.Unlock()
	fn()
}

func (f *fakeRealtime) expect(ids ...string) {
	f.t.Helper()
	for _, id := range ids {
		select {
		case got := <-f.received:
			if got != id {
				f.t.Fatalf("got event %q, want %q", got, id)
			}
		case <-time.After(5 * time.Second):
			f.t.Fatalf("event %q did not arrive", id)
		}
	}
}

func (f *fakeRealtime) expectNothing() {
	f.t.Helper()
	select {
	case got := <-f.received:
		f.t.Fatalf("unexpected event %q", got)
	case <-time.After(150 * time.Millisecond):
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	return lis.Addr().String()
}

func startClient(t *testing.T, change func(*config), pods ...*fakeRealtime) *helper {
	t.Helper()
	listen := freeAddr(t)
	cfg := config{
		listen: listen, advertise: listen, shardTotal: 1, inCluster: true,
		batchDelay: 50 * time.Millisecond, syncInterval: 100 * time.Millisecond, syncTimeout: time.Second,
	}
	for _, pod := range pods {
		cfg.realtime = append(cfg.realtime, pod.addr)
	}
	if change != nil {
		change(&cfg)
	}
	h := newHelper(cfg)
	h.start()
	t.Cleanup(func() {
		h.close()
		h.serverLock.Lock()
		defer h.serverLock.Unlock()
		if h.server != nil {
			h.server.Stop()
		}
	})
	return h
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 500 {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timeout: ", what)
}

func isSynced(p *peer) bool {
	p.lock.Lock()
	defer p.lock.Unlock()
	return p.synced
}

func waitSynced(t *testing.T, h *helper) {
	t.Helper()
	eventually(t, "sync", func() bool {
		for _, p := range h.peers {
			if !isSynced(p) {
				return false
			}
		}
		return true
	})
}

func userTopic(id string) string { return "user_info_updated.account.acc123.user." + id }

func ev(id string) *header.Event {
	return &header.Event{Id: id, AccountId: "acc123", Type: "user_info_updated"}
}

func TestFilter(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	rt.topics = []string{userTopic("us135")}
	h := startClient(t, nil, rt)
	waitSynced(t, h)

	h.publish([]string{userTopic("us999")}, ev("skip"))
	h.publish([]string{userTopic("us999"), userTopic("us135")}, ev("batch"))
	rt.expect("batch")
	if err := h.publishFast([]string{userTopic("us999")}, ev("skipfast")); err != nil {
		t.Fatal(err)
	}
	if err := h.publishFast([]string{userTopic("us135")}, ev("fast")); err != nil {
		t.Fatal(err)
	}
	rt.expect("fast")
	rt.expectNothing()

	rt.do(func() {
		for _, c := range rt.calls {
			if c.AccountId != "" {
				t.Error("account_id must be empty with messages")
			}
			if got := c.Messages[0].Topics; !slices.Equal(got, []string{userTopic("us135")}) {
				t.Errorf("topics without listener were sent: %v", got)
			}
		}
		if rt.last.AccountId != "" {
			t.Error("sync must not carry account_id")
		}
	})
}

func TestSubscribeTakesEffectOnceConfirmed(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	h := startClient(t, func(c *config) { c.syncInterval = time.Hour }, rt)
	waitSynced(t, h)
	for i := range 20 {
		id := fmt.Sprint("us", i)
		if err := rt.add(userTopic(id)); err != nil {
			t.Fatal(err)
		}
		if err := h.publishFast([]string{userTopic(id)}, ev(id)); err != nil {
			t.Fatal(err)
		}
		rt.expect(id)
	}
	rt.do(func() {
		if rt.fulls != 1 {
			t.Errorf("full list was sent %d times, want 1", rt.fulls)
		}
	})
}

// The answer of a sync is older than a change confirmed while it was on its way.
func TestSubscribeDuringFirstSync(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	rt.onSync = func() {
		if err := rt.add(userTopic("late")); err != nil {
			t.Error(err)
		}
	}
	h := startClient(t, func(c *config) { c.syncInterval = time.Hour }, rt)
	waitSynced(t, h)
	h.publishFast([]string{userTopic("other")}, ev("other"))
	h.publishFast([]string{userTopic("late")}, ev("late"))
	rt.expect("late")
	rt.expectNothing()
}

func TestMissedChange(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	h := startClient(t, func(c *config) { c.syncInterval = time.Hour }, rt)
	waitSynced(t, h)
	// this change never reaches the publisher
	rt.do(func() { rt.version++; rt.topics = append(rt.topics, userTopic("missed")) })
	if err := rt.add(userTopic("next")); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"missed", "next"} {
		h.publishFast([]string{userTopic(id)}, ev(id))
		rt.expect(id)
	}
	waitSynced(t, h)
	for _, id := range []string{"missed", "next"} {
		h.publishFast([]string{userTopic(id)}, ev(id))
		rt.expect(id)
	}
	h.publishFast([]string{userTopic("nobody")}, ev("nobody"))
	rt.expectNothing()
}

func TestApplyChanges(t *testing.T) {
	h := newHelper(config{realtime: []string{"127.0.0.1:1"}, shardTotal: 1})
	p := h.peers[0]
	p.apply(&header.RealtimeInterest{Full: true, BootId: "b", Version: 5, Add: []string{"x", "y"}})
	p.synced = true
	send := func(in *header.RealtimeInterest) {
		in.ProcessId, in.BootId = h.processID, "b"
		if _, err := h.Subscribe(context.Background(), in); err != nil {
			t.Fatal(err)
		}
	}
	has := func(topic string) bool { _, has := p.topics[topic]; return has }

	send(&header.RealtimeInterest{FromVersion: 5, Version: 6, Add: []string{"z"}, Remove: []string{"x"}})
	if !p.synced || p.version != 6 || has("x") || !has("y") || !has("z") {
		t.Fatal("change not applied", p.version, p.topics)
	}
	send(&header.RealtimeInterest{FromVersion: 5, Version: 6, Remove: []string{"y"}})
	if !p.synced || !has("y") {
		t.Fatal("a repeated change must be ignored")
	}
	send(&header.RealtimeInterest{FromVersion: 9, Version: 10, Add: []string{"w"}})
	if p.synced {
		t.Fatal("must stop dropping events after a missed change")
	}
}

func TestOtherProcess(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	h := startClient(t, nil, rt)
	waitSynced(t, h)
	err := call(t, h.cfg.advertise, &header.RealtimeInterest{ProcessId: "someone else", BootId: rt.bootID, Version: 9})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatal("want an error, got", err)
	}
	if !isSynced(h.peers[0]) {
		t.Fatal("a message for another process must have no effect")
	}
}

func TestPublisherRestart(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	rt.topics, rt.version = []string{userTopic("us1")}, 40
	first := startClient(t, nil, rt)
	waitSynced(t, first)
	first.close()
	rt.do(func() {
		if !rt.left {
			t.Error("realtime was not told that the process is leaving")
		}
	})

	second := startClient(t, nil, rt)
	second.publish([]string{userTopic("us1")}, ev("early")) // before it knows any topic
	rt.expect("early")
	waitSynced(t, second)
	second.publish([]string{userTopic("us2")}, ev("nobody"))
	second.publish([]string{userTopic("us1")}, ev("later"))
	rt.expect("later")
	rt.expectNothing()
}

func TestRealtimeRestart(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	h := startClient(t, nil, rt)
	waitSynced(t, h)

	rt.srv.Stop()
	eventually(t, "notice that realtime is down", func() bool { return !isSynced(h.peers[0]) })
	h.publish([]string{userTopic("us1")}, ev("down1"))
	h.publish([]string{userTopic("us1")}, ev("down2"))
	h.publish([]string{userTopic("nobody")}, ev("nobody"))
	time.Sleep(200 * time.Millisecond) // several failing attempts

	rt.do(func() { rt.bootID, rt.version, rt.topics = randomID(), 1, []string{userTopic("us1")} })
	rt.listen(rt.addr)
	waitSynced(t, h)
	h.publish([]string{userTopic("us1")}, ev("up"))
	got := []string{}
	for len(got) == 0 || got[len(got)-1] != "up" {
		select {
		case id := <-rt.received:
			got = append(got, id)
		case <-time.After(5 * time.Second):
			t.Fatal("events were lost: ", got)
		}
	}
	// "nobody" may be sent before the topics are known again
	got = slices.DeleteFunc(got, func(id string) bool { return id == "nobody" })
	if !slices.Equal(got, []string{"down1", "down2", "up"}) {
		t.Fatal("got", got)
	}
}

// realtime restarts so fast that no heartbeat fails
func TestSubscribeFromNewBoot(t *testing.T) {
	pods := []*fakeRealtime{startRealtime(t, "127.0.0.1:0"), startRealtime(t, "127.0.0.1:0")}
	h := startClient(t, func(c *config) { c.syncInterval = time.Hour }, pods...)
	waitSynced(t, h)
	rt := pods[slices.Index(h.peers, h.peerOf("acc123"))]
	rt.do(func() { rt.bootID, rt.version, rt.topics = randomID(), 1, nil })
	if err := rt.add(userTopic("us1")); err != nil {
		t.Fatal(err)
	}
	h.publishFast([]string{userTopic("us1")}, ev("a"))
	waitSynced(t, h)
	h.publishFast([]string{userTopic("us1")}, ev("b"))
	h.publishFast([]string{userTopic("us2")}, ev("nobody"))
	rt.expect("a", "b")
	rt.expectNothing()
}

func TestOldRealtime(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	rt.old = true
	h := startClient(t, nil, rt)
	h.publish([]string{userTopic("us1")}, ev("a"))
	h.publish([]string{userTopic("us2")}, ev("b"))
	rt.expect("a", "b")
	if err := h.publishFast([]string{userTopic("us3")}, ev("c")); err != nil {
		t.Fatal(err)
	}
	rt.expect("c")

	// upgraded, then rolled back
	rt.do(func() { rt.old = false; rt.topics = []string{userTopic("us1")} })
	waitSynced(t, h)
	rt.do(func() { rt.old = true })
	eventually(t, "notice the rollback", func() bool { return !isSynced(h.peers[0]) })
	h.publish([]string{userTopic("us1")}, ev("d"))
	h.publish([]string{userTopic("us2")}, ev("e"))
	rt.expect("d", "e")
	rt.do(func() {
		if last := rt.calls[len(rt.calls)-1]; last.AccountId != "acc123" || len(last.Messages) != 0 {
			t.Error("an old realtime needs one event per call, with account_id")
		}
	})
}

func TestBatchOrderAndSize(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	rt.topics = []string{userTopic("us1")}
	h := startClient(t, nil, rt)
	waitSynced(t, h)
	want := []string{}
	for i := range 2500 {
		want = append(want, fmt.Sprint(i))
		h.publish([]string{userTopic("us1")}, ev(fmt.Sprint(i)))
	}
	rt.expect(want...)
	rt.do(func() {
		if len(rt.calls) > 10 {
			t.Errorf("2500 events took %d calls", len(rt.calls))
		}
		for _, c := range rt.calls {
			if len(c.Messages) > maxBatchEvents {
				t.Errorf("a batch has %d events", len(c.Messages))
			}
		}
	})
}

func TestPublishCopiesTheEvent(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	rt.topics = []string{userTopic("us1")}
	h := startClient(t, nil, rt)
	waitSynced(t, h)
	event, topics := ev("before"), []string{userTopic("us1")}
	h.publish(topics, event)
	event.Id, topics[0] = "after", "changed"
	rt.expect("before")
}

func TestBadEventDoesNotBlockTheQueue(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	rt.topics = []string{userTopic("us1")}
	rt.fireErr = status.Error(codes.InvalidArgument, "bad")
	h := startClient(t, nil, rt)
	waitSynced(t, h)
	h.publish([]string{userTopic("us1")}, ev("bad"))
	eventually(t, "drop", h.peers[0].idle)
	rt.do(func() { rt.fireErr = nil })
	h.publish([]string{userTopic("us1")}, ev("good"))
	rt.expect("good")
}

func TestQueueLimit(t *testing.T) {
	h := newHelper(config{realtime: []string{"127.0.0.1:1"}, shardTotal: 1, inCluster: true, batchDelay: time.Hour})
	for i := range maxQueueEvents + 10 {
		h.publish([]string{userTopic("us1")}, ev(fmt.Sprint(i)))
	}
	p := h.peers[0]
	if len(p.queue) != maxQueueEvents || p.queue[0].event.Id != "10" {
		t.Fatal("must drop the oldest events", len(p.queue), p.queue[0].event.Id)
	}
	size := 0
	for _, e := range p.queue {
		size += e.size
	}
	if size != p.queueBytes {
		t.Fatal("queueBytes is wrong", size, p.queueBytes)
	}
}

func TestOtherShardIsNotFiltered(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	mine := header.GetAccShard("acc123", 8)
	h := startClient(t, func(c *config) { c.shardTotal, c.shardIndex = 8, (mine+1)%8 }, rt)
	waitSynced(t, h)
	h.publishFast([]string{userTopic("us1")}, ev("a"))
	rt.expect("a")
}

func TestCloseSendsTheQueue(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	rt.topics = []string{userTopic("us1")}
	h := startClient(t, func(c *config) { c.batchDelay = time.Hour }, rt)
	waitSynced(t, h)
	h.publish([]string{userTopic("us1")}, ev("queued"))
	h.close()
	if len(rt.received) != 1 {
		t.Fatal("close returned before the queue was sent")
	}
	rt.expect("queued")
	h.publish([]string{userTopic("us9")}, ev("after")) // topics are not reported anymore
	rt.expect("after")
	h.close()
}

func TestDryRunSendsEverything(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	h := startClient(t, func(c *config) { c.dryRun = true }, rt)
	waitSynced(t, h)
	h.publish([]string{userTopic("us1")}, ev("a"))
	rt.expect("a")
	h.publishFast([]string{userTopic("us1")}, ev("b"))
	rt.expect("b")
}

func TestAccountOf(t *testing.T) {
	if _, err := accountOf([]string{"a.account.acc1"}, nil); err != errNoEvent {
		t.Error(err)
	}
	if _, err := accountOf([]string{"login"}, &header.Event{}); err != errNoAccount {
		t.Error(err)
	}
	if accid, _ := accountOf([]string{"a.account.acc1.user.u1"}, &header.Event{}); accid != "acc1" {
		t.Error(accid)
	}
	if accid, _ := accountOf([]string{"a.account.acc1"}, &header.Event{AccountId: "acc2"}); accid != "acc2" {
		t.Error(accid)
	}
}

func TestRealtimeAddrs(t *testing.T) {
	for in, want := range map[string]string{
		"":                                      "realtime-1.realtime:21821",
		"realtime:21821":                        "realtime-1.realtime:21821",
		"realtime-0.realtime:21821":             "realtime-1.realtime:21821",
		"realtime.default.svc.cluster.local:99": "realtime-1.realtime.default.svc.cluster.local:99",
		"realtime-2.realtime.default.svc.cluster.local:99": "realtime-1.realtime.default.svc.cluster.local:99",
	} {
		if got := realtimeAddrs(in); len(got) != realtimePods || got[1] != want {
			t.Errorf("%q: got %v, want %q", in, got, want)
		}
	}
}

func TestConcurrentUse(t *testing.T) {
	rt := startRealtime(t, "127.0.0.1:0")
	h := startClient(t, func(c *config) { c.syncInterval = 5 * time.Millisecond }, rt)
	waitSynced(t, h)
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 100 {
				h.publish([]string{userTopic(fmt.Sprint(i))}, ev("x"))
				if w == 0 {
					h.publishFast([]string{userTopic(fmt.Sprint(i))}, ev("x"))
				}
			}
		})
	}
	wg.Go(func() {
		for i := range 50 {
			if err := rt.add(userTopic(fmt.Sprint(i))); err != nil {
				t.Error(err)
			}
		}
	})
	wg.Wait()
	eventually(t, "flush", h.peers[0].idle)
}

// SIGTERM must send the queue and still end the process, and an import outside
// Kubernetes must not touch signals.
func TestTerminate(t *testing.T) {
	if addr := os.Getenv("RTCLIENT_TEST_TERMINATE"); addr != "" {
		h := newHelper(config{realtime: []string{addr}, shardTotal: 1, inCluster: true, batchDelay: time.Hour})
		h.start()
		h.publish([]string{userTopic("us1")}, ev("queued"))
		go closeOnTerminate(h)
		time.Sleep(200 * time.Millisecond)
		syscall.Kill(os.Getpid(), syscall.SIGTERM)
		time.Sleep(10 * time.Second)
		os.Exit(0)
	}
	rt := startRealtime(t, "127.0.0.1:0")
	cmd := exec.Command(os.Args[0], "-test.run=^TestTerminate$")
	cmd.Env = append(os.Environ(), "RTCLIENT_TEST_TERMINATE="+rt.addr)
	err := cmd.Run()
	if err == nil || !strings.Contains(err.Error(), "terminated") {
		t.Fatal("the process must die from SIGTERM, got", err)
	}
	rt.expect("queued")
}

// Without this, an event confirmed as wanted is dropped until the next sync.
func TestFullListOlderThanAChange(t *testing.T) {
	h := newHelper(config{realtime: []string{"127.0.0.1:1"}, shardTotal: 1})
	p := h.peers[0]
	if _, err := h.Subscribe(context.Background(), &header.RealtimeInterest{
		ProcessId: h.processID, BootId: "b", FromVersion: 1, Version: 2, Add: []string{"late"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := p.applySync(&header.RealtimeInterest{BootId: "b", Full: true, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if _, has := p.topics["late"]; !p.synced || !has || p.version != 2 {
		t.Fatal("the change was lost", p.synced, p.version, p.topics)
	}
	// a list without version cannot be trusted
	p.invalidate()
	if err := p.applySync(&header.RealtimeInterest{BootId: "b", Full: true}); err == nil || p.synced {
		t.Fatal("version 0 must be refused")
	}
}

// The package as a service imports it.
func TestInitInCluster(t *testing.T) {
	if os.Getenv("RTCLIENT_TEST_INIT") != "" {
		eventually(t, "listen", func() bool {
			conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", Port))
			if err == nil {
				conn.Close()
			}
			return err == nil
		})
		address, err := std.listen()
		if err != nil || std.cfg.shardTotal != 8 || !strings.HasSuffix(address, fmt.Sprint(":", Port)) {
			t.Fatal(std.cfg, address, err)
		}
		return
	}
	if std.cfg.listen != "" {
		t.Skip("running inside a cluster")
	}
	if lis, err := net.Listen("tcp", fmt.Sprintf(":%d", Port)); err != nil {
		t.Skip("port is taken")
	} else {
		lis.Close()
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestInitInCluster$")
	cmd.Env = append(os.Environ(), "RTCLIENT_TEST_INIT=1", "KUBERNETES_SERVICE_HOST=x", "SHARD=8", "REALTIME_SERVICE=realtime:21821")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}
