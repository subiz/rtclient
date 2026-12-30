// Package rtclient publishes realtime events. It keeps, in memory, the topics
// that clients of the realtime service listen to, and drops the events nobody
// listens to before they leave the process.
//
// Importing the package is enough, there is nothing to initialize:
//
//	rtclient.Publish(topics, event)           // batched, sent within about 500 ms
//	err := rtclient.PublishFast(topics, event) // sent right away
//
// The rule behind every decision here: sending an event nobody wants is cheap,
// dropping one somebody wants is a bug. An event is dropped only while the copy
// of the topics is known to be current.
package rtclient

import (
	"context"
	"errors"
	"hash/crc32"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/subiz/header"
	"github.com/subiz/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/protobuf/proto"
)

const (
	// Port is where realtime calls every publisher back.
	Port = 24222

	// number of realtime pods. Accounts are placed by crc32(account) % realtimePods
	realtimePods = 3

	defaultRealtime = "realtime:21821"
)

var (
	errNoEvent   = errors.New("rtclient: event is nil")
	errNoAccount = errors.New("rtclient: event has no account_id")
)

var std *helper

func init() {
	std = newHelper(configFromEnv())
	std.start()
	if std.cfg.inCluster && os.Getenv("RTCLIENT_MANUAL_CLOSE") != "1" {
		go closeOnTerminate(std)
	}
}

// Publish queues an event and returns at once. Queued events are sent together
// every 500 ms, and sent again when realtime is unavailable. The caller may
// modify the event afterwards.
//
// Publish and PublishFast do not keep order between them: use only one of them
// for a type of event.
func Publish(topics []string, event *header.Event) { std.publish(topics, event) }

// PublishFast sends an event right away and waits, at most 2 seconds, until
// realtime has it. It is meant for messages, typing and calls.
func PublishFast(topics []string, event *header.Event) error {
	return std.publishFast(topics, event)
}

// Close sends the queued events, waiting at most 5 seconds, and tells realtime
// that this process is leaving. It runs by itself on SIGTERM. A service that
// handles SIGTERM on its own must set RTCLIENT_MANUAL_CLOSE=1 and call Close at
// the end of its shutdown. Events published after Close are still sent.
func Close() { std.close() }

type config struct {
	realtime   []string // address of every realtime pod
	listen     string   // address the callback server listens on, "" to not sync
	advertise  string   // address realtime calls back, "" to find the pod ip
	shardIndex int
	shardTotal int
	inCluster  bool // wait for realtime and retry when it is unavailable
	dryRun     bool // send everything, only count what would have been dropped

	batchDelay   time.Duration
	syncInterval time.Duration
	syncTimeout  time.Duration
}

func configFromEnv() config {
	total, _ := strconv.Atoi(os.Getenv("SHARD"))
	total = max(total, 1)
	cfg := config{
		realtime:     realtimeAddrs(os.Getenv("REALTIME_SERVICE")),
		shardIndex:   header.GetHostShard(total),
		shardTotal:   total,
		inCluster:    os.Getenv("KUBERNETES_SERVICE_HOST") != "",
		dryRun:       os.Getenv("RTCLIENT_DRY_RUN") == "1",
		batchDelay:   500 * time.Millisecond,
		syncInterval: 3 * time.Second,
		syncTimeout:  time.Second,
	}
	if cfg.inCluster {
		cfg.listen = ":" + strconv.Itoa(Port)
	}
	return cfg
}

// realtimeAddrs returns the address of every realtime pod from the address of
// the service (realtime:21821) or of one pod (realtime-0.realtime:21821).
func realtimeAddrs(service string) []string {
	host, port, err := net.SplitHostPort(service)
	if err != nil || host == "" {
		host, port, _ = net.SplitHostPort(defaultRealtime)
	}
	if first, rest, ok := strings.Cut(host, "."); ok {
		name, _, _ := strings.Cut(rest, ".")
		if ordinal, ok := strings.CutPrefix(first, name+"-"); ok {
			if _, err := strconv.Atoi(ordinal); err == nil {
				host = rest
			}
		}
	}
	name, _, _ := strings.Cut(host, ".")
	addrs := make([]string, realtimePods)
	for i := range addrs {
		addrs[i] = name + "-" + strconv.Itoa(i) + "." + net.JoinHostPort(host, port)
	}
	return addrs
}

type helper struct {
	header.UnimplementedRealtimePublisherServer

	cfg       config
	processID string
	peers     []*peer

	serverLock sync.Mutex
	server     *grpc.Server
	address    string // what realtime calls back, "" while not listening

	ctx    context.Context // ends when closing
	cancel context.CancelFunc
}

func (h *helper) closing() bool { return h.ctx.Err() != nil }

func newHelper(cfg config) *helper {
	h := &helper{cfg: cfg, processID: randomID()}
	h.ctx, h.cancel = context.WithCancel(context.Background())
	for _, addr := range cfg.realtime {
		// passthrough resolves the name on every connect. The dns resolver of
		// grpc waits 30 seconds between lookups, too long when a pod restarts
		// with another ip.
		conn := header.DialGrpc("passthrough:///"+addr, grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 200 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: 2 * time.Second,
		}))
		h.peers = append(h.peers, newPeer(h, addr, header.NewPubsubClient(conn)))
	}
	return h
}

func (h *helper) start() {
	for _, p := range h.peers {
		go p.batchLoop()
		if h.cfg.listen != "" {
			go p.syncLoop()
		}
	}
}

// ownAccount tells whether realtime reports the topics of the account to this
// process. Events of the other accounts cannot be filtered.
func (h *helper) ownAccount(accid string) bool {
	return h.cfg.shardTotal <= 1 || header.GetAccShard(accid, h.cfg.shardTotal) == h.cfg.shardIndex
}

func (h *helper) peerOf(accid string) *peer {
	return h.peers[int(crc32.ChecksumIEEE([]byte(accid)))%len(h.peers)]
}

func (h *helper) publish(topics []string, event *header.Event) {
	if len(topics) == 0 {
		return
	}
	accid, err := accountOf(topics, event)
	if err != nil {
		log.Err("subiz", err, "RTCLIENT_PUBLISH", event.GetType(), topics[0])
		return
	}
	p := h.peerOf(accid)
	kept := p.filter("batch", accid, topics)
	if len(kept) == 0 {
		return
	}
	// the caller may modify both once Publish returns
	event = proto.Clone(event).(*header.Event)
	event.AccountId = accid
	p.enqueue(&entry{accid: accid, topics: append([]string(nil), kept...), event: event})
}

func (h *helper) publishFast(topics []string, event *header.Event) error {
	if len(topics) == 0 {
		return nil
	}
	accid, err := accountOf(topics, event)
	if err != nil {
		return err
	}
	p := h.peerOf(accid)
	kept := p.filter("fast", accid, topics)
	if len(kept) == 0 {
		return nil
	}
	if event.GetAccountId() != accid {
		event = proto.Clone(event).(*header.Event)
		event.AccountId = accid
	}
	ctx, cancel := context.WithTimeout(context.Background(), fastTimeout)
	defer cancel()
	if err := p.fire(ctx, []*entry{{accid: accid, topics: kept, event: event}}); err != nil {
		return err
	}
	return nil
}

// accountOf returns the account of an event. Some events only carry it in
// their topics: <name>.account.<account_id>[.<type>.<id>]
func accountOf(topics []string, event *header.Event) (string, error) {
	if event == nil {
		return "", errNoEvent
	}
	if accid := event.GetAccountId(); accid != "" {
		return accid, nil
	}
	if parts := strings.SplitN(topics[0], ".", 4); len(parts) >= 3 && parts[2] != "" {
		return parts[2], nil
	}
	return "", errNoAccount
}

// listen starts the server that realtime calls back, and returns its address.
// It is tried again on every sync until it works.
func (h *helper) listen() (string, error) {
	h.serverLock.Lock()
	defer h.serverLock.Unlock()
	if h.address != "" {
		return h.address, nil
	}
	address := h.cfg.advertise
	if address == "" {
		ip, err := podIP()
		if err != nil {
			return "", err
		}
		address = net.JoinHostPort(ip, strconv.Itoa(Port))
	}
	lis, err := net.Listen("tcp", h.cfg.listen)
	if err != nil {
		return "", err
	}
	h.server = grpc.NewServer(
		grpc.ChainUnaryInterceptor(header.RecoverInterceptor),
		grpc.MaxRecvMsgSize(50*1024*1024),
	)
	header.RegisterRealtimePublisherServer(h.server, h)
	go h.server.Serve(lis)
	h.address = address
	return address, nil
}

func podIP() (string, error) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "", err
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && ipnet.IP.IsGlobalUnicast() {
			return ipnet.IP.String(), nil
		}
	}
	return "", errors.New("rtclient: pod has no ip")
}

func (h *helper) close() {
	h.cancel()
	deadline := time.After(closeTimeout)
	for _, p := range h.peers {
		if h.cfg.listen != "" {
			select {
			case <-p.left:
			case <-deadline:
				return
			}
		}
		for !p.idle() {
			select {
			case <-time.After(5 * time.Millisecond):
			case <-deadline:
				return
			}
		}
	}
}

// closeOnTerminate sends what is queued, then lets SIGTERM do what it would
// have done without this package.
func closeOnTerminate(h *helper) {
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGTERM)
	<-c
	h.close()
	signal.Stop(c)
	if process, err := os.FindProcess(os.Getpid()); err == nil {
		process.Signal(syscall.SIGTERM)
	}
}
