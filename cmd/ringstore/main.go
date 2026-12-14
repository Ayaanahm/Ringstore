// Command ringstore runs a node of the distributed key-value store, or a
// whole local cluster with a dashboard (ringstore demo).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Ayaanahm/ringstore/internal/cluster"
	"github.com/Ayaanahm/ringstore/internal/storage"
	"github.com/Ayaanahm/ringstore/internal/web"
)

func usage() {
	fmt.Fprint(os.Stderr, `ringstore: a distributed key-value store with consistent hashing and replication

usage:
  ringstore serve -addr 127.0.0.1:7001 -peers 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 [flags]
  ringstore serve -addr 127.0.0.1:7004 -join 127.0.0.1:7001 [flags]
  ringstore demo  [-nodes 5] [-base-port 7001]

Run "ringstore serve -h" for every flag.
`)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "serve":
		serve(os.Args[2:])
	case "demo":
		demo(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		usage()
		os.Exit(2)
	}
}

type nodeFlags struct {
	n, r, w, vnodes int
	data            string
	sync            string
	ae              time.Duration
	timeout         time.Duration
}

func (f *nodeFlags) register(fs *flag.FlagSet) {
	fs.IntVar(&f.n, "n", 3, "replicas per key")
	fs.IntVar(&f.r, "r", 2, "replicas that must answer a read")
	fs.IntVar(&f.w, "w", 2, "replicas that must acknowledge a write")
	fs.IntVar(&f.vnodes, "vnodes", 128, "virtual nodes per node on the ring")
	fs.StringVar(&f.data, "data", "data", "data directory")
	fs.StringVar(&f.sync, "sync", "interval", "when to fsync the log: always, interval or never")
	fs.DurationVar(&f.ae, "anti-entropy", 5*time.Second, "how often to compare Merkle trees with a peer (0 disables)")
	fs.DurationVar(&f.timeout, "timeout", 2*time.Second, "per-request timeout")
}

func (f *nodeFlags) policy() storage.SyncPolicy {
	switch f.sync {
	case "always":
		return storage.SyncAlways
	case "never":
		return storage.SyncNever
	}
	return storage.SyncInterval
}

func openNode(id string, f nodeFlags, members []string, tr cluster.Transport) (*cluster.Node, func(), error) {
	dir := filepath.Join(f.data, strings.ReplaceAll(id, ":", "_"))
	store, err := storage.Open(storage.Options{Dir: filepath.Join(dir, "kv"), Sync: f.policy()})
	if err != nil {
		return nil, nil, err
	}
	hints, err := storage.Open(storage.Options{Dir: filepath.Join(dir, "hints"), Sync: f.policy()})
	if err != nil {
		store.Close()
		return nil, nil, err
	}
	if store.Recovered > 0 || store.Truncated > 0 {
		log.Printf("%s: replayed %d log records, cut %d torn bytes", id, store.Recovered, store.Truncated)
	}
	cfg := cluster.Config{ID: id, N: f.n, R: f.r, W: f.w, VNodes: f.vnodes, Timeout: f.timeout, AEEvery: f.ae}
	node := cluster.NewNode(cfg, store, hints, tr, members)
	return node, func() { node.Stop(); store.Close(); hints.Close() }, nil
}

func serve(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:7001", "host:port to listen on; also the node's id")
	peers := fs.String("peers", "", "comma-separated ids of the initial cluster, this node included")
	join := fs.String("join", "", "id of a running node to join through")
	var nf nodeFlags
	nf.register(fs)
	_ = fs.Parse(args)
	if nf.r+nf.w <= nf.n {
		log.Printf("warning: R + W <= N, so a read may miss the latest write")
	}
	members := []string{*addr}
	if *peers != "" {
		members = strings.Split(*peers, ",")
	}
	if *join != "" {
		members = nil // learned from the seed
	}
	node, closeFn, err := openNode(*addr, nf, members, cluster.NewHTTPTransport())
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{Addr: *addr, Handler: (&cluster.Server{Node: node, Static: web.Handler()}).Handler(), ReadHeaderTimeout: 5 * time.Second}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	node.Start()
	if *join != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := node.Join(ctx, *join); err != nil {
			log.Fatalf("join %s: %v", *join, err)
		}
		cancel()
	}
	r, v := node.Ring()
	log.Printf("ringstore %s up: ring v%d with %d nodes, N=%d R=%d W=%d; dashboard at http://%s/", *addr, v, r.Len(), nf.n, nf.r, nf.w, *addr)
	waitSignal()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	closeFn()
}

func waitSignal() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	<-ch
}

// demo runs a whole cluster in one process with kill/revive/add controls.
func demo(args []string) {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	count := fs.Int("nodes", 5, "nodes to start")
	host := fs.String("host", "127.0.0.1", "host to listen on")
	base := fs.Int("base-port", 7001, "first port")
	var nf nodeFlags
	nf.register(fs)
	fs.Lookup("data").DefValue = "data/demo"
	_ = fs.Set("data", "data/demo")
	_ = fs.Set("anti-entropy", "2s")
	_ = fs.Parse(args)

	d := &demoCluster{host: *host, base: *base, flags: nf, tr: cluster.NewHTTPTransport(), nodes: map[string]*cluster.Node{}, closers: map[string]func(){}}
	var members []string
	for i := 0; i < *count; i++ {
		members = append(members, d.addr(i))
	}
	for i := 0; i < *count; i++ {
		if err := d.start(d.addr(i), members); err != nil {
			log.Fatal(err)
		}
	}
	log.Printf("demo cluster of %d nodes, N=%d R=%d W=%d. Dashboard: http://%s/", *count, nf.n, nf.r, nf.w, d.addr(0))
	waitSignal()
	d.mu.Lock()
	for _, c := range d.closers {
		c()
	}
	d.mu.Unlock()
}

type demoCluster struct {
	mu      sync.Mutex
	host    string
	base    int
	flags   nodeFlags
	tr      cluster.Transport
	nodes   map[string]*cluster.Node
	closers map[string]func()
}

func (d *demoCluster) addr(i int) string { return d.host + ":" + strconv.Itoa(d.base+i) }

func (d *demoCluster) start(id string, members []string) error {
	node, closeFn, err := openNode(id, d.flags, members, d.tr)
	if err != nil {
		return err
	}
	srv := &cluster.Server{Node: node, Static: web.Handler(), Extra: d.routes}
	hs := &http.Server{Addr: id, Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
	ln, err := net.Listen("tcp", id)
	if err != nil {
		closeFn()
		return err
	}
	go func() { _ = hs.Serve(ln) }()
	node.Start()
	d.mu.Lock()
	d.nodes[id] = node
	d.closers[id] = func() { _ = hs.Close(); closeFn() }
	d.mu.Unlock()
	return nil
}

func (d *demoCluster) routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /demo/kill", func(w http.ResponseWriter, r *http.Request) { d.toggle(w, r, true) })
	mux.HandleFunc("POST /demo/revive", func(w http.ResponseWriter, r *http.Request) { d.toggle(w, r, false) })
	mux.HandleFunc("POST /demo/add", func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		next := d.addr(len(d.nodes))
		var seed string
		for id, n := range d.nodes {
			if !n.Paused() {
				seed = id
				break
			}
		}
		d.mu.Unlock()
		if err := d.start(next, nil); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		d.mu.Lock()
		n := d.nodes[next]
		d.mu.Unlock()
		if err := n.Join(r.Context(), seed); err != nil {
			http.Error(w, err.Error(), 502)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"added":%q}`, next)
	})
	mux.HandleFunc("GET /demo", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"demo":true}`)
	})
}

func (d *demoCluster) toggle(w http.ResponseWriter, r *http.Request, kill bool) {
	id := r.URL.Query().Get("node")
	d.mu.Lock()
	n := d.nodes[id]
	d.mu.Unlock()
	if n == nil {
		http.Error(w, "unknown node", 404)
		return
	}
	if kill {
		n.Pause()
	} else {
		n.Resume()
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"node":%q,"up":%v}`, id, !kill)
}
