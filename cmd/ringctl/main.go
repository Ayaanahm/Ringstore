// Command ringctl is a small client for a ringstore cluster.
//
//	ringctl [-node host:port] put KEY VALUE
//	ringctl get KEY
//	ringctl del KEY
//	ringctl locate KEY
//	ringctl status
//	ringctl ring
//	ringctl sync
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"
)

var node = flag.String("node", envOr("RINGSTORE_NODE", "127.0.0.1:7001"), "any node of the cluster (host:port)")

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: ringctl [-node host:port] put|get|del|locate KEY [VALUE] | status | ring | sync")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}
	var err error
	switch cmd := args[0]; {
	case cmd == "put" && len(args) == 3:
		err = kv("PUT", args[1], args[2])
	case cmd == "get" && len(args) == 2:
		err = kv("GET", args[1], "")
	case (cmd == "del" || cmd == "delete") && len(args) == 2:
		err = kv("DELETE", args[1], "")
	case cmd == "locate" && len(args) == 2:
		err = show("GET", "/locate/"+url.PathEscape(args[1]))
	case cmd == "status":
		err = status()
	case cmd == "ring":
		err = ringShares()
	case cmd == "sync":
		err = show("POST", "/admin/sync")
	default:
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "ringctl:", err)
		os.Exit(1)
	}
}

var client = &http.Client{Timeout: 10 * time.Second}

func call(method, path, body string) (int, []byte, error) {
	req, err := http.NewRequest(method, "http://"+*node+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	return res.StatusCode, data, err
}

func kv(method, key, value string) error {
	code, data, err := call(method, "/kv/"+url.PathEscape(key), value)
	if err != nil {
		return err
	}
	var out struct {
		Value    string   `json:"value"`
		Replicas []string `json:"replicas"`
		Acks     int      `json:"acks"`
		Repaired int      `json:"read_repairs"`
		Error    string   `json:"error"`
	}
	json.Unmarshal(data, &out)
	switch {
	case code == 404:
		return fmt.Errorf("%s: not found", key)
	case code != 200:
		return fmt.Errorf("%d %s", code, out.Error)
	}
	switch method {
	case "GET":
		fmt.Println(out.Value)
		if out.Repaired > 0 {
			fmt.Fprintf(os.Stderr, "(repaired %d stale replica(s))\n", out.Repaired)
		}
	case "PUT":
		fmt.Printf("OK  acks=%d  replicas=%s\n", out.Acks, strings.Join(out.Replicas, ","))
	case "DELETE":
		fmt.Printf("deleted  acks=%d\n", out.Acks)
	}
	return nil
}

func show(method, path string) error {
	code, data, err := call(method, path, "")
	if err != nil {
		return err
	}
	if code != 200 {
		return fmt.Errorf("%d %s", code, strings.TrimSpace(string(data)))
	}
	var v any
	json.Unmarshal(data, &v)
	b, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(b))
	return nil
}

func status() error {
	code, data, err := call("GET", "/cluster", "")
	if err != nil {
		return err
	}
	if code != 200 {
		return fmt.Errorf("%d %s", code, data)
	}
	var out struct {
		Nodes []struct {
			ID        string  `json:"id"`
			Up        bool    `json:"up"`
			Keys      int     `json:"keys"`
			Hints     int     `json:"hints"`
			Ownership float64 `json:"ownership"`
			Ring      uint64  `json:"ring_version"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE\tSTATE\tKEYS\tHINTS\tRING SHARE\tRING VERSION")
	for _, n := range out.Nodes {
		state := "up"
		if !n.Up {
			state = "DOWN"
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%.1f%%\tv%d\n", n.ID, state, n.Keys, n.Hints, n.Ownership*100, n.Ring)
	}
	return tw.Flush()
}

func ringShares() error {
	code, data, err := call("GET", "/ring", "")
	if err != nil {
		return err
	}
	if code != 200 {
		return fmt.Errorf("%d %s", code, data)
	}
	var out struct {
		Version   uint64             `json:"version"`
		VNodes    int                `json:"vnodes"`
		Ownership map[string]float64 `json:"ownership"`
	}
	json.Unmarshal(data, &out)
	fmt.Printf("ring v%d, %d virtual nodes per node\n", out.Version, out.VNodes)
	ids := make([]string, 0, len(out.Ownership))
	for id := range out.Ownership {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		share := out.Ownership[id]
		fmt.Printf("  %-22s %5.1f%%  %s\n", id, share*100, strings.Repeat("█", int(share*100+0.5)))
	}
	return nil
}
