package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"auscultix-idx/pkg/appendlog"
	"auscultix-idx/pkg/connector"
	"auscultix-idx/pkg/dsl"
	"auscultix-idx/pkg/store"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: auscultix-idx <sql|serve|put|get|del|query|compact|append|verify|stats|bench> [flags]")
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]

	switch sub {
	case "sql":
		fs := flag.NewFlagSet("sql", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		mode := fs.String("mode", "mutable", "mutable | append")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			fatalIf(fmt.Errorf("SQL query required"))
		}
		var tgt dsl.Target
		if *mode == "append" {
			lg, err := appendlog.Open(*dbDir, appendlog.Options{})
			fatalIf(err)
			defer lg.Close()
			tgt = dsl.AppendTarget{L: lg}
		} else {
			st, err := store.Open(*dbDir, store.Options{})
			fatalIf(err)
			defer st.Close()
			tgt = dsl.MutableTarget{S: st}
		}
		res, err := dsl.Exec(tgt, fs.Arg(0))
		fatalIf(err)
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)

	case "put":
		fs := flag.NewFlagSet("put", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		key := fs.String("key", "", "optional document key")
		file := fs.String("file", "", "read unstructured payload from file")
		_ = fs.Parse(args)
		var payload []byte
		if *file != "" {
			b, err := os.ReadFile(*file)
			fatalIf(err)
			payload = b
		} else if fs.NArg() > 0 {
			payload = []byte(fs.Arg(0))
		}
		st, err := store.Open(*dbDir, store.Options{})
		fatalIf(err)
		defer st.Close()
		id, err := st.Put(*key, payload, nil)
		fatalIf(err)
		fatalIf(st.Flush())
		fmt.Printf("docId=%d\n", id)

	case "query":
		fs := flag.NewFlagSet("query", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		limit := fs.Int("limit", 20, "max hits")
		withPayload := fs.Bool("payload", false, "include decompressed payload")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			fatalIf(fmt.Errorf("query string required"))
		}
		st, err := store.Open(*dbDir, store.Options{})
		fatalIf(err)
		defer st.Close()
		t0 := time.Now()
		hits, err := st.Search(fs.Arg(0), *limit, *withPayload)
		fatalIf(err)
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(map[string]any{
			"tookMs": float64(time.Since(t0).Microseconds()) / 1000.0,
			"count":  len(hits),
			"hits":   hits,
		})

	case "get":
		fs := flag.NewFlagSet("get", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		_ = fs.Parse(args)
		id, err := strconv.ParseUint(fs.Arg(0), 10, 64)
		fatalIf(err)
		st, err := store.Open(*dbDir, store.Options{})
		fatalIf(err)
		defer st.Close()
		doc, ok, err := st.Get(id)
		fatalIf(err)
		if !ok {
			os.Exit(1)
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(doc)

	case "del":
		fs := flag.NewFlagSet("del", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "mutable index directory")
		key := fs.String("key", "", "delete by key")
		_ = fs.Parse(args)
		st, err := store.Open(*dbDir, store.Options{})
		fatalIf(err)
		defer st.Close()
		if *key != "" {
			fatalIf(st.DeleteByKey(*key))
		} else if fs.NArg() > 0 {
			id, err := strconv.ParseUint(fs.Arg(0), 10, 64)
			fatalIf(err)
			fatalIf(st.Delete(id))
		}
		fmt.Println("deleted")

	case "append":
		fs := flag.NewFlagSet("append", flag.ExitOnError)
		dbDir := fs.String("db", "idx_append", "append-only log directory")
		key := fs.String("key", "", "optional record key")
		_ = fs.Parse(args)
		lg, err := appendlog.Open(*dbDir, appendlog.Options{})
		fatalIf(err)
		defer lg.Close()
		seq, err := lg.Append(*key, []byte(fs.Arg(0)), nil)
		fatalIf(err)
		fatalIf(lg.Seal())
		fmt.Printf("seqId=%d\n", seq)

	case "verify":
		fs := flag.NewFlagSet("verify", flag.ExitOnError)
		dbDir := fs.String("db", "idx_append", "append-only log directory")
		_ = fs.Parse(args)
		lg, err := appendlog.Open(*dbDir, appendlog.Options{})
		fatalIf(err)
		defer lg.Close()
		ok, err := lg.VerifyIntegrity()
		fatalIf(err)
		fmt.Printf("verified=%v\n", ok)

	case "compact":
		fs := flag.NewFlagSet("compact", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		_ = fs.Parse(args)
		st, err := store.Open(*dbDir, store.Options{})
		fatalIf(err)
		defer st.Close()
		fatalIf(st.Compact())
		fmt.Println("compacted")

	case "stats":
		fs := flag.NewFlagSet("stats", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		_ = fs.Parse(args)
		st, err := store.Open(*dbDir, store.Options{})
		fatalIf(err)
		defer st.Close()
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(st.Stats())

	case "bench":
		fs := flag.NewFlagSet("bench", flag.ExitOnError)
		nDocs := fs.Int("n", 50000, "number of unstructured/JSON documents to index")
		_ = fs.Parse(args)
		runBench(*nDocs)

	case "serve":
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		dbDir := fs.String("db", "idx_catalog", "catalog directory")
		addr := fs.String("addr", "127.0.0.1:8484", "HTTP listen address")
		rpcAddr := fs.String("rpc-addr", "127.0.0.1:8485", "Framed socket RPC listen address")
		authToken := fs.String("auth-token", "", "optional shared auth token")
		tlsCert := fs.String("tls-cert", "", "optional TLS certificate PEM path")
		tlsKey := fs.String("tls-key", "", "optional TLS private key PEM path")
		maxConns := fs.Int("max-conns", 64, "max concurrent pooled connections")
		sessionTTL := fs.Duration("session-ttl", 30*time.Minute, "session TTL")
		stdio := fs.Bool("stdio", false, "answer RPC frames on standard input/output (no network); ends when input closes")
		monitor := fs.Duration("monitor", 10*time.Second, "sample CPU and memory into the sys_ tables this often (0: off)")
		_ = fs.Parse(args)

		if *stdio {
			connMgr, err := connector.Open(*dbDir, connector.Options{MaxOpenConns: 4, SessionTTL: *sessionTTL})
			if err != nil {
				fmt.Fprintln(os.Stderr, "open:", err)
				os.Exit(1)
			}
			startMonitor(connMgr, *monitor)
			fmt.Fprintf(os.Stderr, "auscultix-idx serving on standard input/output (catalog=%s)\n", *dbDir)
			serr := connMgr.ServeStdio(os.Stdin, os.Stdout)
			if cerr := connMgr.Close(); serr == nil {
				serr = cerr
			}
			if serr != nil {
				fmt.Fprintln(os.Stderr, "stdio:", serr)
				os.Exit(1)
			}
			return
		}

		connMgr, err := connector.Open(*dbDir, connector.Options{
			MaxOpenConns: *maxConns,
			SessionTTL:   *sessionTTL,
			AuthToken:    *authToken,
			TLSCertFile:  *tlsCert,
			TLSKeyFile:   *tlsKey,
		})
		fatalIf(err)
		startMonitor(connMgr, *monitor)

		if *rpcAddr != "" {
			go func() {
				fmt.Printf("auscultix-idx RPC socket listening on %s\n", *rpcAddr)
				if err := connMgr.ListenAndServeRPC("tcp", *rpcAddr); err != nil {
					fmt.Fprintln(os.Stderr, "rpc server error:", err)
				}
			}()
		}

		srv := &http.Server{
			Addr:    *addr,
			Handler: connMgr.Handler(),
		}
		sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		go func() {
			<-sigCtx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutdownCtx)
			_ = connMgr.Close()
		}()

		fmt.Printf("auscultix-idx HTTP connector listening on %s (catalog=%s, tls=%v)\n", *addr, *dbDir, *tlsCert != "" && *tlsKey != "")
		var serveErr error
		if *tlsCert != "" && *tlsKey != "" {
			serveErr = srv.ListenAndServeTLS(*tlsCert, *tlsKey)
		} else {
			serveErr = srv.ListenAndServe()
		}
		if serveErr != nil && serveErr != http.ErrServerClosed {
			_ = connMgr.Close()
			fatalIf(serveErr)
		}
		_ = connMgr.Close()

	default:
		fatalIf(fmt.Errorf("unknown subcommand %q", sub))
	}
}

func runBench(n int) {
	runMutableBench(n)
	runAppendBench(n)
}

func runMutableBench(n int) {
	tmp, err := os.MkdirTemp("", "auscultix-idx-mut-*")
	fatalIf(err)
	defer os.RemoveAll(tmp)

	st, err := store.Open(tmp, store.Options{FlushThresholdDocs: 10000})
	fatalIf(err)

	t0 := time.Now()
	for i := 0; i < n; i++ {
		sev := "INFO"
		cve := "CVE-2024-0001"
		if i%100 == 0 {
			sev = "CRITICAL"
			cve = "CVE-2021-44228"
		}
		payload := fmt.Sprintf(`{"ts":"2026-12-10T00:00:00Z","host":"node-%03d","severity":"%s","cve":"%s","msg":"Unstructured security event log from org.apache.logging.log4j.Logger for shard %d"}`, i%64, sev, cve, i)
		_, err := st.Put(fmt.Sprintf("ev-%d", i), []byte(payload), map[string]string{"env": "prod"})
		fatalIf(err)
	}
	fatalIf(st.Compact())
	writeDur := time.Since(t0)

	q0 := time.Now()
	hits, err := st.Search("severity:critical cve-2021-44228", 20, true)
	fatalIf(err)
	queryDur := time.Since(q0)

	stats := st.Stats()
	_ = st.Close()
	fmt.Printf("[Mutable   ] Docs: %d | Terms: %d | Raw: %.2f MB | Compressed: %.2f MB | Ratio: %.2fx | Write+Compact: %v (%.0f docs/s) | Query: %v (hits=%d)\n",
		stats.TotalDocs, stats.TotalTerms,
		float64(stats.RawBytes)/(1024*1024),
		float64(stats.CompressedBytes)/(1024*1024),
		stats.CompressionRate, writeDur, float64(n)/writeDur.Seconds(), queryDur, len(hits))
}

func runAppendBench(n int) {
	tmp, err := os.MkdirTemp("", "auscultix-idx-app-*")
	fatalIf(err)
	defer os.RemoveAll(tmp)

	lg, err := appendlog.Open(tmp, appendlog.Options{PartThresholdDocs: 10000})
	fatalIf(err)

	t0 := time.Now()
	batch := make([]appendlog.RecordInput, 0, 1000)
	for i := 0; i < n; i++ {
		sev := "INFO"
		cve := "CVE-2024-0001"
		if i%100 == 0 {
			sev = "CRITICAL"
			cve = "CVE-2021-44228"
		}
		payload := fmt.Sprintf(`{"ts":"2026-12-10T00:00:00Z","host":"node-%03d","severity":"%s","cve":"%s","score":9.8,"msg":"Unstructured security event log from org.apache.logging.log4j.Logger for shard %d"}`, i%64, sev, cve, i)
		batch = append(batch, appendlog.RecordInput{
			Key:     fmt.Sprintf("ev-%d", i),
			Payload: []byte(payload),
			Fields:  map[string]string{"env": "prod"},
		})
		if len(batch) == 1000 {
			_, err := lg.AppendBatch(batch)
			fatalIf(err)
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		_, err := lg.AppendBatch(batch)
		fatalIf(err)
	}
	fatalIf(lg.Seal())
	writeDur := time.Since(t0)

	q0 := time.Now()
	hits, err := lg.Search("severity:critical cve-2021-44228", 20, true)
	fatalIf(err)
	queryDur := time.Since(q0)

	c0 := time.Now()
	aggRes, err := dsl.Exec(dsl.AppendTarget{L: lg}, `SELECT severity, COUNT(*) AS cnt, AVG(score) AS avg_score FROM events GROUP BY severity ORDER BY cnt DESC`)
	fatalIf(err)
	colDur := time.Since(c0)

	stats := lg.Stats()
	_ = lg.Close()
	fmt.Printf("[AppendOnly] Docs: %d | Terms: %d | Raw: %.2f MB | Compressed: %.2f MB | Ratio: %.2fx | Write+Seal: %v (%.0f docs/s)\n",
		stats.TotalDocs, stats.TotalTerms,
		float64(stats.RawBytes)/(1024*1024),
		float64(stats.CompressedBytes)/(1024*1024),
		stats.CompressionRate, writeDur, float64(n)/writeDur.Seconds())
	fmt.Printf("             InvertedQuery(AND+Payload): %v (hits=%d) | Columnar GROUP BY(50k): %v (groups=%d)\n",
		queryDur, len(hits), colDur, aggRes.Count)
}

func fatalIf(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func startMonitor(c *connector.Connector, every time.Duration) {
	if every <= 0 {
		return
	}
	if err := c.Catalog().StartMonitor(dsl.MonitorOptions{Interval: every}); err != nil {
		fmt.Fprintln(os.Stderr, "monitor:", err)
	}
}
