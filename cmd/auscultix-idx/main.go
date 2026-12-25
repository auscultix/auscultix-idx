package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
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

// version is the engine version reported by `auscultix-idx version`.
const version = "0.6.2"

const usage = "usage: auscultix-idx <version|sql|serve|put|get|del|query|compact|append|verify|stats|bench> [flags]"

// exitCode ends run with a given status without printing an error.
type exitCode int

func (e exitCode) Error() string { return fmt.Sprintf("exit status %d", int(e)) }

// usageError is a wrong command line: run prints it and ends with status 2 (any other error: 1).
type usageError string

func (u usageError) Error() string { return string(u) }

// main only translates run's result into the process status, so every deferred
// Close (store and log locks, pending flushes) has already run when os.Exit is called.
func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(argv []string, stdout, stderr io.Writer) int {
	if len(argv) < 1 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	err := dispatch(argv[0], argv[1:], stdout, stderr)
	var ec exitCode
	var ue usageError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &ec):
		return int(ec)
	case errors.As(err, &ue):
		fmt.Fprintln(stderr, "error:", err)
		return 2
	default:
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}
}

func printVersion(w io.Writer) {
	fmt.Fprintf(w, "auscultix-idx %s (contract 1)\n", version)
}

func dispatch(sub string, args []string, stdout, stderr io.Writer) error {
	switch sub {
	case "version", "--version", "-version":
		printVersion(stdout)
		return nil

	case "sql":
		fs := flag.NewFlagSet("sql", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		mode := fs.String("mode", "mutable", "mutable | append")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			return usageError("SQL query required")
		}
		var tgt dsl.Target
		if *mode == "append" {
			lg, err := appendlog.Open(*dbDir, appendlog.Options{})
			if err != nil {
				return err
			}
			defer lg.Close()
			tgt = dsl.AppendTarget{L: lg}
		} else {
			st, err := store.Open(*dbDir, store.Options{})
			if err != nil {
				return err
			}
			defer st.Close()
			tgt = dsl.MutableTarget{S: st}
		}
		res, err := dsl.Exec(tgt, fs.Arg(0))
		if err != nil {
			return err
		}
		return encodeIndent(stdout, res)

	case "put":
		fs := flag.NewFlagSet("put", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		key := fs.String("key", "", "optional document key")
		file := fs.String("file", "", "read unstructured payload from file")
		_ = fs.Parse(args)
		var payload []byte
		if *file != "" {
			b, err := os.ReadFile(*file)
			if err != nil {
				return err
			}
			payload = b
		} else if fs.NArg() > 0 {
			payload = []byte(fs.Arg(0))
		}
		st, err := store.Open(*dbDir, store.Options{})
		if err != nil {
			return err
		}
		defer st.Close()
		id, err := st.Put(*key, payload, nil)
		if err != nil {
			return err
		}
		if err := st.Flush(); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "docId=%d\n", id)
		return nil

	case "query":
		fs := flag.NewFlagSet("query", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		limit := fs.Int("limit", 20, "max hits")
		withPayload := fs.Bool("payload", false, "include decompressed payload")
		_ = fs.Parse(args)
		if fs.NArg() < 1 {
			return usageError("query string required")
		}
		st, err := store.Open(*dbDir, store.Options{})
		if err != nil {
			return err
		}
		defer st.Close()
		t0 := time.Now()
		hits, err := st.Search(fs.Arg(0), *limit, *withPayload)
		if err != nil {
			return err
		}
		return encodeIndent(stdout, map[string]any{
			"tookMs": float64(time.Since(t0).Microseconds()) / 1000.0,
			"count":  len(hits),
			"hits":   hits,
		})

	case "get":
		fs := flag.NewFlagSet("get", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		_ = fs.Parse(args)
		id, err := strconv.ParseUint(fs.Arg(0), 10, 64)
		if err != nil {
			return err
		}
		st, err := store.Open(*dbDir, store.Options{})
		if err != nil {
			return err
		}
		defer st.Close()
		doc, ok, err := st.Get(id)
		if err != nil {
			return err
		}
		if !ok {
			return exitCode(1)
		}
		return encodeIndent(stdout, doc)

	case "del":
		fs := flag.NewFlagSet("del", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "mutable index directory")
		key := fs.String("key", "", "delete by key")
		_ = fs.Parse(args)
		st, err := store.Open(*dbDir, store.Options{})
		if err != nil {
			return err
		}
		defer st.Close()
		if *key != "" {
			if err := st.DeleteByKey(*key); err != nil {
				return err
			}
		} else if fs.NArg() > 0 {
			id, err := strconv.ParseUint(fs.Arg(0), 10, 64)
			if err != nil {
				return err
			}
			if err := st.Delete(id); err != nil {
				return err
			}
		}
		fmt.Fprintln(stdout, "deleted")
		return nil

	case "append":
		fs := flag.NewFlagSet("append", flag.ExitOnError)
		dbDir := fs.String("db", "idx_append", "append-only log directory")
		key := fs.String("key", "", "optional record key")
		_ = fs.Parse(args)
		lg, err := appendlog.Open(*dbDir, appendlog.Options{})
		if err != nil {
			return err
		}
		defer lg.Close()
		seq, err := lg.Append(*key, []byte(fs.Arg(0)), nil)
		if err != nil {
			return err
		}
		if err := lg.Seal(); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "seqId=%d\n", seq)
		return nil

	case "verify":
		fs := flag.NewFlagSet("verify", flag.ExitOnError)
		dbDir := fs.String("db", "idx_append", "append-only log directory")
		_ = fs.Parse(args)
		lg, err := appendlog.Open(*dbDir, appendlog.Options{})
		if err != nil {
			return err
		}
		defer lg.Close()
		ok, err := lg.VerifyIntegrity()
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "verified=%v\n", ok)
		return nil

	case "compact":
		fs := flag.NewFlagSet("compact", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		_ = fs.Parse(args)
		st, err := store.Open(*dbDir, store.Options{})
		if err != nil {
			return err
		}
		defer st.Close()
		if err := st.Compact(); err != nil {
			return err
		}
		fmt.Fprintln(stdout, "compacted")
		return nil

	case "stats":
		fs := flag.NewFlagSet("stats", flag.ExitOnError)
		dbDir := fs.String("db", "idx_data", "index directory")
		_ = fs.Parse(args)
		st, err := store.Open(*dbDir, store.Options{})
		if err != nil {
			return err
		}
		defer st.Close()
		return encodeIndent(stdout, st.Stats())

	case "bench":
		fs := flag.NewFlagSet("bench", flag.ExitOnError)
		nDocs := fs.Int("n", 50000, "number of unstructured/JSON documents to index")
		_ = fs.Parse(args)
		return runBench(stdout, *nDocs)

	case "serve":
		return runServe(args, stdout, stderr)

	default:
		fmt.Fprintln(stderr, usage)
		return usageError(fmt.Sprintf("unknown subcommand %q", sub))
	}
}

func encodeIndent(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// HTTP connector limits. Requests are small JSON documents, so headers and bodies
// must arrive quickly. Responses are not streamed: a /v1/query handler runs the
// query and then writes one JSON document, and WriteTimeout counts from the end of
// the request headers to the end of that write, so it also bounds query time. It is
// set generously (and adjustable with -http-write-timeout) so long analytical
// queries are not cut off; 0 disables it.
const (
	httpReadHeaderTimeout = 10 * time.Second
	httpReadTimeout       = 2 * time.Minute
	httpIdleTimeout       = 2 * time.Minute
	httpMaxHeaderBytes    = 64 << 10
	httpWriteTimeout      = 15 * time.Minute
)

func newHTTPServer(addr string, h http.Handler, writeTimeout time.Duration) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       httpIdleTimeout,
		MaxHeaderBytes:    httpMaxHeaderBytes,
	}
}

func runServe(args []string, stdout, stderr io.Writer) error {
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
	writeTimeout := fs.Duration("http-write-timeout", httpWriteTimeout, "longest time to run a query and write its HTTP response (0: no limit)")
	_ = fs.Parse(args)

	if *stdio {
		connMgr, err := connector.Open(*dbDir, connector.Options{MaxOpenConns: 4, SessionTTL: *sessionTTL})
		if err != nil {
			return fmt.Errorf("open: %w", err)
		}
		startMonitor(stderr, connMgr, *monitor)
		fmt.Fprintf(stderr, "auscultix-idx serving on standard input/output (catalog=%s)\n", *dbDir)
		serr := connMgr.ServeStdio(os.Stdin, os.Stdout)
		if cerr := connMgr.Close(); serr == nil {
			serr = cerr
		}
		if serr != nil {
			return fmt.Errorf("stdio: %w", serr)
		}
		return nil
	}

	connMgr, err := connector.Open(*dbDir, connector.Options{
		MaxOpenConns: *maxConns,
		SessionTTL:   *sessionTTL,
		AuthToken:    *authToken,
		TLSCertFile:  *tlsCert,
		TLSKeyFile:   *tlsKey,
	})
	if err != nil {
		return err
	}
	defer connMgr.Close()
	startMonitor(stderr, connMgr, *monitor)

	if *rpcAddr != "" {
		go func() {
			fmt.Fprintf(stdout, "auscultix-idx RPC socket listening on %s\n", *rpcAddr)
			if err := connMgr.ListenAndServeRPC("tcp", *rpcAddr); err != nil {
				fmt.Fprintln(stderr, "rpc server error:", err)
			}
		}()
	}

	srv := newHTTPServer(*addr, connMgr.Handler(), *writeTimeout)
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-sigCtx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		_ = connMgr.Close()
	}()

	fmt.Fprintf(stdout, "auscultix-idx HTTP connector listening on %s (catalog=%s, tls=%v)\n", *addr, *dbDir, *tlsCert != "" && *tlsKey != "")
	var serveErr error
	if *tlsCert != "" && *tlsKey != "" {
		serveErr = srv.ListenAndServeTLS(*tlsCert, *tlsKey)
	} else {
		serveErr = srv.ListenAndServe()
	}
	if serveErr != nil && serveErr != http.ErrServerClosed {
		return serveErr
	}
	return nil
}

func runBench(w io.Writer, n int) error {
	if err := runMutableBench(w, n); err != nil {
		return err
	}
	return runAppendBench(w, n)
}

func runMutableBench(w io.Writer, n int) error {
	tmp, err := os.MkdirTemp("", "auscultix-idx-mut-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)

	st, err := store.Open(tmp, store.Options{FlushThresholdDocs: 10000})
	if err != nil {
		return err
	}
	defer st.Close()

	t0 := time.Now()
	for i := 0; i < n; i++ {
		sev := "INFO"
		cve := "CVE-2024-0001"
		if i%100 == 0 {
			sev = "CRITICAL"
			cve = "CVE-2021-44228"
		}
		payload := fmt.Sprintf(`{"ts":"2026-12-10T00:00:00Z","host":"node-%03d","severity":"%s","cve":"%s","msg":"Unstructured security event log from org.apache.logging.log4j.Logger for shard %d"}`, i%64, sev, cve, i)
		if _, err := st.Put(fmt.Sprintf("ev-%d", i), []byte(payload), map[string]string{"env": "prod"}); err != nil {
			return err
		}
	}
	if err := st.Compact(); err != nil {
		return err
	}
	writeDur := time.Since(t0)

	q0 := time.Now()
	hits, err := st.Search("severity:critical cve-2021-44228", 20, true)
	if err != nil {
		return err
	}
	queryDur := time.Since(q0)

	stats := st.Stats()
	fmt.Fprintf(w, "[Mutable   ] Docs: %d | Terms: %d | Raw: %.2f MB | Compressed: %.2f MB | Ratio: %.2fx | Write+Compact: %v (%.0f docs/s) | Query: %v (hits=%d)\n",
		stats.TotalDocs, stats.TotalTerms,
		float64(stats.RawBytes)/(1024*1024),
		float64(stats.CompressedBytes)/(1024*1024),
		stats.CompressionRate, writeDur, float64(n)/writeDur.Seconds(), queryDur, len(hits))
	return nil
}

func runAppendBench(w io.Writer, n int) error {
	tmp, err := os.MkdirTemp("", "auscultix-idx-app-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)

	lg, err := appendlog.Open(tmp, appendlog.Options{PartThresholdDocs: 10000})
	if err != nil {
		return err
	}
	defer lg.Close()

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
			if _, err := lg.AppendBatch(batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if _, err := lg.AppendBatch(batch); err != nil {
			return err
		}
	}
	if err := lg.Seal(); err != nil {
		return err
	}
	writeDur := time.Since(t0)

	q0 := time.Now()
	hits, err := lg.Search("severity:critical cve-2021-44228", 20, true)
	if err != nil {
		return err
	}
	queryDur := time.Since(q0)

	c0 := time.Now()
	aggRes, err := dsl.Exec(dsl.AppendTarget{L: lg}, `SELECT severity, COUNT(*) AS cnt, AVG(score) AS avg_score FROM events GROUP BY severity ORDER BY cnt DESC`)
	if err != nil {
		return err
	}
	colDur := time.Since(c0)

	stats := lg.Stats()
	fmt.Fprintf(w, "[AppendOnly] Docs: %d | Terms: %d | Raw: %.2f MB | Compressed: %.2f MB | Ratio: %.2fx | Write+Seal: %v (%.0f docs/s)\n",
		stats.TotalDocs, stats.TotalTerms,
		float64(stats.RawBytes)/(1024*1024),
		float64(stats.CompressedBytes)/(1024*1024),
		stats.CompressionRate, writeDur, float64(n)/writeDur.Seconds())
	fmt.Fprintf(w, "             InvertedQuery(AND+Payload): %v (hits=%d) | Columnar GROUP BY(50k): %v (groups=%d)\n",
		queryDur, len(hits), colDur, aggRes.Count)
	return nil
}

func startMonitor(stderr io.Writer, c *connector.Connector, every time.Duration) {
	if every <= 0 {
		return
	}
	if err := c.Catalog().StartMonitor(dsl.MonitorOptions{Interval: every}); err != nil {
		fmt.Fprintln(stderr, "monitor:", err)
	}
}
