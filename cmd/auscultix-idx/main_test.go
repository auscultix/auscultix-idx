package main

import (
	"bytes"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestVersionOutput(t *testing.T) {
	re := regexp.MustCompile(`^auscultix-idx \d+\.\d+\.\d+ \(contract 1\)\n$`)
	for _, arg := range []string{"version", "--version", "-version"} {
		var out, errb bytes.Buffer
		if code := run([]string{arg}, &out, &errb); code != 0 {
			t.Fatalf("%s: exit %d stderr=%q", arg, code, errb.String())
		}
		if !re.MatchString(out.String()) {
			t.Fatalf("%s: unexpected output %q", arg, out.String())
		}
	}
}

func TestRunExitCodes(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(nil, &out, &errb); code != 2 {
		t.Fatalf("no args: exit %d", code)
	}
	if code := run([]string{"nope"}, &out, &errb); code != 2 || !strings.Contains(errb.String(), "unknown subcommand") {
		t.Fatalf("unknown: exit %d stderr=%q", code, errb.String())
	}
	errb.Reset()
	if code := run([]string{"sql", "-db", t.TempDir()}, &out, &errb); code != 2 || !strings.Contains(errb.String(), "SQL query required") {
		t.Fatalf("sql without query: exit %d stderr=%q", code, errb.String())
	}
}

// A failing command returns its error through run, so deferred Close runs and the
// store can be reopened (its lock released) in the same process.
func TestRunClosesStoreOnError(t *testing.T) {
	db := filepath.Join(t.TempDir(), "db")
	var out, errb bytes.Buffer
	if code := run([]string{"put", "-db", db, "-key", "k1", "hello"}, &out, &errb); code != 0 {
		t.Fatalf("put: exit %d stderr=%q", code, errb.String())
	}
	errb.Reset()
	if code := run([]string{"sql", "-db", db, "THIS IS NOT SQL"}, &out, &errb); code != 1 {
		t.Fatalf("bad sql: exit %d", code)
	}
	if code := run([]string{"get", "-db", db, "999999"}, &out, &errb); code != 1 {
		t.Fatalf("missing doc: exit %d", code)
	}
	out.Reset()
	if code := run([]string{"stats", "-db", db}, &out, &errb); code != 0 {
		t.Fatalf("reopen after error: exit %d stderr=%q", code, errb.String())
	}
}

func TestHTTPServerTimeouts(t *testing.T) {
	srv := newHTTPServer("127.0.0.1:0", nil, httpWriteTimeout)
	if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.WriteTimeout <= 0 || srv.IdleTimeout <= 0 || srv.MaxHeaderBytes <= 0 {
		t.Fatalf("server limits not set: %+v", srv)
	}
	if srv.WriteTimeout < 5*time.Minute {
		t.Fatalf("write timeout too short for long queries: %v", srv.WriteTimeout)
	}
}
