// Package pgtest boots a throwaway PostgreSQL cluster with wal_level=logical
// for tests and benchmarks. No Docker: it uses the locally installed Postgres
// binaries (Homebrew on macOS, apt on the GitHub Actions runners), initdb's
// into a temp directory, and tears everything down afterwards.
package pgtest

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"
)

// Cluster is a running scratch Postgres instance.
type Cluster struct {
	Dir  string
	Port int
	bin  string // directory containing initdb/pg_ctl
}

// DSN returns a connection string to the given database.
func (c *Cluster) DSN(db string) string {
	return fmt.Sprintf("postgres://pgsieve@127.0.0.1:%d/%s?sslmode=disable", c.Port, db)
}

// findBin locates the Postgres binary directory: $PGSIEVE_PG_BIN, then PATH,
// then well-known install locations.
func findBin() (string, error) {
	if d := os.Getenv("PGSIEVE_PG_BIN"); d != "" {
		return d, nil
	}
	if p, err := exec.LookPath("initdb"); err == nil {
		return filepath.Dir(p), nil
	}
	candidates := []string{
		"/opt/homebrew/opt/postgresql@16/bin",
		"/opt/homebrew/opt/postgresql@17/bin",
		"/usr/local/opt/postgresql@16/bin",
	}
	matches, _ := filepath.Glob("/usr/lib/postgresql/*/bin")
	candidates = append(candidates, matches...)
	for _, d := range candidates {
		if _, err := os.Stat(filepath.Join(d, "initdb")); err == nil {
			return d, nil
		}
	}
	return "", fmt.Errorf("postgres binaries not found; set PGSIEVE_PG_BIN")
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// Start initdb's and boots a cluster with logical replication enabled.
func Start() (*Cluster, error) {
	bin, err := findBin()
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "pgsieve-pg-*")
	if err != nil {
		return nil, err
	}
	dataDir := filepath.Join(dir, "data")

	initdb := exec.Command(filepath.Join(bin, "initdb"),
		"-D", dataDir, "-U", "pgsieve", "--auth=trust", "--no-sync", "-E", "UTF8")
	if out, err := initdb.CombinedOutput(); err != nil {
		os.RemoveAll(dir)
		return nil, fmt.Errorf("initdb: %v\n%s", err, out)
	}

	port, err := freePort()
	if err != nil {
		os.RemoveAll(dir)
		return nil, err
	}

	// fsync=off keeps commits cheap while synchronous_commit stays on, so
	// WAL is written at commit and logical decoding sees changes immediately
	// (synchronous_commit=off would add up to wal_writer_delay of latency).
	pgOpts := fmt.Sprintf(
		"-p %d -c listen_addresses=127.0.0.1 -c unix_socket_directories=%s "+
			"-c wal_level=logical -c max_wal_senders=20 -c max_replication_slots=20 "+
			"-c fsync=off -c full_page_writes=off -c max_connections=300",
		port, dir)
	pgctl := exec.Command(filepath.Join(bin, "pg_ctl"),
		"-D", dataDir, "-o", pgOpts, "-l", filepath.Join(dir, "pg.log"), "-w", "start")
	if out, err := pgctl.CombinedOutput(); err != nil {
		log, _ := os.ReadFile(filepath.Join(dir, "pg.log"))
		os.RemoveAll(dir)
		return nil, fmt.Errorf("pg_ctl start: %v\n%s\n%s", err, out, log)
	}

	c := &Cluster{Dir: dir, Port: port, bin: bin}
	// Wait for readiness.
	deadline := time.Now().Add(15 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(port), time.Second)
		if err == nil {
			conn.Close()
			return c, nil
		}
		if time.Now().After(deadline) {
			c.Stop()
			return nil, fmt.Errorf("postgres did not become ready: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Stop shuts the cluster down and removes its data directory.
func (c *Cluster) Stop() {
	pgctl := exec.Command(filepath.Join(c.bin, "pg_ctl"),
		"-D", filepath.Join(c.Dir, "data"), "-m", "immediate", "stop")
	_ = pgctl.Run()
	_ = os.RemoveAll(c.Dir)
}
