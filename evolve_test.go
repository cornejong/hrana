package hrana

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"lowbit.dev/websockets"
)

// stubDriver hands out connections that can't run statements: enough to open
// streams without a real database.
type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) { return stubConn{}, nil }

type stubConn struct{}

func (stubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("stub: not supported") }
func (stubConn) Close() error                        { return nil }
func (stubConn) Begin() (driver.Tx, error)           { return nil, errors.New("stub: not supported") }

var registerStubDriver sync.Once

func newStubDB(t *testing.T) *sql.DB {
	t.Helper()
	registerStubDriver.Do(func() { sql.Register("hrana-stub", stubDriver{}) })

	db, err := sql.Open("hrana-stub", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func newTestServer(t *testing.T) *Server {
	t.Helper()
	s := New(newStubDB(t), nil)

	t.Cleanup(func() {
		// Close would send a close frame on the bare test connections.
		s.wsMu.Lock()
		if n := len(s.wsConns); n > 0 {
			t.Errorf("%d test sessions still registered", n)
		}
		clear(s.wsConns)
		s.wsMu.Unlock()

		s.Close()
	})

	return s
}

// addTestSession registers a session the way runWSSession does, on a bare
// websockets.Conn that can't send anything.
func addTestSession(s *Server) (websockets.Connection, *Session) {
	conn := new(websockets.Conn)
	sess := newSession(ModeReadWrite)

	s.wsMu.Lock()
	s.wsConns[conn] = sess
	s.wsMu.Unlock()

	return conn, sess
}

func removeTestSession(s *Server, conn websockets.Connection, sess *Session) {
	s.wsMu.Lock()
	delete(s.wsConns, conn)
	s.wsMu.Unlock()

	sess.closeAll()
}

// ─── EvolveDatabase ──────────────────────────────────────────────────────────

func TestEvolveDatabaseSupersedesOldStreams(t *testing.T) {
	ctx := context.Background()
	s := newTestServer(t)

	conn, sess := addTestSession(s)
	t.Cleanup(func() { removeTestSession(s, conn, sess) })

	before, err := s.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sess.addStream(1, before)

	original := s.DB()
	next := newStubDB(t)
	if previous := s.EvolveDatabase(next); previous != original {
		t.Error("EvolveDatabase didn't return the previous database")
	}

	if s.DB() != next {
		t.Error("DB doesn't return the evolved database")
	}

	after, err := s.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sess.addStream(2, after)

	if !before.IsSuperseded.Load() {
		t.Error("stream opened before EvolveDatabase is not superseded")
	}

	if after.IsSuperseded.Load() {
		t.Error("stream opened after EvolveDatabase is superseded")
	}

	if got, want := after.Conn.Generation(), s.DatabaseGeneration(); got != want {
		t.Errorf("new stream generation = %d, want %d", got, want)
	}
}

// Meant for -race: EvolveDatabase walks the session and stream maps while
// sessions connect, open and close streams, and disconnect.
func TestEvolveDatabaseConcurrentSessions(t *testing.T) {
	ctx := context.Background()
	s := newTestServer(t)

	var stop atomic.Bool
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				conn, sess := addTestSession(s)
				if st, err := s.OpenStream(ctx); err == nil {
					sess.addStream(1, st)
				}
				sess.removeStream(1)
				removeTestSession(s, conn, sess)
			}
		}()
	}

	for range 3000 {
		s.EvolveDatabase(newStubDB(t))
	}

	stop.Store(true)
	wg.Wait()
}

// Callers release the previous database by closing it right after
// EvolveDatabase. Streams being opened at that moment must move on to the
// current database instead of failing.
func TestOpenStreamWhileEvolvingAndClosing(t *testing.T) {
	ctx := context.Background()
	s := newTestServer(t)

	var stop atomic.Bool
	var failed atomic.Int64
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				st, err := s.OpenStream(ctx)
				if err != nil {
					failed.Add(1)
					continue
				}
				st.Close()
			}
		}()
	}

	for range 20000 {
		s.EvolveDatabase(newStubDB(t)).Close()
	}

	stop.Store(true)
	wg.Wait()

	if n := failed.Load(); n > 0 {
		t.Errorf("%d OpenStream calls failed while the database was evolved and closed", n)
	}
}
