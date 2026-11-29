package hrana

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"lowbit.dev/websockets"
)

// ConnectionMode controls which SQL operations a stream allows at the
// protocol level, independent of the underlying database permissions.
type ConnectionMode string

const (
	// ModeReadWrite is the default: all SQL operations are permitted.
	ModeReadWrite ConnectionMode = "readwrite"
	// ModeReadOnly rejects any write SQL statements before they reach the
	// database. The check is keyword-based (INSERT/UPDATE/DELETE/CREATE/
	// DROP/ALTER/REPLACE/REINDEX/VACUUM/ANALYZE).
	ModeReadOnly ConnectionMode = "readonly"
)

// parseMode converts a raw ?mode= query parameter value to a ConnectionMode.
// An empty string is treated as the default (ModeReadWrite).
func parseMode(s string) (ConnectionMode, error) {
	switch s {
	case "readonly":
		return ModeReadOnly, nil
	case "readwrite", "":
		return ModeReadWrite, nil
	default:
		return ModeReadWrite, fmt.Errorf("hrana: unknown mode %q, use 'readonly' or 'readwrite'", s)
	}
}

// Config configures the Hrana server.
type Config struct {
	ctx context.Context

	// AuthFunc is invoked on HelloMsg or HTTP requests. It returns the token's
	// expiry time and any auth error. A nil expiry means the token never expires.
	// If AuthFunc itself is nil, auth is bypassed and tokens never expire.
	AuthFunc func(token string) (*time.Time, error)

	// EnableProtobuf is a placeholder for future Protobuf support.
	EnableProtobuf bool

	// BatonTTL defines how long HTTP streams stay alive without activity (default: 10s).
	BatonTTL time.Duration

	// StatementTimeout defines when a statement will timeout in execution. If nill no timeout will be enforced
	StatementTimeout *time.Duration

	// OnLastWSDisconnect is called when the last active WebSocket connection
	// closes. It is invoked on the goroutine that handled the final connection.
	// It is not called if no WebSocket connections were ever established.
	OnLastWSDisconnect func()

	// Logger is the structured logger used by the server. If nil, slog.Default() is used.
	// Sub-loggers are derived per component with the prefix [hrana.{part}].
	Logger *slog.Logger

	// Versions is the list of Hrana versions the server will accept ("v1", "v2", "v3").
	// If nil or empty, all versions are supported.
	Versions []string

	// AllowOrigins is the list of origins that are permitted to make cross-origin
	// requests (CORS). Use ["*"] to allow all origins. If nil or empty, no CORS
	// headers are sent (same-origin only).
	AllowOrigins []string

	// WSConnPool is an optional shared WebSocket connection pool. When provided,
	// the server uses it for both the HTTP upgrade path and the raw TCP path,
	// allowing multiple Server instances to share a single pool of pre-allocated
	// connection buffers. If nil, a pool is created automatically on New.
	WSConnPool *websockets.ConnPool

	// Blacklist controls exponential-backoff blocking of remote addresses
	// that repeatedly produce "instant" WebSocket failures. Disabled by
	// default. See BlacklistConfig for details and defaults.
	Blacklist BlacklistConfig
}

// Server holds the Hrana server state.
type Server struct {
	db atomic.Pointer[GenerationalDB]

	config      *Config
	httpLog     *slog.Logger
	wsLog       *slog.Logger
	batons      *batonStore
	ctx         context.Context
	cancel      context.CancelFunc
	wsConnCount int64 // accessed atomically
	closing     atomic.Bool
	wsMu        sync.Mutex
	wsConns     map[websockets.Connection]*Session
	wsConnPool  *websockets.ConnPool
	wsAcceptor  *websockets.Acceptor
	blacklist   BlacklistChecker // nil when Config.Blacklist.Enabled is false
	wg          sync.WaitGroup
}

// New creates a new Hrana Server wrapping the given *sql.DB.
func New(db *sql.DB, conf *Config) *Server {
	if conf == nil {
		conf = &Config{}
	}

	if conf.BatonTTL == 0 {
		conf.BatonTTL = 10 * time.Second
	}

	if conf.AuthFunc == nil {
		conf.AuthFunc = func(token string) (*time.Time, error) { return nil, nil }
	}

	if conf.Blacklist.Enabled {
		if conf.Blacklist.FreeStrikes == 0 {
			conf.Blacklist.FreeStrikes = 2
		}
		if conf.Blacklist.InstantErrorThreshold == 0 {
			conf.Blacklist.InstantErrorThreshold = 2 * time.Second
		}
		if conf.Blacklist.InitialBlock == 0 {
			conf.Blacklist.InitialBlock = time.Second
		}
		if conf.Blacklist.Multiplier == 0 {
			conf.Blacklist.Multiplier = 4
		}
		if conf.Blacklist.MaxBlock == 0 {
			conf.Blacklist.MaxBlock = 15 * time.Minute
		}
		if conf.Blacklist.StrikeResetAfter == 0 {
			conf.Blacklist.StrikeResetAfter = 10 * time.Minute
		}
		if conf.Blacklist.MaxTrackedAddrs == 0 {
			conf.Blacklist.MaxTrackedAddrs = 10000
		}
	}

	base := conf.Logger
	if base == nil {
		base = slog.Default()
	}

	if conf.ctx == nil {
		conf.ctx = context.Background()
	}

	ctx, cancel := context.WithCancel(conf.ctx)

	pool := conf.WSConnPool
	if pool == nil {
		pool = websockets.NewConnPool(websockets.ReadLimitStandard, websockets.FrameSizeBalanced)
	}

	s := &Server{
		db:         atomic.Pointer[GenerationalDB]{},
		config:     conf,
		httpLog:    subLogger(base, "http"),
		wsLog:      subLogger(base, "ws"),
		batons:     newBatonStore(conf.BatonTTL),
		ctx:        ctx,
		cancel:     cancel,
		wsConns:    make(map[websockets.Connection]*Session),
		wsConnPool: pool,
	}

	s.db.Store(&GenerationalDB{DB: db})

	acceptor := websockets.NewAcceptorWithConnPool(pool)
	acceptor.Subprotocols = s.enabledSubprotocols()
	s.wsAcceptor = acceptor

	if conf.Blacklist.Enabled {
		if conf.Blacklist.Store != nil {
			s.blacklist = conf.Blacklist.Store
		} else {
			s.blacklist = NewMemoryBlacklist(conf.Blacklist)
		}
	}

	return s
}

// ActiveWSConnections returns the number of currently active WebSocket connections.
func (s *Server) ActiveWSConnections() int64 {
	return atomic.LoadInt64(&s.wsConnCount)
}

func (s *Server) DatabaseGeneration() int64 {
	return s.db.Load().Generation()
}

// DB returns the database new streams are served from. The caller owns it:
// Close doesn't close it.
func (s *Server) DB() *sql.DB {
	return s.db.Load().DB
}

// EvolveDatabase serves new streams from db, marks open WebSocket streams as
// superseded and returns the previous database. The caller owns it and may close
// it right away: streams still using it keep their connection until they end.
func (s *Server) EvolveDatabase(db *sql.DB) *sql.DB {
	newGen := GenerationalDB{DB: db, generation: s.db.Load().Generation() + 1}
	previous := s.db.Swap(&newGen)

	s.wsMu.Lock()
	sessions := make([]*Session, 0, len(s.wsConns))
	for _, sess := range s.wsConns {
		sessions = append(sessions, sess)
	}
	s.wsMu.Unlock()

	for _, sess := range sessions {
		sess.mu.Lock()
		for _, stream := range sess.streams {
			if stream.Conn.Generation() != newGen.Generation() {
				stream.IsSuperseded.Store(true)
			}
		}
		sess.mu.Unlock()
	}

	return previous.DB
}

// Done returns a channel that is closed when the server is shut down via Close.
// It follows the same semantics as context.Context.Done.
func (s *Server) Done() <-chan struct{} {
	return s.ctx.Done()
}

// IsClosed reports whether the server has been shut down via Close.
func (s *Server) IsClosed() bool {
	return s.ctx.Err() != nil
}

// Close shuts down the server gracefully. It stops accepting new connections
// and requests, sends a WebSocket close frame (1001 Going Away) to all active
// WebSocket connections, waits for all in-flight queries to complete, then
// cancels the server context and releases all HTTP baton streams.
// An optional reason string is sent as the close-frame reason; it defaults to
// "server is shutting down".
func (s *Server) Close(reason ...string) {
	msg := "server is shutting down"
	if len(reason) > 0 && reason[0] != "" {
		msg = reason[0]
	}
	s.closing.Store(true)
	s.closeAllWSConns(msg)
	s.wg.Wait()
	s.cancel()
	s.batons.Close()
	if closer, ok := s.blacklist.(interface{ Close() }); ok {
		closer.Close()
	}
}

// isVersionEnabled reports whether the given Hrana version (e.g. "v1", "v2", "v3")
// is enabled. When no Versions are configured, all versions are considered enabled.
func (s *Server) isVersionEnabled(v string) bool {
	if len(s.config.Versions) == 0 {
		return true
	}
	for _, ver := range s.config.Versions {
		if ver == v {
			return true
		}
	}
	return false
}

// enabledSubprotocols returns the Hrana WebSocket subprotocols the server supports,
// ordered from highest to lowest preference. The Acceptor uses this list for negotiation.
// Each Hrana version has a plain (JSON/text) and a -bin (Msgpack/binary) variant.
func (s *Server) enabledSubprotocols() []string {
	type entry struct {
		proto string
		ver   string
	}
	candidates := []entry{
		{"hrana3", "v3"}, {"hrana3-bin", "v3"},
		{"hrana2", "v2"}, {"hrana2-bin", "v2"},
		{"hrana1", "v1"}, {"hrana1-bin", "v1"},
	}
	if len(s.config.Versions) == 0 {
		out := make([]string, len(candidates))
		for i, e := range candidates {
			out[i] = e.proto
		}
		return out
	}
	out := make([]string, 0, len(candidates))
	for _, e := range candidates {
		if s.isVersionEnabled(e.ver) {
			out = append(out, e.proto)
		}
	}
	return out
}
