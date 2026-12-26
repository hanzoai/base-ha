// base-ha launches a Hanzo Base cluster with writer/replica replication.
//
// Writer-pin uses Quasar deterministic heartbeat-lease over native binary ZAP
// (lux.network/zap) — one pure ZAP transport, zero gRPC, zero HTTP fallback,
// zero Raft, zero external broker.
//
// All configuration lives under the BASE_* env namespace.
package main

import (
	"database/sql"
	"log"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/litesql/go-ha"
	sqliteha "github.com/litesql/go-sqlite-ha"
	"hanzo.ai/base"
	"hanzo.ai/base/core"
	"hanzo.ai/dbx"
)

var (
	bootstrap           = make(chan struct{})
	interceptor         = new(ChangeSetInterceptor)
	zapTransport        *BaseZAPTransport
	quasarWriter        *QuasarWriterProvider
	consensusPublisher  *ConsensusPublisher
	consensusSubscriber *ConsensusSubscriber
)

func init() {
	nodeID := os.Getenv("BASE_NODE_ID")
	peers := splitCSV(os.Getenv("BASE_ZAP_PEERS"))
	if len(peers) == 0 {
		peers = splitCSV(os.Getenv("BASE_PEERS"))
	}
	zapAddr := strings.TrimSpace(os.Getenv("BASE_ZAP_ADDR"))
	if zapAddr != "" {
		t, err := NewBaseZAPTransport(nodeID, zapAddr)
		if err != nil {
			log.Fatalf("zap transport init: %v", err)
		}
		if err := t.Start(); err != nil {
			log.Fatalf("zap transport start: %v", err)
		}
		zapTransport = t
		slog.Info("transport: native binary ZAP enabled", "addr", t.Addr())
	}

	drv := sqliteha.Driver{
		Options: []ha.Option{
			ha.WithName(nodeID),
			ha.WithWaitFor(bootstrap),
			ha.WithChangeSetInterceptor(interceptor),
		},
	}

	// Single pure path: Quasar consensus replication over native binary ZAP.
	writerZAP := strings.TrimSpace(os.Getenv("BASE_WRITER_ZAP_ADDR"))
	if writerZAP == "" && len(peers) > 0 {
		writerZAP = peers[0]
	}
	consensusPublisher = NewConsensusPublisher(nodeID, zapTransport, peers)
	consensusSubscriber = NewConsensusSubscriber(ConsensusSubscriberConfig{
		Node:          nodeID,
		ZAP:           zapTransport,
		WriterZAPAddr: writerZAP,
		Interceptor:   interceptor,
	})
	drv.Options = append(drv.Options,
		ha.WithReplicationPublisher(consensusPublisher),
		ha.WithReplicationSubscriber(consensusSubscriber),
	)
	slog.Info("replication: native quasar ZAP")

	if rid := os.Getenv("BASE_ROW_IDENTIFY"); rid != "" {
		switch rid {
		case string(ha.PK):
			drv.Options = append(drv.Options, ha.WithRowIdentify(ha.PK))
		case string(ha.Rowid):
			drv.Options = append(drv.Options, ha.WithRowIdentify(ha.Rowid))
		case string(ha.Full):
			drv.Options = append(drv.Options, ha.WithRowIdentify(ha.Full))
		default:
			log.Fatalf("invalid BASE_ROW_IDENTIFY: %s", rid)
		}
	}

	// Leader election: static override or Quasar native ZAP writer-pin.
	switch {
	case os.Getenv("BASE_STATIC_WRITER") != "":
		drv.Options = append(drv.Options,
			ha.WithLeaderProvider(&ha.StaticLeader{Target: os.Getenv("BASE_STATIC_WRITER")}),
		)
	case os.Getenv("BASE_LOCAL_TARGET") != "":
		provider, err := NewQuasarWriterProvider(QuasarWriterConfig{
			NodeID:      nodeID,
			LocalTarget: os.Getenv("BASE_LOCAL_TARGET"),
			ZAP:         zapTransport,
			Peers:       peers,
		})
		if err != nil {
			log.Fatalf("quasar writer init: %v", err)
		}
		quasarWriter = provider
		drv.Options = append(drv.Options, ha.WithLeaderProvider(provider))
	}

	sql.Register("base_ha", &drv)
	dbx.BuilderFuncMap["base_ha"] = dbx.BuilderFuncMap["sqlite"]
}

func main() {
	app := base.NewWithConfig(base.Config{
		DBConnect: func(dbPath string) (*dbx.DB, error) {
			return dbx.Open("base_ha", withPragmas(dbPath))
		},
	})

	// ZAP transport is registered natively by base.NewWithConfig.

	app.OnServe().BindFunc(func(se *core.ServeEvent) error {
		close(bootstrap)

		var dataDSN string
		for _, dsn := range ha.ListDSN() {
			path := dsn
			if i := strings.IndexByte(path, '?'); i >= 0 {
				path = path[:i]
			}
			if strings.HasSuffix(path, "data.db") {
				dataDSN = dsn
				break
			}
		}

		connector, ok := ha.LookupConnector(dataDSN)
		if !ok {
			slog.Error("ha connector not found", "dsn", dataDSN)
			return se.Next()
		}
		slog.Info("waiting for writer election")
		<-connector.LeaderProvider().Ready()

		timeout := 10 * time.Second

		// X-Base-Leader response header — stamped on every response so a
		// gateway that misses a /_ha/leader poll can passively learn the
		// current writer from any response.
		se.Router.BindFunc(func(e *core.RequestEvent) error {
			if url, term := currentWriterHeader(); url != "" {
				e.Response.Header().Set("X-Base-Leader", url)
				e.Response.Header().Set("X-Base-Term", strconv.FormatUint(term, 10))
			}
			return e.Next()
		})

		// Write-forwarding: replicas reverse-proxy mutating requests to the writer.
		se.Router.BindFunc(func(e *core.RequestEvent) error {
			m := e.Request.Method
			if (m == "POST" || m == "PUT" || m == "PATCH" || m == "DELETE") && !connector.LeaderProvider().IsLeader() {
				target := connector.LeaderProvider().RedirectTarget()
				if target == "" {
					http.Error(e.Response, "no writer available", http.StatusServiceUnavailable)
					return nil
				}
				connector.ForwardToLeaderFunc(
					func(w http.ResponseWriter, r *http.Request) {},
					timeout, m,
				)(e.Response, e.Request)
				return nil
			}
			return e.Next()
		})
		if quasarWriter != nil {
			// Read-only HA inspection endpoints consumed by hanzoai/gateway.
			se.Router.GET("/_ha/leader", func(e *core.RequestEvent) error {
				HandleLeader(quasarWriter)(e.Response, e.Request)
				return nil
			})
			se.Router.GET("/_ha/peers", func(e *core.RequestEvent) error {
				HandlePeers(quasarWriter)(e.Response, e.Request)
				return nil
			})
		}
		return se.Next()
	})

	app.OnTerminate().BindFunc(func(e *core.TerminateEvent) error {
		if zapTransport != nil {
			zapTransport.Stop()
		}
		ha.Shutdown()
		return e.Next()
	})

	interceptor.app = app
	if err := app.Start(); err != nil {
		log.Fatal(err)
	}
}

func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := parts[:0]
	for _, p := range parts {
		if v := strings.TrimSpace(p); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// sqlitePragmas is the per-connection tuning applied to every HA SQLite
// connection: busy_timeout leads so concurrent readers/writers block (not
// error) on a busy database, WAL + NORMAL sync for throughput, a bounded WAL,
// foreign keys on, temp tables in memory, and a 16MB page cache.
var sqlitePragmas = []string{
	"busy_timeout(10000)",
	"journal_mode(WAL)",
	"journal_size_limit(200000000)",
	"synchronous(NORMAL)",
	"foreign_keys(ON)",
	"temp_store(MEMORY)",
	"cache_size(-16000)",
}

// withPragmas encodes sqlitePragmas into a database path as `_pragma=` DSN
// params.
func withPragmas(path string) string {
	sep := "?"
	if strings.ContainsRune(path, '?') {
		sep = "&"
	}
	var b strings.Builder
	b.WriteString(path)
	for _, p := range sqlitePragmas {
		b.WriteString(sep)
		b.WriteString("_pragma=")
		b.WriteString(p)
		sep = "&"
	}
	return b.String()
}
