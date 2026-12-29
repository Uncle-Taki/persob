package api

import (
	"context"
	"net"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/perso/perso-mind/internal/api/httputil"
	"github.com/perso/perso-mind/internal/identity"
)

// privilegedReadPrefixes are the API surfaces where an administrator sees more
// than a buyer's live grant: the account inventory, the source registry and
// assignment lists, private conversations and messages, and offers outside any
// assignment. Buyer routes are not listed because their repositories enforce a
// live role/workspace/source/assignment/provenance predicate instead.
var privilegedReadPrefixes = []string{
	"/api/v1/users",
	"/api/v1/sources",
	"/api/v1/watch-sources",
	"/api/v1/conversations",
	"/api/v1/offers",
	"/api/v1/telegram",
	"/api/v1/dashboard",
	"/api/v1/analytics",
}

func privilegedReadPath(path string) bool {
	for _, prefix := range privilegedReadPrefixes {
		if path == prefix || strings.HasPrefix(path, prefix+"/") {
			return true
		}
	}
	return false
}

// PrivilegedReadAudit writes an audit row before an administrator read reaches
// the handler. A failed audit write fails the request, so account, source and
// private-message history cannot be served without a durable record of who
// asked for it. Buyer reads are intentionally not audited here: they are
// rejected unless the live relationship still exists.
func PrivilegedReadAudit(pool *pgxpool.Pool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				next.ServeHTTP(w, r)
				return
			}
			actor := identity.Current(r.Context())
			if actor == nil || !actor.Active ||
				(actor.Role != "admin" && actor.Role != "super_admin") ||
				!privilegedReadPath(r.URL.Path) {
				next.ServeHTTP(w, r)
				return
			}
			route := chi.RouteContext(r.Context()).RoutePattern()
			if route == "" {
				route = r.URL.Path
			}
			if len(route) > 100 {
				route = route[:100]
			}
			payload := map[string]any{
				"method":     r.Method,
				"route":      route,
				"path":       r.URL.Path,
				"query":      r.URL.RawQuery,
				"request_id": chimiddleware.GetReqID(r.Context()),
			}
			ip, _, _ := net.SplitHostPort(r.RemoteAddr)
			if ip == "" {
				ip = r.RemoteAddr
			}
			if err := writePrivilegedRead(r.Context(), pool, actor.ID, route, payload, ip); err != nil {
				httputil.RespondError(w, http.StatusServiceUnavailable, "Audit unavailable")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func writePrivilegedRead(ctx context.Context, pool *pgxpool.Pool, actorID uuid.UUID,
	route string, payload map[string]any, ip string) error {
	_, err := pool.Exec(ctx, `INSERT INTO audit_logs(id,actor_id,action,entity_type,entity_id,payload,ip_address)
		VALUES($1,$2,'privileged.read','http_route',$3,$4,$5)`,
		uuid.New(), actorID.String(), route, payload, ip)
	return err
}
