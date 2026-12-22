package connector

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

// Handler returns an HTTP/JSON handler exposing session management, health/stats,
// and pooled SQL query execution for auscultix / auscultix-web clients.
func (c *Connector) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", c.handleHealth)
	mux.HandleFunc("/v1/sessions", c.withAuth(c.handleSessions))
	mux.HandleFunc("/v1/sessions/", c.withAuth(c.handleSessionByID))
	mux.HandleFunc("/v1/query", c.withAuth(c.handleQuery))
	return mux
}

func (c *Connector) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if c.opts.AuthToken != "" {
			tok := r.Header.Get("X-Auth-Token")
			if tok == "" {
				auth := r.Header.Get("Authorization")
				if strings.HasPrefix(auth, "Bearer ") {
					tok = strings.TrimPrefix(auth, "Bearer ")
				}
			}
			if !tokenEqual(tok, c.opts.AuthToken) {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
		}
		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (c *Connector) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"engineVersion":  "0.3.0",
		"catalogVersion": 1,
		"stats":          c.Stats(),
	})
}

func (c *Connector) handleSessions(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{
			"sessions": c.ListSessions(),
			"stats":    c.Stats(),
		})
	case http.MethodPost:
		var req struct {
			ClientID     string            `json:"clientId"`
			ReadOnly     bool              `json:"readOnly"`
			DefaultTable string            `json:"defaultTable"`
			TTLSeconds   int               `json:"ttlSeconds"`
			Variables    map[string]string `json:"variables"`
		}
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&req)
		}
		var ttl time.Duration
		if req.TTLSeconds > 0 {
			ttl = time.Duration(req.TTLSeconds) * time.Second
		}
		s, err := c.CreateSession(SessionOptions{
			ClientID:     req.ClientID,
			ReadOnly:     req.ReadOnly,
			DefaultTable: req.DefaultTable,
			TTL:          ttl,
			Variables:    req.Variables,
		})
		if err != nil {
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusCreated, s)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (c *Connector) handleSessionByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/sessions/")
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "session id required"})
		return
	}
	switch r.Method {
	case http.MethodGet:
		s, err := c.GetSession(id)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s)
	case http.MethodDelete:
		if err := c.RevokeSession(id); err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"revoked": id})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (c *Connector) handleQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req struct {
		SessionID string `json:"sessionId"`
		ReadOnly  bool   `json:"readOnly"`
		SQL       string `json:"sql"`
		Params    []any  `json:"params"`
		All       bool   `json:"all"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if req.SessionID == "" {
		req.SessionID = r.Header.Get("X-Session-ID")
	}
	if strings.TrimSpace(req.SQL) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "sql is required"})
		return
	}

	conn, err := c.Connect(r.Context(), ConnectOptions{
		SessionID: req.SessionID,
		ReadOnly:  req.ReadOnly,
	})
	if err != nil {
		status := http.StatusServiceUnavailable
		if strings.Contains(err.Error(), "session") {
			status = http.StatusUnauthorized
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	defer conn.Close()

	if req.All {
		results, err := conn.ExecAllParams(r.Context(), req.SQL, req.Params)
		if err != nil {
			code := http.StatusBadRequest
			if strings.Contains(err.Error(), "read-only") {
				code = http.StatusForbidden
			}
			writeJSON(w, code, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"results": results})
		return
	}

	res, err := conn.ExecParams(r.Context(), req.SQL, req.Params...)
	if err != nil {
		code := http.StatusBadRequest
		if strings.Contains(err.Error(), "read-only") {
			code = http.StatusForbidden
		}
		writeJSON(w, code, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}
