package ebb

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
)

// DefaultPath is where the ebb controller expects the endpoints by default.
const DefaultPath = "/ebb"

// Status is the body of GET {path}/status.
type Status struct {
	Connections int  `json:"connections"`
	Draining    bool `json:"draining"`
}

// DrainResult is the body of POST {path}/drain.
type DrainResult struct {
	Closed int `json:"closed"`
}

// Handler serves the endpoints the controller and preStop hook use:
//
//	GET  {prefix}/status        current connection count
//	POST {prefix}/drain?count=N close up to N connections with 1001
//	GET  {prefix}/wait          block until empty (use as the preStop hook)
//
// Serve it on a port that is not exposed outside the cluster.
func (d *Drainer) Handler(prefix string) http.Handler {
	prefix = strings.TrimSuffix(prefix, "/")
	mux := http.NewServeMux()

	mux.HandleFunc("GET "+prefix+"/status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, Status{Connections: d.Connections(), Draining: d.Draining()})
	})

	mux.HandleFunc("POST "+prefix+"/drain", func(w http.ResponseWriter, r *http.Request) {
		n, err := strconv.Atoi(r.URL.Query().Get("count"))
		if err != nil || n < 0 {
			http.Error(w, "count must be a non-negative integer", http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusOK, DrainResult{Closed: d.Drain(n)})
	})

	mux.HandleFunc("GET "+prefix+"/wait", func(w http.ResponseWriter, r *http.Request) {
		forced := d.Wait(r.Context())
		writeJSON(w, http.StatusOK, map[string]int{"forcedClose": forced})
	})

	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
