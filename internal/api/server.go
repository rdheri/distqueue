// Package api implements the coordinator's HTTP/JSON surface. Every coordinator
// serves the full API (not just the leader): enqueue, lease, ack, and nack all
// route straight to Postgres, which serializes them safely from any node. Only
// the background sweeper/stats loops are leader-only (see package coordinator).
// This means the API horizontally scales and survives the leader dying without
// any request-routing changes on the client side.
package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/distqueue/distqueue/internal/coordinator"
	"github.com/distqueue/distqueue/internal/metrics"
	"github.com/distqueue/distqueue/internal/model"
	"github.com/distqueue/distqueue/internal/store"
)

// Server holds dependencies for the HTTP handlers.
type Server struct {
	Coord *coordinator.Coordinator
	Store *store.Store
	Log   *slog.Logger
}

// Routes builds the http.Handler with all endpoints registered. We use the
// stdlib ServeMux with Go 1.22 method+path patterns to avoid a router dep.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /api/v1/jobs", s.handleSubmit)
	mux.HandleFunc("GET /api/v1/jobs/{id}", s.handleGetJob)
	mux.HandleFunc("GET /api/v1/jobs", s.handleLookup) // ?idempotency_key=...
	mux.HandleFunc("POST /api/v1/lease", s.handleLease)
	mux.HandleFunc("POST /api/v1/ack", s.handleAck)
	mux.HandleFunc("POST /api/v1/nack", s.handleNack)
	mux.HandleFunc("GET /api/v1/stats", s.handleStats)
	mux.HandleFunc("GET /api/v1/dlq", s.handleDLQ)
	mux.HandleFunc("POST /api/v1/dlq/{id}/requeue", s.handleDLQRequeue)
	mux.HandleFunc("GET /api/v1/cluster", s.handleCluster)

	// Liveness vs readiness are distinct: liveness is "process is up"; readiness
	// is "this node can serve" (Postgres reachable). Load balancers/k8s use
	// readiness to route, so a node with a dead DB connection sheds traffic.
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)

	mux.Handle("GET /metrics", promhttp.Handler())

	return s.logMiddleware(mux)
}

// ---- handlers -------------------------------------------------------------

func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var req model.SubmitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	// Backpressure check FIRST: if we're overloaded we reject before doing any
	// DB work, so backpressure actually relieves load rather than adding to it.
	if s.Coord.ShouldBackpressure() {
		metrics.BackpressureRejections.Inc()
		w.Header().Set("Retry-After", "1") // seconds; hint the client to back off
		writeErr(w, http.StatusTooManyRequests, "queue overloaded, retry later")
		return
	}
	// If the caller omitted an idempotency key, generate one. This means they
	// opted out of dedup (each submit is unique). Callers that need
	// exactly-once side effects MUST supply a stable key.
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = uuid.NewString()
	}

	job, created, err := s.Store.Enqueue(r.Context(), req)
	if err != nil {
		s.Log.Error("enqueue failed", "err", err)
		writeErr(w, http.StatusInternalServerError, "enqueue failed")
		return
	}
	if created {
		metrics.JobsSubmitted.Inc()
		writeJSON(w, http.StatusCreated, job)
	} else {
		metrics.JobsDeduped.Inc()
		// 200 (not 201): the request was understood and is idempotent; we did
		// not create a new resource. The body is the pre-existing job.
		writeJSON(w, http.StatusOK, job)
	}
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid job id")
		return
	}
	job, err := s.Store.GetByID(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "lookup failed")
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleLookup(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("idempotency_key")
	if key == "" {
		writeErr(w, http.StatusBadRequest, "idempotency_key query param required")
		return
	}
	job, err := s.Store.GetByIdempotencyKey(r.Context(), key)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "lookup failed")
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleLease(w http.ResponseWriter, r *http.Request) {
	var req model.LeaseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if req.WorkerID == "" {
		writeErr(w, http.StatusBadRequest, "worker_id required")
		return
	}
	if req.Queue == "" {
		req.Queue = "default"
	}
	if req.MaxJobs <= 0 {
		req.MaxJobs = 1
	}
	vis := time.Duration(req.VisibilityTimeoutSeconds) * time.Second
	if vis <= 0 {
		vis = 30 * time.Second
	}

	jobs, err := s.Store.Lease(r.Context(), req.Queue, req.WorkerID, req.MaxJobs, vis)
	if err != nil {
		s.Log.Error("lease failed", "err", err)
		writeErr(w, http.StatusInternalServerError, "lease failed")
		return
	}
	metrics.JobsLeased.Add(float64(len(jobs)))
	// 200 with an empty array is normal (queue empty) — workers long-poll.
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) handleAck(w http.ResponseWriter, r *http.Request) {
	var req model.AckRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if req.WorkerID == "" {
		writeErr(w, http.StatusBadRequest, "worker_id required")
		return
	}
	// We need created_at to record end-to-end latency, and we need it even if
	// the ack is fenced out, so fetch first. (One extra read; acceptable.)
	job, err := s.Store.GetByID(r.Context(), req.JobID)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "lookup failed")
		return
	}

	ok, err := s.Store.Ack(r.Context(), req.JobID, req.WorkerID, req.Result)
	if err != nil {
		s.Log.Error("ack failed", "err", err)
		writeErr(w, http.StatusInternalServerError, "ack failed")
		return
	}
	if !ok {
		// Lease was lost (visibility timeout fired, another worker owns it).
		// 409 Conflict tells the worker its ack was rejected; the job will be
		// re-run by the new owner, and idempotency keeps the side effect once.
		writeJSON(w, http.StatusConflict, map[string]any{"acked": false, "reason": "lease lost"})
		return
	}
	metrics.JobsCompleted.WithLabelValues("succeeded").Inc()
	metrics.JobDuration.Observe(time.Since(job.CreatedAt).Seconds())
	writeJSON(w, http.StatusOK, map[string]any{"acked": true})
}

func (s *Server) handleNack(w http.ResponseWriter, r *http.Request) {
	var req model.NackRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if req.WorkerID == "" {
		writeErr(w, http.StatusBadRequest, "worker_id required")
		return
	}
	job, err := s.Store.GetByID(r.Context(), req.JobID)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "lookup failed")
		return
	}
	// Backoff is computed from attempts already spent (incremented at lease).
	backoff := coordinator.Backoff(job.Attempts)
	res, err := s.Store.Nack(r.Context(), req.JobID, req.WorkerID, req.Error, backoff)
	if err != nil {
		s.Log.Error("nack failed", "err", err)
		writeErr(w, http.StatusInternalServerError, "nack failed")
		return
	}
	if !res.Applied {
		writeJSON(w, http.StatusConflict, map[string]any{"nacked": false, "reason": "lease lost"})
		return
	}
	if res.DeadLetter {
		metrics.JobsDeadLettered.Inc()
		metrics.JobsCompleted.WithLabelValues("dead").Inc()
		writeJSON(w, http.StatusOK, map[string]any{"nacked": true, "dead_letter": true})
		return
	}
	metrics.JobsRetried.Inc()
	metrics.JobsCompleted.WithLabelValues("retried").Inc()
	writeJSON(w, http.StatusOK, map[string]any{
		"nacked":          true,
		"dead_letter":     false,
		"next_visible_at": res.NextVisibleAt,
	})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	st, err := s.Store.Stats(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "stats failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"live":              st,
		"replicated":        s.Coord.Node.FSM.GetStats(),
		"requeued_lifetime": s.Coord.Node.FSM.RequeuedTotal(),
	})
}

func (s *Server) handleDLQ(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	jobs, err := s.Store.ListDead(r.Context(), limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "dlq query failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) handleDLQRequeue(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid job id")
		return
	}
	ok, err := s.Store.RequeueDead(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "requeue failed")
		return
	}
	if !ok {
		writeErr(w, http.StatusNotFound, "no dead job with that id")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"requeued": true})
}

// handleCluster exposes Raft topology so operators (and the chaos script) can
// discover the current leader to target it for a kill.
func (s *Server) handleCluster(w http.ResponseWriter, r *http.Request) {
	servers, err := s.Coord.Node.Servers()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "raft config unavailable")
		return
	}
	members := make([]map[string]string, 0, len(servers))
	for _, sv := range servers {
		members = append(members, map[string]string{
			"id":      string(sv.ID),
			"address": string(sv.Address),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"is_leader":      s.Coord.Node.IsLeader(),
		"leader_address": s.Coord.Node.LeaderAddress(),
		"members":        members,
		"raft":           s.Coord.Node.Stats(),
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	// Ready iff Postgres responds. Raft leadership is NOT required for readiness
	// because followers serve the full API.
	if _, err := s.Store.PendingDepth(r.Context()); err != nil {
		writeErr(w, http.StatusServiceUnavailable, "postgres unreachable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// ---- helpers --------------------------------------------------------------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// logMiddleware logs method, path, status, and latency. statusRecorder wraps the
// ResponseWriter to capture the code we wrote.
func (s *Server) logMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Skip metrics scrapes from the access log — they'd drown out real reqs.
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.Log.Debug("http", "method", r.Method, "path", r.URL.Path,
			"status", rec.code, "dur_ms", time.Since(start).Milliseconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}
