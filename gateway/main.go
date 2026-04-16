package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
)

// ---------------------------------------------------------------------------
// Shared types
// ---------------------------------------------------------------------------

type OpenAIChatRequest struct {
	Model       string                   `json:"model"`
	Messages    []map[string]interface{} `json:"messages"`
	Stream      bool                     `json:"stream"`
	Temperature float64                  `json:"temperature,omitempty"`
	TopP        float64                  `json:"top_p,omitempty"`
	MaxTokens   int                      `json:"max_tokens,omitempty"`
}

type OpenAIChatResponse struct {
	ID      string                 `json:"id"`
	Object  string                 `json:"object"`
	Created int64                  `json:"created"`
	Model   string                 `json:"model"`
	Choices []OpenAIChatChoice     `json:"choices"`
	Usage   map[string]interface{} `json:"usage,omitempty"`
}

type OpenAIChatChoice struct {
	Index        int                    `json:"index"`
	Message      map[string]interface{} `json:"message,omitempty"`
	Delta        map[string]interface{} `json:"delta,omitempty"`
	FinishReason string                 `json:"finish_reason,omitempty"`
}

type BackendJobRequest struct {
	Model    string                   `json:"model"`
	Messages []map[string]interface{} `json:"messages,omitempty"`
	Options  map[string]interface{}   `json:"options,omitempty"`
}

type BackendJobResponse struct {
	JobID  string `json:"job_id"`
	Status string `json:"status"`
}

type BackendEventsResponse struct {
	Status string             `json:"status"`
	Chunks []BackendChunkData `json:"chunks"`
}

type BackendChunkData struct {
	Seq          int    `json:"seq"`
	Delta        string `json:"delta"`
	Done         bool   `json:"done"`
	FinishReason string `json:"finish_reason,omitempty"`
	Error        string `json:"error,omitempty"`
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

type Config struct {
	// Mode: "proxy" (classic) or "reverse" (worker pulls from gateway)
	GatewayMode string

	// proxy mode
	BackendURL         string
	PollIntervalMS     int
	RetryBackoffInitMS int
	RetryBackoffMaxMS  int

	// shared
	JobTimeoutMS   int
	APIKeyRequired bool
	APIKey         string

	// reverse mode – token that workers must present
	WorkerToken string
}

func LoadConfig() *Config {
	return &Config{
		GatewayMode:        getEnv("GATEWAY_MODE", "proxy"),
		BackendURL:         getEnv("BACKEND_PROXY_URL", "http://localhost:5345"),
		PollIntervalMS:     getEnvInt("POLL_INTERVAL_MS", 500),
		RetryBackoffInitMS: getEnvInt("RETRY_BACKOFF_INIT_MS", 1000),
		RetryBackoffMaxMS:  getEnvInt("RETRY_BACKOFF_MAX_MS", 30000),
		JobTimeoutMS:       getEnvInt("JOB_TIMEOUT_MS", 1800000),
		APIKeyRequired:     getEnv("OPENAI_API_KEY_REQUIRED", "false") == "true",
		APIKey:             getEnv("OPENAI_API_KEY", ""),
		WorkerToken:        getEnv("WORKER_TOKEN", ""),
	}
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if val := os.Getenv(key); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			return i
		}
	}
	return defaultVal
}

// ---------------------------------------------------------------------------
// Reverse mode: in-memory job store
// ---------------------------------------------------------------------------

// ReverseJob is an in-flight job waiting for a worker to pick it up and
// stream chunks back.
type ReverseJob struct {
	ID       string                   `json:"job_id"`
	Model    string                   `json:"model"`
	Messages []map[string]interface{} `json:"messages,omitempty"`
	Options  map[string]interface{}   `json:"options,omitempty"`

	chunks chan BackendChunkData
	cancel context.CancelFunc
}

type ReverseStore struct {
	mu      sync.RWMutex
	jobs    map[string]*ReverseJob
	pending chan string // job IDs ready to be picked up
}

func NewReverseStore() *ReverseStore {
	return &ReverseStore{
		jobs:    make(map[string]*ReverseJob),
		pending: make(chan string, 256),
	}
}

func (rs *ReverseStore) create(req BackendJobRequest, cancel context.CancelFunc) *ReverseJob {
	job := &ReverseJob{
		ID:       uuid.New().String(),
		Model:    req.Model,
		Messages: req.Messages,
		Options:  req.Options,
		chunks:   make(chan BackendChunkData, 2048),
		cancel:   cancel,
	}
	rs.mu.Lock()
	rs.jobs[job.ID] = job
	rs.mu.Unlock()

	select {
	case rs.pending <- job.ID:
		rs.mu.RLock()
		queueDepth := len(rs.pending)
		activeJobs := len(rs.jobs)
		rs.mu.RUnlock()
		log.Printf("[STORE] job queued job_id=%s model=%s messages=%d queue_depth=%d active_jobs=%d",
			job.ID, req.Model, len(req.Messages), queueDepth, activeJobs)
	default:
		log.Printf("[STORE] ERROR pending buffer full, job orphaned job_id=%s model=%s", job.ID, req.Model)
	}
	return job
}

func (rs *ReverseStore) get(id string) *ReverseJob {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	return rs.jobs[id]
}

func (rs *ReverseStore) delete(id string) {
	rs.mu.Lock()
	if job, ok := rs.jobs[id]; ok {
		job.cancel()
		close(job.chunks)
		delete(rs.jobs, id)
		log.Printf("[STORE] job deleted job_id=%s remaining_jobs=%d", id, len(rs.jobs))
	}
	rs.mu.Unlock()
}

func (rs *ReverseStore) addChunk(id string, chunk BackendChunkData) error {
	rs.mu.RLock()
	job := rs.jobs[id]
	rs.mu.RUnlock()
	if job == nil {
		log.Printf("[STORE] addChunk: job not found job_id=%s seq=%d done=%v (job may have been deleted)", id, chunk.Seq, chunk.Done)
		return fmt.Errorf("job not found")
	}
	bufLen := len(job.chunks)
	bufCap := cap(job.chunks)
	select {
	case job.chunks <- chunk:
		if chunk.Seq <= 3 || chunk.Done || chunk.Seq%50 == 0 {
			log.Printf("[STORE] chunk buffered job_id=%s seq=%d done=%v finish_reason=%q buf=%d/%d",
				id, chunk.Seq, chunk.Done, chunk.FinishReason, bufLen+1, bufCap)
		}
	default:
		log.Printf("[STORE] chunk buffer FULL job_id=%s seq=%d buf=%d/%d", id, chunk.Seq, bufLen, bufCap)
		return fmt.Errorf("chunk buffer full")
	}
	return nil
}

// ---------------------------------------------------------------------------
// Gateway server
// ---------------------------------------------------------------------------

type GatewayServer struct {
	config       *Config
	httpClient   *http.Client
	reverseStore *ReverseStore // non-nil only in reverse mode
}

func NewGatewayServer(cfg *Config) *GatewayServer {
	s := &GatewayServer{
		config: cfg,
		httpClient: &http.Client{
			Timeout: time.Duration(cfg.JobTimeoutMS) * time.Millisecond,
		},
	}
	if cfg.GatewayMode == "reverse" {
		s.reverseStore = NewReverseStore()
	}
	return s
}

// ---------------------------------------------------------------------------
// Auth helpers
// ---------------------------------------------------------------------------

func (s *GatewayServer) validateClientAuth(r *http.Request) error {
	if !s.config.APIKeyRequired {
		return nil
	}
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if token != s.config.APIKey {
		return fmt.Errorf("invalid api key")
	}
	return nil
}

func (s *GatewayServer) validateWorkerAuth(r *http.Request) bool {
	if s.config.WorkerToken == "" {
		return true // no auth configured
	}
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	return token == s.config.WorkerToken
}

// ---------------------------------------------------------------------------
// OpenAI-compatible client endpoints
// ---------------------------------------------------------------------------

func (s *GatewayServer) ChatCompletions(w http.ResponseWriter, r *http.Request) {
	if err := s.validateClientAuth(r); err != nil {
		s.writeError(w, err.Error(), http.StatusUnauthorized)
		return
	}

	var req OpenAIChatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, err.Error(), http.StatusBadRequest)
		return
	}

	log.Printf("[REQUEST] POST /v1/chat/completions model=%s stream=%v messages=%d client=%s mode=%s",
		req.Model, req.Stream, len(req.Messages), r.RemoteAddr, s.config.GatewayMode)

	if s.config.GatewayMode == "reverse" {
		if req.Stream {
			s.handleReverseStreamingChat(w, r, req)
		} else {
			s.handleReverseNonStreamingChat(w, r, req)
		}
		return
	}

	// proxy mode (classic)
	if req.Stream {
		s.handleStreamingChat(w, r, req)
	} else {
		s.handleNonStreamingChat(w, r, req)
	}
}

func (s *GatewayServer) Models(w http.ResponseWriter, r *http.Request) {
	if err := s.validateClientAuth(r); err != nil {
		s.writeError(w, err.Error(), http.StatusUnauthorized)
		return
	}

	// TO-DO
	models := map[string]interface{}{
		"object": "list",
		"data": []map[string]interface{}{
			{"id": "gpt-oss:20b", "object": "model", "created": time.Now().Unix(), "owned_by": "ollama"},
			{"id": "gpt-oss:120b", "object": "model", "created": time.Now().Unix(), "owned_by": "ollama"},
			{"id": "glm47", "object": "model", "created": time.Now().Unix(), "owned_by": "ollama"},
			{"id": "glm-4.7-flash", "object": "model", "created": time.Now().Unix(), "owned_by": "ollama"},
		},
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(models)
}

// ---------------------------------------------------------------------------
// Proxy mode (classic) – worker has a public IP
// ---------------------------------------------------------------------------

type RateLimitError struct{ Message string }

func (e *RateLimitError) Error() string { return e.Message }

func (s *GatewayServer) createBackendJob(req OpenAIChatRequest) (string, error) {
	options := s.buildOptions(req)
	backendReq := BackendJobRequest{Model: req.Model, Messages: req.Messages, Options: options}

	payload, err := json.Marshal(backendReq)
	if err != nil {
		return "", err
	}

	resp, err := http.Post(s.config.BackendURL+"/jobs", "application/json", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests {
		body, _ := io.ReadAll(resp.Body)
		return "", &RateLimitError{Message: string(body)}
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("backend error: %s", string(body))
	}

	var jobResp BackendJobResponse
	if err := json.NewDecoder(resp.Body).Decode(&jobResp); err != nil {
		return "", err
	}
	return jobResp.JobID, nil
}

func (s *GatewayServer) buildOptions(req OpenAIChatRequest) map[string]interface{} {
	opts := make(map[string]interface{})
	if req.Temperature != 0 {
		opts["temperature"] = req.Temperature
	}
	if req.TopP != 0 {
		opts["top_p"] = req.TopP
	}
	if req.MaxTokens != 0 {
		opts["num_predict"] = req.MaxTokens
	}
	return opts
}

func (s *GatewayServer) pollBackendEvents(ctx context.Context, jobID string, lastSeq int) (*BackendEventsResponse, error) {
	url := fmt.Sprintf("%s/jobs/%s/events?from_seq=%d", s.config.BackendURL, jobID, lastSeq)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("backend status: %d", resp.StatusCode)
	}

	var eventsResp BackendEventsResponse
	if err := json.NewDecoder(resp.Body).Decode(&eventsResp); err != nil {
		return nil, err
	}
	return &eventsResp, nil
}

func (s *GatewayServer) handleStreamingChat(w http.ResponseWriter, r *http.Request, req OpenAIChatRequest) {
	jobID, err := s.createBackendJob(req)
	if err != nil {
		if _, ok := err.(*RateLimitError); ok {
			s.writeError(w, "Service overloaded. Please try again later.", http.StatusTooManyRequests)
			return
		}
		s.writeError(w, fmt.Sprintf("failed to create job: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, ok := w.(http.Flusher)
	if !ok {
		s.writeError(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(s.config.JobTimeoutMS)*time.Millisecond)
	defer cancel()

	chatID := fmt.Sprintf("chatcmpl-%s", uuid.New().String())
	lastSeq := -1
	retryDelay := s.config.RetryBackoffInitMS
	created := time.Now().Unix()

	for {
		select {
		case <-ctx.Done():
			s.writeSSEError(w, "timeout exceeded")
			flusher.Flush()
			return
		default:
		}

		events, err := s.pollBackendEvents(ctx, jobID, lastSeq)
		if err != nil {
			log.Printf("Poll error for job %s: %v", jobID, err)
			time.Sleep(time.Duration(retryDelay) * time.Millisecond)
			retryDelay = minInt(retryDelay*2, s.config.RetryBackoffMaxMS)
			continue
		}
		retryDelay = s.config.RetryBackoffInitMS

		for _, chunk := range events.Chunks {
			if chunk.Seq <= lastSeq {
				continue
			}
			lastSeq = chunk.Seq

			if chunk.Error != "" {
				s.writeSSEError(w, chunk.Error)
				flusher.Flush()
				return
			}

			delta := map[string]interface{}{}
			if chunk.Delta != "" {
				delta["content"] = chunk.Delta
			} else if chunk.Done {
				delta["content"] = ""
			}

			sseData := OpenAIChatResponse{
				ID: chatID, Object: "chat.completion.chunk",
				Created: created, Model: req.Model,
				Choices: []OpenAIChatChoice{{Index: 0, Delta: delta, FinishReason: chunk.FinishReason}},
			}
			data, _ := json.Marshal(sseData)
			fmt.Fprintf(w, "data: %s\n\n", string(data))
			flusher.Flush()

			if chunk.Done {
				fmt.Fprintf(w, "data: [DONE]\n\n")
				flusher.Flush()
				return
			}
		}

		if events.Status == "completed" || events.Status == "failed" || events.Status == "cancelled" {
			if events.Status != "completed" {
				s.writeSSEError(w, fmt.Sprintf("job %s", events.Status))
			} else {
				fmt.Fprintf(w, "data: [DONE]\n\n")
			}
			flusher.Flush()
			return
		}

		time.Sleep(time.Duration(s.config.PollIntervalMS) * time.Millisecond)
	}
}

func (s *GatewayServer) handleNonStreamingChat(w http.ResponseWriter, r *http.Request, req OpenAIChatRequest) {
	jobID, err := s.createBackendJob(req)
	if err != nil {
		if _, ok := err.(*RateLimitError); ok {
			s.writeError(w, "Service overloaded. Please try again later.", http.StatusTooManyRequests)
			return
		}
		s.writeError(w, fmt.Sprintf("failed to create job: %v", err), http.StatusInternalServerError)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(s.config.JobTimeoutMS)*time.Millisecond)
	defer cancel()

	lastSeq := -1
	retryDelay := s.config.RetryBackoffInitMS
	var fullContent strings.Builder
	var finishReason string

	for {
		select {
		case <-ctx.Done():
			s.writeError(w, "timeout exceeded", http.StatusGatewayTimeout)
			return
		default:
		}

		events, err := s.pollBackendEvents(ctx, jobID, lastSeq)
		if err != nil {
			log.Printf("Poll error for job %s: %v", jobID, err)
			time.Sleep(time.Duration(retryDelay) * time.Millisecond)
			retryDelay = minInt(retryDelay*2, s.config.RetryBackoffMaxMS)
			continue
		}
		retryDelay = s.config.RetryBackoffInitMS

		for _, chunk := range events.Chunks {
			if chunk.Seq <= lastSeq {
				continue
			}
			lastSeq = chunk.Seq

			if chunk.Error != "" {
				s.writeError(w, chunk.Error, http.StatusInternalServerError)
				return
			}
			fullContent.WriteString(chunk.Delta)
			if chunk.Done {
				finishReason = chunk.FinishReason
				break
			}
		}

		if events.Status == "completed" {
			resp := OpenAIChatResponse{
				ID: fmt.Sprintf("chatcmpl-%s", uuid.New().String()), Object: "chat.completion",
				Created: time.Now().Unix(), Model: req.Model,
				Choices: []OpenAIChatChoice{{
					Index:        0,
					Message:      map[string]interface{}{"role": "assistant", "content": fullContent.String()},
					FinishReason: finishReason,
				}},
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(resp)
			return
		}

		if events.Status == "failed" || events.Status == "cancelled" {
			s.writeError(w, fmt.Sprintf("job %s", events.Status), http.StatusInternalServerError)
			return
		}

		time.Sleep(time.Duration(s.config.PollIntervalMS) * time.Millisecond)
	}
}

func (s *GatewayServer) BackendStats(w http.ResponseWriter, r *http.Request) {
	if err := s.validateClientAuth(r); err != nil {
		s.writeError(w, err.Error(), http.StatusUnauthorized)
		return
	}

	if s.config.GatewayMode == "reverse" {
		s.reverseStore.mu.RLock()
		count := len(s.reverseStore.jobs)
		pending := len(s.reverseStore.pending)
		s.reverseStore.mu.RUnlock()

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"mode":    "reverse",
			"active":  count,
			"pending": pending,
		})
		return
	}

	resp, err := http.Get(s.config.BackendURL + "/stats")
	if err != nil {
		s.writeError(w, fmt.Sprintf("failed to get backend stats: %v", err), http.StatusInternalServerError)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		s.writeError(w, "backend stats unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	io.Copy(w, resp.Body)
}

// ---------------------------------------------------------------------------
// Reverse mode – worker-facing endpoints
// ---------------------------------------------------------------------------

// WorkerPoll handles GET /worker/poll
// Worker calls this in a long-poll loop. Gateway blocks until a job is
// available (up to 30 s) then returns the job payload for the worker to
// process. Returns 204 No Content when the poll times out without a job.
func (s *GatewayServer) WorkerPoll(w http.ResponseWriter, r *http.Request) {
	if !s.validateWorkerAuth(r) {
		log.Printf("[WORKER-POLL] unauthorized from %s", r.RemoteAddr)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	pollStart := time.Now()
	log.Printf("[WORKER-POLL] worker connected from %s pending=%d", r.RemoteAddr, len(s.reverseStore.pending))

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	select {
	case jobID := <-s.reverseStore.pending:
		job := s.reverseStore.get(jobID)
		if job == nil {
			log.Printf("[WORKER-POLL] job %s was cancelled before pickup", jobID)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		log.Printf("[WORKER-POLL] dispatching job_id=%s model=%s to worker %s (waited %.1fs)",
			job.ID, job.Model, r.RemoteAddr, time.Since(pollStart).Seconds())
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(job)

	case <-ctx.Done():
		log.Printf("[WORKER-POLL] timeout (30s), no jobs, returning 204 to worker %s", r.RemoteAddr)
		w.WriteHeader(http.StatusNoContent)
	}
}

// WorkerSendChunk handles POST /worker/jobs/{job_id}/chunk
// Worker sends one or more chunks. The final chunk must have Done=true.
func (s *GatewayServer) WorkerSendChunk(w http.ResponseWriter, r *http.Request) {
	if !s.validateWorkerAuth(r) {
		log.Printf("[WORKER-CHUNK] unauthorized from %s", r.RemoteAddr)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	jobID := mux.Vars(r)["job_id"]

	var chunk BackendChunkData
	if err := json.NewDecoder(r.Body).Decode(&chunk); err != nil {
		log.Printf("[WORKER-CHUNK] bad request job_id=%s: %v", jobID, err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := s.reverseStore.addChunk(jobID, chunk); err != nil {
		log.Printf("[WORKER-CHUNK] addChunk failed job_id=%s seq=%d: %v", jobID, chunk.Seq, err)
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusOK)
}

// ---------------------------------------------------------------------------
// Reverse mode – client-facing chat handlers
// ---------------------------------------------------------------------------

func (s *GatewayServer) handleReverseStreamingChat(w http.ResponseWriter, r *http.Request, req OpenAIChatRequest) {
	reqStart := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(s.config.JobTimeoutMS)*time.Millisecond)
	defer cancel()

	backendReq := BackendJobRequest{
		Model:    req.Model,
		Messages: req.Messages,
		Options:  s.buildOptions(req),
	}

	job := s.reverseStore.create(backendReq, cancel)
	log.Printf("[STREAM] request accepted job_id=%s model=%s messages=%d client=%s",
		job.ID, req.Model, len(req.Messages), r.RemoteAddr)
	defer s.reverseStore.delete(job.ID)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, ok := w.(http.Flusher)
	if !ok {
		s.writeError(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	chatID := fmt.Sprintf("chatcmpl-%s", uuid.New().String())
	created := time.Now().Unix()
	chunksForwarded := 0
	firstChunkAt := time.Duration(0)

	// Send SSE keepalive comments every 15 s so nginx/proxies don't 504
	// while waiting for the worker to pick up the job or load the model.
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("[STREAM] TIMEOUT/DISCONNECT job_id=%s chunks_forwarded=%d elapsed=%s",
				job.ID, chunksForwarded, time.Since(reqStart).Round(time.Millisecond))
			s.writeSSEError(w, "timeout or client disconnected")
			flusher.Flush()
			return

		case <-heartbeat.C:
			fmt.Fprintf(w, ": keepalive\n\n")
			flusher.Flush()

		case chunk, ok := <-job.chunks:
			if !ok {
				log.Printf("[STREAM] channel closed job_id=%s chunks_forwarded=%d", job.ID, chunksForwarded)
				return
			}

			// Seq<=0 are worker keepalive probes — don't forward to client.
			if chunk.Seq <= 0 {
				continue
			}

			if chunk.Error != "" {
				log.Printf("[STREAM] error chunk job_id=%s seq=%d err=%q", job.ID, chunk.Seq, chunk.Error)
				s.writeSSEError(w, chunk.Error)
				flusher.Flush()
				return
			}

			chunksForwarded++
			if chunksForwarded == 1 {
				firstChunkAt = time.Since(reqStart)
				log.Printf("[STREAM] first chunk job_id=%s ttfc=%s", job.ID, firstChunkAt.Round(time.Millisecond))
			}

			delta := map[string]interface{}{}
			if chunk.Delta != "" {
				delta["content"] = chunk.Delta
			} else if chunk.Done {
				delta["content"] = ""
			}

			sseData := OpenAIChatResponse{
				ID: chatID, Object: "chat.completion.chunk",
				Created: created, Model: req.Model,
				Choices: []OpenAIChatChoice{{Index: 0, Delta: delta, FinishReason: chunk.FinishReason}},
			}
			data, _ := json.Marshal(sseData)
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()

			if chunk.Done {
				fmt.Fprintf(w, "data: [DONE]\n\n")
				flusher.Flush()
				log.Printf("[STREAM] completed job_id=%s chunks_forwarded=%d ttfc=%s total=%s",
					job.ID, chunksForwarded, firstChunkAt.Round(time.Millisecond), time.Since(reqStart).Round(time.Millisecond))
				return
			}
		}
	}
}

func (s *GatewayServer) handleReverseNonStreamingChat(w http.ResponseWriter, r *http.Request, req OpenAIChatRequest) {
	reqStart := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(s.config.JobTimeoutMS)*time.Millisecond)
	defer cancel()

	backendReq := BackendJobRequest{
		Model:    req.Model,
		Messages: req.Messages,
		Options:  s.buildOptions(req),
	}

	job := s.reverseStore.create(backendReq, cancel)
	log.Printf("[NOSTREAM] request accepted job_id=%s model=%s messages=%d client=%s",
		job.ID, req.Model, len(req.Messages), r.RemoteAddr)
	defer s.reverseStore.delete(job.ID)

	var fullContent strings.Builder
	var finishReason string
	chunksReceived := 0

	for {
		select {
		case <-ctx.Done():
			log.Printf("[NOSTREAM] TIMEOUT/DISCONNECT job_id=%s chunks=%d elapsed=%s",
				job.ID, chunksReceived, time.Since(reqStart).Round(time.Millisecond))
			s.writeError(w, "timeout or client disconnected", http.StatusGatewayTimeout)
			return

		case chunk, ok := <-job.chunks:
			if !ok {
				log.Printf("[NOSTREAM] channel closed job_id=%s chunks=%d", job.ID, chunksReceived)
				s.writeError(w, "worker disconnected", http.StatusServiceUnavailable)
				return
			}

			if chunk.Error != "" {
				log.Printf("[NOSTREAM] error chunk job_id=%s seq=%d err=%q", job.ID, chunk.Seq, chunk.Error)
				s.writeError(w, chunk.Error, http.StatusInternalServerError)
				return
			}

			chunksReceived++
			fullContent.WriteString(chunk.Delta)

			if chunk.Done {
				finishReason = chunk.FinishReason
				log.Printf("[NOSTREAM] completed job_id=%s chunks=%d content_len=%d finish_reason=%q total=%s",
					job.ID, chunksReceived, fullContent.Len(), finishReason, time.Since(reqStart).Round(time.Millisecond))
				resp := OpenAIChatResponse{
					ID: fmt.Sprintf("chatcmpl-%s", uuid.New().String()), Object: "chat.completion",
					Created: time.Now().Unix(), Model: req.Model,
					Choices: []OpenAIChatChoice{{
						Index:        0,
						Message:      map[string]interface{}{"role": "assistant", "content": fullContent.String()},
						FinishReason: finishReason,
					}},
				}
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(resp)
				return
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Response helpers
// ---------------------------------------------------------------------------

func (s *GatewayServer) writeError(w http.ResponseWriter, message string, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"error": map[string]interface{}{
			"message": message,
			"type":    "server_error",
			"code":    statusCode,
		},
	})
}

func (s *GatewayServer) writeSSEError(w http.ResponseWriter, message string) {
	errData := map[string]interface{}{
		"error": map[string]interface{}{"message": message, "type": "server_error"},
	}
	data, _ := json.Marshal(errData)
	fmt.Fprintf(w, "data: %s\n\n", data)
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

func main() {
	cfg := LoadConfig()
	server := NewGatewayServer(cfg)

	r := mux.NewRouter()

	// Client-facing (OpenAI-compatible)
	r.HandleFunc("/v1/chat/completions", server.ChatCompletions).Methods("POST")
	r.HandleFunc("/v1/models", server.Models).Methods("GET")
	r.HandleFunc("/v1/stats", server.BackendStats).Methods("GET")

	// Worker-facing (reverse mode only)
	if cfg.GatewayMode == "reverse" {
		r.HandleFunc("/worker/poll", server.WorkerPoll).Methods("GET")
		r.HandleFunc("/worker/jobs/{job_id}/chunk", server.WorkerSendChunk).Methods("POST")
		log.Printf("Reverse mode enabled – workers connect to this gateway")
	}

	r.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}).Methods("GET")

	port := getEnv("PORT", "8080")
	log.Printf("Gateway listening on :%s (mode: %s)", port, cfg.GatewayMode)
	log.Fatal(http.ListenAndServe(":"+port, r))
}
