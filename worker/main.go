package main

import (
	"bufio"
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

	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
)

// ---------------------------------------------------------------------------
// Shared types
// ---------------------------------------------------------------------------

type JobStatus string

const (
	StatusQueued    JobStatus = "queued"
	StatusRunning   JobStatus = "running"
	StatusCompleted JobStatus = "completed"
	StatusFailed    JobStatus = "failed"
	StatusCancelled JobStatus = "cancelled"
)

type JobRequest struct {
	Model    string                   `json:"model"`
	Messages []map[string]interface{} `json:"messages,omitempty"`
	Prompt   string                   `json:"prompt,omitempty"`
	Options  map[string]interface{}   `json:"options,omitempty"`
}

type JobResponse struct {
	JobID  string    `json:"job_id"`
	Status JobStatus `json:"status"`
}

type ChunkData struct {
	Seq          int    `json:"seq"`
	Delta        string `json:"delta"`
	Done         bool   `json:"done"`
	FinishReason string `json:"finish_reason,omitempty"`
	Error        string `json:"error,omitempty"`
}

type EventsResponse struct {
	Status JobStatus   `json:"status"`
	Chunks []ChunkData `json:"chunks"`
}

type StatusResponse struct {
	Status      JobStatus `json:"status"`
	CreatedAt   string    `json:"created_at"`
	CompletedAt string    `json:"completed_at,omitempty"`
	Error       string    `json:"error,omitempty"`
}

type JobMeta struct {
	Status      JobStatus `json:"status"`
	Model       string    `json:"model"`
	CreatedAt   string    `json:"created_at"`
	CompletedAt string    `json:"completed_at,omitempty"`
	Error       string    `json:"error,omitempty"`
}

// StreamChunk covers both Ollama native and OpenAI-compatible streaming payloads.
type StreamChunk struct {
	Model     string `json:"model"`
	CreatedAt string `json:"created_at"`

	// Ollama-native fields
	Message struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"message"`
	Response    string `json:"response,omitempty"`
	Done        bool   `json:"done"`
	DoneReason  string `json:"done_reason,omitempty"`
	FinishError string `json:"error,omitempty"`

	// OpenAI-compatible fields
	Choices []struct {
		Delta struct {
			Content string `json:"content,omitempty"`
			Role    string `json:"role,omitempty"`
		} `json:"delta,omitempty"`
		Message struct {
			Content string `json:"content,omitempty"`
			Role    string `json:"role,omitempty"`
		} `json:"message,omitempty"`
		FinishReason string `json:"finish_reason,omitempty"`
	} `json:"choices,omitempty"`

	TotalDuration      int64 `json:"total_duration,omitempty"`
	LoadDuration       int64 `json:"load_duration,omitempty"`
	PromptEvalCount    int   `json:"prompt_eval_count,omitempty"`
	PromptEvalDuration int64 `json:"prompt_eval_duration,omitempty"`
	EvalCount          int   `json:"eval_count,omitempty"`
	EvalDuration       int64 `json:"eval_duration,omitempty"`
}

// BackendType selects which LLM server format the worker uses.
type BackendType string

const (
	BackendOllama   BackendType = "ollama"   // Ollama native API (/api/chat, NDJSON)
	BackendOpenAI   BackendType = "openai"   // OpenAI-compat SSE (/v1/chat/completions)
	BackendLMStudio BackendType = "lm-studio" // alias for openai (LM Studio)
	BackendLiteLLM  BackendType = "litellm"  // alias for openai (LiteLLM)
)

// ---------------------------------------------------------------------------
// Backend inference helper
// ---------------------------------------------------------------------------

// InferenceConfig holds connection settings for the LLM backend.
type InferenceConfig struct {
	Type    BackendType
	BaseURL string
	APIKey  string // optional, for LiteLLM / LM Studio auth
}

func (ic *InferenceConfig) isOpenAICompat() bool {
	return ic.Type == BackendOpenAI || ic.Type == BackendLMStudio || ic.Type == BackendLiteLLM
}

// StreamResponse calls the LLM backend and invokes onChunk for every token.
// onChunk(delta, done, finishReason, err)
func (ic *InferenceConfig) StreamResponse(
	ctx context.Context,
	model string,
	messages []map[string]interface{},
	options map[string]interface{},
	onChunk func(delta string, done bool, finishReason string, err error),
) {
	reqBody := map[string]interface{}{
		"model":  model,
		"stream": true,
	}
	if len(messages) > 0 {
		reqBody["messages"] = messages
	}
	for k, v := range options {
		reqBody[k] = v
	}

	var endpoint string
	if ic.Type == BackendOllama && !ic.isOpenAICompat() {
		endpoint = ic.BaseURL + "/api/chat"
	} else {
		endpoint = ic.BaseURL + "/v1/chat/completions"
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		onChunk("", true, "error", fmt.Errorf("marshal: %w", err))
		return
	}

	req, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(payload))
	if err != nil {
		onChunk("", true, "error", fmt.Errorf("create request: %w", err))
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if ic.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+ic.APIKey)
	}

	client := &http.Client{Timeout: 0}
	resp, err := client.Do(req)
	if err != nil {
		onChunk("", true, "error", fmt.Errorf("http request: %w", err))
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		onChunk("", true, "error", fmt.Errorf("backend status %d: %s", resp.StatusCode, string(body)))
		return
	}

	scanner := bufio.NewScanner(resp.Body)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 1024*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		var rawPayload string

		if ic.Type == BackendOllama && !ic.isOpenAICompat() {
			// Ollama native: plain NDJSON, no "data:" prefix
			rawPayload = line
		} else {
			// OpenAI SSE: lines starting with "data:"
			if !strings.HasPrefix(line, "data:") {
				continue
			}
			rawPayload = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if rawPayload == "" || rawPayload == "[DONE]" {
				break
			}
		}

		var chunk StreamChunk
		if err := json.Unmarshal([]byte(rawPayload), &chunk); err != nil {
			onChunk("", true, "error", fmt.Errorf("decode: %w", err))
			return
		}

		content := chunk.Message.Content
		finishReason := chunk.DoneReason

		if content == "" && len(chunk.Choices) > 0 {
			c := chunk.Choices[0]
			if c.Delta.Content != "" {
				content = c.Delta.Content
			} else if c.Message.Content != "" {
				content = c.Message.Content
			}
			if finishReason == "" {
				finishReason = c.FinishReason
			}
		}

		if content == "" && chunk.Response != "" {
			content = chunk.Response
		}

		done := chunk.Done
		if !done && finishReason != "" {
			done = true
		}

		if done && finishReason == "" {
			finishReason = "stop"
		}

		// Skip role-only / empty chunks that carry no content and are not terminal.
		if content == "" && !done {
			continue
		}
		onChunk(content, done, finishReason, nil)

		if done {
			return
		}
	}

	if err := scanner.Err(); err != nil && err != io.EOF {
		onChunk("", true, "error", fmt.Errorf("stream scan: %w", err))
	}
}

// ---------------------------------------------------------------------------
// Redis Storage (server mode only)
// ---------------------------------------------------------------------------

type Storage struct {
	rdb *redis.Client
	ctx context.Context
}

func NewStorage(redisURL string) (*Storage, error) {
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, err
	}
	rdb := redis.NewClient(opt)
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	return &Storage{rdb: rdb, ctx: ctx}, nil
}

func (s *Storage) CreateJob(jobID string, meta JobMeta) error {
	key := fmt.Sprintf("job:%s:meta", jobID)
	data := map[string]interface{}{
		"status":     string(meta.Status),
		"model":      meta.Model,
		"created_at": meta.CreatedAt,
	}
	return s.rdb.HSet(s.ctx, key, data).Err()
}

func (s *Storage) GetJobMeta(jobID string) (*JobMeta, error) {
	key := fmt.Sprintf("job:%s:meta", jobID)
	result, err := s.rdb.HGetAll(s.ctx, key).Result()
	if err != nil {
		return nil, err
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("job not found")
	}
	return &JobMeta{
		Status:      JobStatus(result["status"]),
		Model:       result["model"],
		CreatedAt:   result["created_at"],
		CompletedAt: result["completed_at"],
		Error:       result["error"],
	}, nil
}

func (s *Storage) UpdateJobStatus(jobID string, status JobStatus, completedAt string, errorMsg string) error {
	key := fmt.Sprintf("job:%s:meta", jobID)
	data := map[string]interface{}{"status": string(status)}
	if completedAt != "" {
		data["completed_at"] = completedAt
	}
	if errorMsg != "" {
		data["error"] = errorMsg
	}
	return s.rdb.HSet(s.ctx, key, data).Err()
}

func (s *Storage) AddChunk(jobID string, chunk ChunkData) error {
	key := fmt.Sprintf("job:%s:chunks", jobID)
	data, err := json.Marshal(chunk)
	if err != nil {
		return err
	}
	return s.rdb.RPush(s.ctx, key, string(data)).Err()
}

func (s *Storage) GetChunks(jobID string, fromSeq int) ([]ChunkData, error) {
	key := fmt.Sprintf("job:%s:chunks", jobID)
	result, err := s.rdb.LRange(s.ctx, key, 0, -1).Result()
	if err != nil {
		return nil, err
	}
	chunks := make([]ChunkData, 0)
	for _, item := range result {
		var chunk ChunkData
		if err := json.Unmarshal([]byte(item), &chunk); err != nil {
			continue
		}
		if chunk.Seq > fromSeq {
			chunks = append(chunks, chunk)
			if len(chunks) >= 1000 {
				break
			}
		}
	}
	return chunks, nil
}

func (s *Storage) IncrSeq(jobID string) (int, error) {
	key := fmt.Sprintf("job:%s:seq", jobID)
	val, err := s.rdb.Incr(s.ctx, key).Result()
	if err != nil {
		return 0, err
	}
	return int(val), nil
}

func (s *Storage) SetTTL(jobID string, ttl time.Duration) error {
	keys := []string{
		fmt.Sprintf("job:%s:meta", jobID),
		fmt.Sprintf("job:%s:chunks", jobID),
		fmt.Sprintf("job:%s:seq", jobID),
	}
	for _, key := range keys {
		if err := s.rdb.Expire(s.ctx, key, ttl).Err(); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Server mode worker (classic: Redis queue)
// ---------------------------------------------------------------------------

type Worker struct {
	storage      *Storage
	inference    *InferenceConfig
	concurrency  int
	maxQueueSize int
	queue        chan string
	wg           sync.WaitGroup
	mu           sync.RWMutex
	cancelled    map[string]bool
	activeJobs   int
	queuedJobs   int
}

func NewWorker(storage *Storage, inf *InferenceConfig, concurrency int) *Worker {
	maxQueueSize := concurrency * 2
	w := &Worker{
		storage:      storage,
		inference:    inf,
		concurrency:  concurrency,
		maxQueueSize: maxQueueSize,
		queue:        make(chan string, maxQueueSize),
		cancelled:    make(map[string]bool),
	}
	for i := 0; i < concurrency; i++ {
		w.wg.Add(1)
		go w.run()
	}
	return w
}

func (w *Worker) Enqueue(jobID string) error {
	w.mu.Lock()
	currentActive := w.activeJobs
	currentQueued := len(w.queue)
	w.mu.Unlock()

	if currentActive+currentQueued >= w.maxQueueSize {
		return fmt.Errorf("queue full: active=%d, queued=%d, max=%d", currentActive, currentQueued, w.maxQueueSize)
	}
	select {
	case w.queue <- jobID:
		w.mu.Lock()
		w.queuedJobs++
		w.mu.Unlock()
		return nil
	default:
		return fmt.Errorf("queue channel full")
	}
}

func (w *Worker) GetStats() map[string]int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return map[string]int{
		"active":    w.activeJobs,
		"queued":    len(w.queue),
		"capacity":  w.concurrency,
		"max_queue": w.maxQueueSize,
	}
}

func (w *Worker) Cancel(jobID string) {
	w.mu.Lock()
	w.cancelled[jobID] = true
	w.mu.Unlock()
}

func (w *Worker) isCancelled(jobID string) bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.cancelled[jobID]
}

func (w *Worker) run() {
	defer w.wg.Done()
	for jobID := range w.queue {
		w.mu.Lock()
		w.activeJobs++
		w.queuedJobs--
		w.mu.Unlock()

		w.processJob(jobID)

		w.mu.Lock()
		w.activeJobs--
		w.mu.Unlock()
	}
}

func (w *Worker) processJob(jobID string) {
	meta, err := w.storage.GetJobMeta(jobID)
	if err != nil {
		log.Printf("Failed to get job meta %s: %v", jobID, err)
		return
	}

	if err := w.storage.UpdateJobStatus(jobID, StatusRunning, "", ""); err != nil {
		log.Printf("Failed to update job status %s: %v", jobID, err)
		return
	}

	messages, _ := w.storage.rdb.HGet(context.Background(), fmt.Sprintf("job:%s:meta", jobID), "messages").Result()
	options, _ := w.storage.rdb.HGet(context.Background(), fmt.Sprintf("job:%s:meta", jobID), "options").Result()

	var msgs []map[string]interface{}
	if messages != "" {
		json.Unmarshal([]byte(messages), &msgs)
	}

	var opts map[string]interface{}
	if options != "" {
		json.Unmarshal([]byte(options), &opts)
	}

	seq := 0
	var streamErr error

	w.inference.StreamResponse(context.Background(), meta.Model, msgs, opts,
		func(delta string, done bool, finishReason string, err error) {
			if w.isCancelled(jobID) {
				w.finishJobWithError(jobID, "cancelled")
				return
			}

			if err != nil {
				streamErr = err
				w.finishJobWithError(jobID, err.Error())
				return
			}

			seq++
			chunk := ChunkData{
				Seq:   seq,
				Delta: delta,
				Done:  done,
			}
			if done {
				if finishReason == "" {
					finishReason = "stop"
				}
				chunk.FinishReason = finishReason
			}

			if addErr := w.storage.AddChunk(jobID, chunk); addErr != nil {
				log.Printf("Failed to add chunk for job %s: %v", jobID, addErr)
			}
		},
	)

	if streamErr != nil {
		return
	}

	now := time.Now().Format(time.RFC3339)
	if err := w.storage.UpdateJobStatus(jobID, StatusCompleted, now, ""); err != nil {
		log.Printf("Failed to complete job %s: %v", jobID, err)
	}
	if err := w.storage.SetTTL(jobID, 24*time.Hour); err != nil {
		log.Printf("Failed to set TTL for job %s: %v", jobID, err)
	}
}

func (w *Worker) finishJobWithError(jobID string, errorMsg string) {
	seq, _ := w.storage.IncrSeq(jobID)
	chunk := ChunkData{
		Seq:          seq,
		Delta:        "",
		Done:         true,
		FinishReason: "error",
		Error:        errorMsg,
	}
	w.storage.AddChunk(jobID, chunk)
	now := time.Now().Format(time.RFC3339)
	w.storage.UpdateJobStatus(jobID, StatusFailed, now, errorMsg)
}

// ---------------------------------------------------------------------------
// Server mode HTTP handlers
// ---------------------------------------------------------------------------

type Server struct {
	storage *Storage
	worker  *Worker
}

func (s *Server) CreateJob(w http.ResponseWriter, r *http.Request) {
	var req JobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	stats := s.worker.GetStats()
	log.Printf("Worker stats before enqueue: %+v", stats)

	jobID := uuid.New().String()
	now := time.Now().Format(time.RFC3339)

	meta := JobMeta{Status: StatusQueued, Model: req.Model, CreatedAt: now}
	if err := s.storage.CreateJob(jobID, meta); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if len(req.Messages) > 0 {
		data, _ := json.Marshal(req.Messages)
		s.storage.rdb.HSet(context.Background(), fmt.Sprintf("job:%s:meta", jobID), "messages", string(data))
	}
	if len(req.Options) > 0 {
		data, _ := json.Marshal(req.Options)
		s.storage.rdb.HSet(context.Background(), fmt.Sprintf("job:%s:meta", jobID), "options", string(data))
	}

	if err := s.worker.Enqueue(jobID); err != nil {
		s.storage.UpdateJobStatus(jobID, StatusFailed, now, err.Error())
		errorResp := map[string]interface{}{
			"error": map[string]interface{}{
				"message": fmt.Sprintf("Service overloaded: %v", err),
				"type":    "server_error",
				"code":    "rate_limit_exceeded",
			},
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		json.NewEncoder(w).Encode(errorResp)
		return
	}

	resp := JobResponse{JobID: jobID, Status: StatusQueued}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (s *Server) GetEvents(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	jobID := vars["job_id"]

	fromSeq := -1
	if seqStr := r.URL.Query().Get("from_seq"); seqStr != "" {
		if seq, err := strconv.Atoi(seqStr); err == nil {
			fromSeq = seq
		}
	}

	meta, err := s.storage.GetJobMeta(jobID)
	if err != nil {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}

	chunks, err := s.storage.GetChunks(jobID, fromSeq)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	resp := EventsResponse{Status: meta.Status, Chunks: chunks}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (s *Server) GetStatus(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	jobID := vars["job_id"]

	meta, err := s.storage.GetJobMeta(jobID)
	if err != nil {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}

	resp := StatusResponse{
		Status:      meta.Status,
		CreatedAt:   meta.CreatedAt,
		CompletedAt: meta.CompletedAt,
		Error:       meta.Error,
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (s *Server) CancelJob(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	jobID := vars["job_id"]
	s.worker.Cancel(jobID)
	now := time.Now().Format(time.RFC3339)
	if err := s.storage.UpdateJobStatus(jobID, StatusCancelled, now, ""); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) GetWorkerStats(w http.ResponseWriter, r *http.Request) {
	stats := s.worker.GetStats()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

// ---------------------------------------------------------------------------
// Reverse mode worker (no Redis – polls gateway for jobs)
// ---------------------------------------------------------------------------

// ReverseJobPayload is the job descriptor sent by gateway in response to /worker/poll.
type ReverseJobPayload struct {
	JobID    string                   `json:"job_id"`
	Model    string                   `json:"model"`
	Messages []map[string]interface{} `json:"messages,omitempty"`
	Options  map[string]interface{}   `json:"options,omitempty"`
}

// ReverseWorkerConfig holds settings for the reverse-mode worker.
type ReverseWorkerConfig struct {
	GatewayURL  string
	WorkerToken string
	Concurrency int
	Inference   *InferenceConfig
}

func loadReverseWorkerConfig() *ReverseWorkerConfig {
	backendType := BackendType(getEnvStr("BACKEND_TYPE", "ollama"))
	// Normalise aliases
	switch backendType {
	case BackendLMStudio, BackendLiteLLM:
		// keep as-is; isOpenAICompat() will return true
	case BackendOpenAI:
		// keep
	default:
		backendType = BackendOllama
	}

	return &ReverseWorkerConfig{
		GatewayURL:  getEnvStr("GATEWAY_URL", "http://localhost:8080"),
		WorkerToken: getEnvStr("WORKER_TOKEN", ""),
		Concurrency: getEnvIntStr("WORKER_CONCURRENCY", 4),
		Inference: &InferenceConfig{
			Type:    backendType,
			BaseURL: getEnvStr("BACKEND_BASE_URL", "http://127.0.0.1:11434"),
			APIKey:  getEnvStr("BACKEND_API_KEY", ""),
		},
	}
}

func getEnvStr(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvIntStr(key string, defaultVal int) int {
	if val := os.Getenv(key); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			return i
		}
	}
	return defaultVal
}

// ReverseWorker polls the gateway and processes jobs.
type ReverseWorker struct {
	cfg    *ReverseWorkerConfig
	sem    chan struct{}
	client *http.Client
}

func NewReverseWorker(cfg *ReverseWorkerConfig) *ReverseWorker {
	return &ReverseWorker{
		cfg:    cfg,
		sem:    make(chan struct{}, cfg.Concurrency),
		client: &http.Client{Timeout: 35 * time.Second},
	}
}

func (rw *ReverseWorker) Run(ctx context.Context) {
	log.Printf("Reverse worker started: gateway=%s backend=%s/%s concurrency=%d",
		rw.cfg.GatewayURL, rw.cfg.Inference.Type, rw.cfg.Inference.BaseURL, rw.cfg.Concurrency)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Acquire slot
		select {
		case rw.sem <- struct{}{}:
		case <-ctx.Done():
			return
		}

		job, err := rw.poll(ctx)
		if err != nil {
			log.Printf("Poll error: %v", err)
			<-rw.sem
			select {
			case <-time.After(2 * time.Second):
			case <-ctx.Done():
				return
			}
			continue
		}

		if job == nil {
			// gateway returned 204 – no jobs right now, loop immediately
			<-rw.sem
			continue
		}

		go func(j *ReverseJobPayload) {
			defer func() { <-rw.sem }()
			rw.processJob(ctx, j)
		}(job)
	}
}

// poll calls GET /worker/poll on the gateway (long-poll, up to 30 s).
func (rw *ReverseWorker) poll(ctx context.Context) (*ReverseJobPayload, error) {
	pollStart := time.Now()
	req, err := http.NewRequestWithContext(ctx, "GET", rw.cfg.GatewayURL+"/worker/poll", nil)
	if err != nil {
		return nil, err
	}
	if rw.cfg.WorkerToken != "" {
		req.Header.Set("Authorization", "Bearer "+rw.cfg.WorkerToken)
	}

	resp, err := rw.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	pollElapsed := time.Since(pollStart)

	if resp.StatusCode == http.StatusNoContent {
		log.Printf("[POLL] no jobs available (poll held %.1fs)", pollElapsed.Seconds())
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("gateway poll status %d: %s", resp.StatusCode, string(body))
	}

	var job ReverseJobPayload
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		return nil, fmt.Errorf("decode job: %w", err)
	}
	log.Printf("[POLL] got job job_id=%s model=%s messages=%d (poll held %.1fs)",
		job.JobID, job.Model, len(job.Messages), pollElapsed.Seconds())
	return &job, nil
}

// processJob runs inference for the given job and streams chunks back to gateway.
func (rw *ReverseWorker) processJob(ctx context.Context, job *ReverseJobPayload) {
	jobStart := time.Now()
	log.Printf("[JOB] start job_id=%s model=%s backend=%s/%s messages=%d",
		job.JobID, job.Model, rw.cfg.Inference.Type, rw.cfg.Inference.BaseURL, len(job.Messages))

	chunkURL := fmt.Sprintf("%s/worker/jobs/%s/chunk", rw.cfg.GatewayURL, job.JobID)
	chunkClient := &http.Client{Timeout: 10 * time.Second}

	sendChunk := func(chunk ChunkData) error {
		sendStart := time.Now()
		data, err := json.Marshal(chunk)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, "POST", chunkURL, bytes.NewReader(data))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if rw.cfg.WorkerToken != "" {
			req.Header.Set("Authorization", "Bearer "+rw.cfg.WorkerToken)
		}
		resp, err := chunkClient.Do(req)
		if err != nil {
			log.Printf("[CHUNK] SEND FAILED job_id=%s seq=%d done=%v elapsed=%s err=%v",
				job.JobID, chunk.Seq, chunk.Done, time.Since(sendStart).Round(time.Millisecond), err)
			return err
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			log.Printf("[CHUNK] GATEWAY REJECTED job_id=%s seq=%d done=%v status=%d body=%q elapsed=%s",
				job.JobID, chunk.Seq, chunk.Done, resp.StatusCode, string(body), time.Since(sendStart).Round(time.Millisecond))
			return fmt.Errorf("gateway rejected chunk: status %d: %s", resp.StatusCode, string(body))
		}
		if chunk.Seq <= 3 || chunk.Done || chunk.Seq%50 == 0 {
			log.Printf("[CHUNK] sent job_id=%s seq=%d done=%v finish_reason=%q delta_len=%d elapsed=%s",
				job.JobID, chunk.Seq, chunk.Done, chunk.FinishReason, len(chunk.Delta), time.Since(sendStart).Round(time.Millisecond))
		}
		return nil
	}

	seq := 0
	var streamErr error
	inferenceStart := time.Now()
	firstTokenAt := time.Duration(0)

	// Keepalive goroutine: send Seq=0 chunks to the gateway every 10 s while
	// the model is loading, so the worker→gateway path stays warm.
	// The gateway filters out Seq<=0 chunks and never forwards them to clients.
	keepaliveDone := make(chan struct{})
	firstToken := make(chan struct{}, 1)
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-keepaliveDone:
				return
			case <-firstToken:
				return
			case <-ticker.C:
				if err := sendChunk(ChunkData{Seq: 0, Delta: "", Done: false}); err != nil {
					// Gateway rejected keepalive (job gone) — stop immediately.
					return
				}
			}
		}
	}()
	defer close(keepaliveDone)

	rw.cfg.Inference.StreamResponse(ctx, job.Model, job.Messages, job.Options,
		func(delta string, done bool, finishReason string, err error) {
			if streamErr != nil {
				return
			}
			if err != nil {
				streamErr = err
				log.Printf("[INFERENCE] error job_id=%s seq=%d elapsed=%s err=%v",
					job.JobID, seq, time.Since(inferenceStart).Round(time.Millisecond), err)
				errChunk := ChunkData{
					Seq:          seq + 1,
					Done:         true,
					FinishReason: "error",
					Error:        err.Error(),
				}
				if sendErr := sendChunk(errChunk); sendErr != nil {
					log.Printf("[CHUNK] failed to send error chunk job_id=%s: %v", job.JobID, sendErr)
				}
				return
			}

			seq++
			if seq == 1 {
				firstTokenAt = time.Since(inferenceStart)
				log.Printf("[INFERENCE] first token job_id=%s ttft=%s", job.JobID, firstTokenAt.Round(time.Millisecond))
				select {
				case firstToken <- struct{}{}:
				default:
				}
			}

			chunk := ChunkData{
				Seq:   seq,
				Delta: delta,
				Done:  done,
			}
			if done {
				if finishReason == "" {
					finishReason = "stop"
				}
				chunk.FinishReason = finishReason
			}

			if sendErr := sendChunk(chunk); sendErr != nil {
				log.Printf("[CHUNK] failed to send job_id=%s seq=%d: %v", job.JobID, seq, sendErr)
				streamErr = sendErr
			}
		},
	)

	totalElapsed := time.Since(jobStart)
	if streamErr != nil {
		log.Printf("[JOB] FAILED job_id=%s chunks=%d elapsed=%s err=%v",
			job.JobID, seq, totalElapsed.Round(time.Millisecond), streamErr)
	} else {
		log.Printf("[JOB] completed job_id=%s chunks=%d ttft=%s total=%s",
			job.JobID, seq, firstTokenAt.Round(time.Millisecond), totalElapsed.Round(time.Millisecond))
	}
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

func main() {
	mode := getEnvStr("WORKER_MODE", "server")

	if mode == "reverse" {
		cfg := loadReverseWorkerConfig()
		worker := NewReverseWorker(cfg)

		// Expose a minimal health endpoint so orchestrators can probe the worker.
		go func() {
			port := getEnvStr("PORT", "5345")
			http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
				w.Write([]byte("OK"))
			})
			http.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(map[string]interface{}{
					"mode":        "reverse",
					"backend":     string(cfg.Inference.Type),
					"backend_url": cfg.Inference.BaseURL,
					"gateway":     cfg.GatewayURL,
					"concurrency": cfg.Concurrency,
				})
			})
			log.Printf("Reverse worker health endpoint on :%s", port)
			log.Fatal(http.ListenAndServe(":"+port, nil))
		}()

		worker.Run(context.Background())
		return
	}

	// --- server mode (classic) ---
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://localhost:6379/0"
	}

	backendURL := os.Getenv("OLLAMA_BASE_URL")
	if backendURL == "" {
		backendURL = "http://127.0.0.1:11434"
	}

	backendType := BackendType(getEnvStr("BACKEND_TYPE", "ollama"))

	concurrency := 10
	if c := os.Getenv("WORKER_CONCURRENCY"); c != "" {
		if val, err := strconv.Atoi(c); err == nil {
			concurrency = val
		}
	}

	storage, err := NewStorage(redisURL)
	if err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}

	inf := &InferenceConfig{
		Type:    backendType,
		BaseURL: backendURL,
		APIKey:  getEnvStr("BACKEND_API_KEY", ""),
	}

	worker := NewWorker(storage, inf, concurrency)
	server := &Server{storage: storage, worker: worker}

	r := mux.NewRouter()
	r.HandleFunc("/jobs", server.CreateJob).Methods("POST")
	r.HandleFunc("/jobs/{job_id}/events", server.GetEvents).Methods("GET")
	r.HandleFunc("/jobs/{job_id}/status", server.GetStatus).Methods("GET")
	r.HandleFunc("/jobs/{job_id}/cancel", server.CancelJob).Methods("POST")
	r.HandleFunc("/stats", server.GetWorkerStats).Methods("GET")
	r.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}).Methods("GET")

	port := os.Getenv("PORT")
	if port == "" {
		port = "5345"
	}

	log.Printf("Worker (server mode) listening on :%s (concurrency: %d, backend: %s/%s)",
		port, concurrency, backendType, backendURL)
	log.Fatal(http.ListenAndServe(":"+port, r))
}
