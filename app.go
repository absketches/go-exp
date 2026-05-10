package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type job struct {
	ID       int
	Duration time.Duration
}

type jobResult struct {
	JobID       int    `json:"job_id"`
	WorkerID    int    `json:"worker_id"`
	DurationMS  int64  `json:"duration_ms"`
	CompletedAt string `json:"completed_at"`
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/", homeHandler)
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/work", workHandler)

	server := &http.Server{
		Addr:         ":8080",
		Handler:      requestLogger(mux),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("server listening on %s", listenerURL(listener.Addr()))
	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
}

func listenerURL(addr net.Addr) string {
	host, port, err := net.SplitHostPort(addr.String())
	if err != nil {
		return "http://" + addr.String()
	}
	if host == "" || host == "::" || host == "0.0.0.0" {
		host = "localhost"
	}

	return "http://" + net.JoinHostPort(host, port)
}

func homeHandler(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"message": "Hello from Go",
		"try":     "/health or /work?jobs=8&workers=3",
	})
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status": "ok",
		"time":   time.Now().Format(time.RFC3339),
	})
}

func workHandler(w http.ResponseWriter, r *http.Request) {
	jobCount := queryInt(r, "jobs", 6)
	workerCount := queryInt(r, "workers", 3)

	if jobCount < 1 || jobCount > 50 {
		http.Error(w, "jobs must be between 1 and 50", http.StatusBadRequest)
		return
	}
	if workerCount < 1 || workerCount > 10 {
		http.Error(w, "workers must be between 1 and 10", http.StatusBadRequest)
		return
	}

	start := time.Now()
	results := runWorkerPool(jobCount, workerCount)

	writeJSON(w, http.StatusOK, map[string]any{
		"jobs":        jobCount,
		"workers":     workerCount,
		"elapsed_ms":  time.Since(start).Milliseconds(),
		"results":     results,
		"description": "Each job sleeps for a random short duration. Workers process jobs concurrently using goroutines and channels.",
	})
}

func runWorkerPool(jobCount, workerCount int) []jobResult {
	jobs := make(chan job)
	results := make(chan jobResult, jobCount)

	var wg sync.WaitGroup
	for workerID := 1; workerID <= workerCount; workerID++ {
		wg.Add(1)
		go worker(workerID, jobs, results, &wg)
	}

	go func() {
		for jobID := 1; jobID <= jobCount; jobID++ {
			jobs <- job{
				ID:       jobID,
				Duration: time.Duration(rand.Intn(500)+100) * time.Millisecond,
			}
		}
		close(jobs)
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	collected := make([]jobResult, 0, jobCount)
	for result := range results {
		collected = append(collected, result)
	}

	return collected
}

func worker(workerID int, jobs <-chan job, results chan<- jobResult, wg *sync.WaitGroup) {
	defer wg.Done()

	for nextJob := range jobs {
		time.Sleep(nextJob.Duration)
		results <- jobResult{
			JobID:       nextJob.ID,
			WorkerID:    workerID,
			DurationMS:  nextJob.Duration.Milliseconds(),
			CompletedAt: time.Now().Format(time.RFC3339Nano),
		}
	}
}

func queryInt(r *http.Request, name string, fallback int) int {
	raw := r.URL.Query().Get(name)
	if raw == "" {
		return fallback
	}

	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}

	return value
}

func writeJSON(w http.ResponseWriter, statusCode int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)

	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Printf("write response: %v", err)
	}
}

func requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %s", r.Method, r.URL.Path, fmt.Sprint(time.Since(start)))
	})
}
