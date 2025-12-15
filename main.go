package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

const (
	defaultListenAddr      = ":8080"
	defaultWindowSize      = 50
	defaultAnomalyThreshold = 2.0
	defaultWorkers         = 2
)

// Metric is the incoming metric payload
type Metric struct {
	Timestamp int64   `json:"timestamp"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

// SlidingStats maintains a rolling window of values and efficient mean/stddev computation.
type SlidingStats struct {
	mu         sync.RWMutex
	windowSize int
	values     []float64
	index      int
	count      int
	sum        float64
	sumSq      float64
}

func NewSlidingStats(windowSize int) *SlidingStats {
	if windowSize <= 0 {
		windowSize = defaultWindowSize
	}
	return &SlidingStats{
		windowSize: windowSize,
		values:     make([]float64, windowSize),
	}
}

func (s *SlidingStats) Add(v float64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.count < s.windowSize {
		// window not full yet
		s.values[s.index] = v
		s.sum += v
		s.sumSq += v * v
		s.index = (s.index + 1) % s.windowSize
		s.count++
	} else {
		// window full: remove oldest, add newest
		old := s.values[s.index]
		s.values[s.index] = v
		s.sum += v - old
		s.sumSq += v*v - old*old
		s.index = (s.index + 1) % s.windowSize
	}
}

func (s *SlidingStats) Snapshot() (count int, mean float64, std float64) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.count == 0 {
		return 0, 0, 0
	}
	mean = s.sum / float64(s.count)
	// Variance = E[x^2] - (E[x])^2
	variance := (s.sumSq / float64(s.count)) - (mean * mean)
	if variance < 0 {
		variance = 0 // numerical safety
	}
	std = math.Sqrt(variance)
	return s.count, mean, std
}

func (s *SlidingStats) WindowSize() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.windowSize
}

// Analyzer performs rolling average and z-score anomaly detection on RPS and CPU.
type Analyzer struct {
	rpsStats *SlidingStats
	cpuStats *SlidingStats

	anomalyThreshold float64

	// counters (Prometheus mirrored separately)
	totalEvents   uint64
	totalAnomalies uint64

	mu sync.RWMutex
}

func NewAnalyzer(windowSize int, threshold float64) *Analyzer {
	return &Analyzer{
		rpsStats:         NewSlidingStats(windowSize),
		cpuStats:         NewSlidingStats(windowSize),
		anomalyThreshold: threshold,
	}
}

// Process ingests a metric, updates sliding windows, and returns anomaly result.
func (a *Analyzer) Process(m Metric) (anomaly bool, zScore float64, avgRPS float64, rpsStd float64) {
	a.rpsStats.Add(m.RPS)
	a.cpuStats.Add(m.CPU)

	_, mean, std := a.rpsStats.Snapshot()

	if std == 0 {
		zScore = 0
		anomaly = false
	} else {
		zScore = (m.RPS - mean) / std
		anomaly = math.Abs(zScore) > a.anomalyThreshold
	}

	// update counters
	a.mu.Lock()
	a.totalEvents++
	if anomaly {
		a.totalAnomalies++
	}
	a.mu.Unlock()

	return anomaly, zScore, mean, std
}

// Snapshot returns current analytics snapshot.
type AnalyticsSnapshot struct {
	WindowSize     int     `json:"window_size"`
	Count          int     `json:"count"`
	RollingAvgRPS  float64 `json:"rolling_avg_rps"`
	RPSStd         float64 `json:"rps_std"`
	TotalEvents    uint64  `json:"total_events"`
	TotalAnomalies uint64  `json:"total_anomalies"`
	AnomalyRate    float64 `json:"anomaly_rate"`
}

func (a *Analyzer) Snapshot() AnalyticsSnapshot {
	count, mean, std := a.rpsStats.Snapshot()

	a.mu.RLock()
	totalEv := a.totalEvents
	totalAn := a.totalAnomalies
	a.mu.RUnlock()

	var rate float64
	if totalEv > 0 {
		rate = float64(totalAn) / float64(totalEv)
	}

	return AnalyticsSnapshot{
		WindowSize:     a.rpsStats.WindowSize(),
		Count:          count,
		RollingAvgRPS:  mean,
		RPSStd:         std,
		TotalEvents:    totalEv,
		TotalAnomalies: totalAn,
		AnomalyRate:    rate,
	}
}

// RedisCache stores last analytics values
type RedisCache struct {
	client *redis.Client
	enabled bool
}

func NewRedisCache(addr string) *RedisCache {
	if addr == "" {
		return &RedisCache{enabled: false}
	}
	opts, err := redis.ParseURL(addr)
	if err != nil {
		// fallback to host:port if not URL
		opts = &redis.Options{Addr: addr}
	}
	client := redis.NewClient(opts)
	return &RedisCache{client: client, enabled: true}
}

func (rc *RedisCache) Health(ctx context.Context) error {
	if !rc.enabled {
		return nil
	}
	_, err := rc.client.Ping(ctx).Result()
	return err
}

func (rc *RedisCache) SetAnalytics(ctx context.Context, avg, std, z float64, anomaly bool) {
	if !rc.enabled {
		return
	}
	_ = rc.client.Set(ctx, "analytics:last_avg_rps", fmt.Sprintf("%.6f", avg), time.Minute).Err()
	_ = rc.client.Set(ctx, "analytics:last_std_rps", fmt.Sprintf("%.6f", std), time.Minute).Err()
	_ = rc.client.Set(ctx, "analytics:last_zscore", fmt.Sprintf("%.6f", z), time.Minute).Err()
	_ = rc.client.Set(ctx, "analytics:last_anomaly", fmt.Sprintf("%t", anomaly), time.Minute).Err()
}

// Prometheus metrics
var (
	httpRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total HTTP requests processed by endpoint",
		},
		[]string{"endpoint", "method", "status"},
	)
	httpRequestLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_latency_seconds",
			Help:    "HTTP request latency",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"endpoint", "method"},
	)
	ingestEventsTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "ingest_events_total",
			Help: "Total ingested metric events",
		},
	)
	anomaliesTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "anomalies_total",
			Help: "Total detected anomalies",
		},
	)
	rollingAvgGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "rolling_average_rps",
			Help: "Current rolling average of RPS",
		},
	)
	anomalyRateGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "anomaly_rate",
			Help: "Anomaly rate total_anomalies/total_events",
		},
	)
)

func initPrometheus() {
	prometheus.MustRegister(httpRequestsTotal, httpRequestLatency, ingestEventsTotal, anomaliesTotal, rollingAvgGauge, anomalyRateGauge)
}

func instrument(endpoint string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		h(rec, r)
		elapsed := time.Since(start).Seconds()
		httpRequestLatency.WithLabelValues(endpoint, r.Method).Observe(elapsed)
		httpRequestsTotal.WithLabelValues(endpoint, r.Method, fmt.Sprintf("%d", rec.code)).Inc()
	}
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (sr *statusRecorder) WriteHeader(statusCode int) {
	sr.code = statusCode
	sr.ResponseWriter.WriteHeader(statusCode)
}

// Environment
type Env struct {
	ListenAddr       string
	WindowSize       int
	AnomalyThreshold float64
	RedisAddr        string
	Workers          int
	EnablePprof      bool
}

func getenvInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	i, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return i
}

func getenvFloat(key string, def float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return f
}

func getenvBool(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	switch v {
	case "1", "true", "TRUE", "True", "yes", "YES":
		return true
	case "0", "false", "FALSE", "False", "no", "NO":
		return false
	default:
		return def
	}
}

func loadEnv() Env {
	return Env{
		ListenAddr:       orDefault(os.Getenv("LISTEN_ADDR"), defaultListenAddr),
		WindowSize:       getenvInt("WINDOW_SIZE", defaultWindowSize),
		AnomalyThreshold: getenvFloat("ANOMALY_THRESHOLD", defaultAnomalyThreshold),
		RedisAddr:        os.Getenv("REDIS_ADDR"),
		Workers:          getenvInt("WORKERS", defaultWorkers),
		EnablePprof:      getenvBool("PPROF", false),
	}
}

func orDefault(s string, def string) string {
	if s == "" {
		return def
	}
	return s
}

// Health checks
func readinessHandler(rc *RedisCache) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
		defer cancel()
		if err := rc.Health(ctx); err != nil {
			http.Error(w, fmt.Sprintf("redis not ready: %v", err), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready"))
	}
}

func livenessHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// Parse metric
func parseMetric(r *http.Request) (Metric, error) {
	var m Metric
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return Metric{}, err
	}
	if m.Timestamp == 0 {
		m.Timestamp = time.Now().UnixMilli()
	}
	if m.CPU < 0 || m.CPU > 100 {
		return Metric{}, errors.New("cpu must be in [0,100]")
	}
	if m.RPS < 0 {
		return Metric{}, errors.New("rps must be >= 0")
	}
	return m, nil
}

// Handlers
func ingestHandler(an *Analyzer, rc *RedisCache, inputCh chan<- Metric) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "only POST", http.StatusMethodNotAllowed)
			return
		}
		m, err := parseMetric(r)
		if err != nil {
			http.Error(w, fmt.Sprintf("bad payload: %v", err), http.StatusBadRequest)
			return
		}
		select {
		case inputCh <- m:
			ingestEventsTotal.Inc()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "accepted"})
		default:
			http.Error(w, "server busy", http.StatusServiceUnavailable)
		}
	}
}

func analyzeHandler(an *Analyzer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		snap := an.Snapshot()
		rollingAvgGauge.Set(snap.RollingAvgRPS)
		anomalyRateGauge.Set(snap.AnomalyRate)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snap)
	}
}

func startWorkers(ctx context.Context, an *Analyzer, rc *RedisCache, inputCh <-chan Metric, n int) {
	if n <= 0 {
		n = 1
	}
	for i := 0; i < n; i++ {
		go func(id int) {
			log.Printf("worker-%d started", id)
			for {
				select {
				case <-ctx.Done():
					log.Printf("worker-%d stopped", id)
					return
				case m := <-inputCh:
					anomaly, z, avg, std := an.Process(m)
					if anomaly {
						anomaliesTotal.Inc()
					}
					rc.SetAnalytics(context.Background(), avg, std, z, anomaly)
				}
			}
		}(i + 1)
	}
}

func main() {
	env := loadEnv()
	log.Printf("starting service on %s, window=%d, threshold=%.2f, workers=%d",
		env.ListenAddr, env.WindowSize, env.AnomalyThreshold, env.Workers)

	initPrometheus()

	// Analyzer and Redis
	an := NewAnalyzer(env.WindowSize, env.AnomalyThreshold)
	rc := NewRedisCache(env.RedisAddr)

	// pprof optional
	if env.EnablePprof {
		log.Printf("pprof enabled at /debug/pprof")
		// Import side-effects:
		// _ "net/http/pprof"
		// Alternative: explicitly mount handlers:
		// But to avoid extra imports in this file, we rely on net/http/pprof registration by import.
	}

	// Channel for ingestion
	inputCh := make(chan Metric, 10000)

	// Context with shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start workers
	startWorkers(ctx, an, rc, inputCh, env.Workers)

	// HTTP routes
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", instrument("/healthz", livenessHandler))
	mux.HandleFunc("/readyz", instrument("/readyz", readinessHandler(rc)))
	mux.HandleFunc("/ingest", instrument("/ingest", ingestHandler(an, rc, inputCh)))
	mux.HandleFunc("/analyze", instrument("/analyze", analyzeHandler(an)))
	// Prometheus
	mux.Handle("/metrics", promhttp.Handler())

	// Server
	srv := &http.Server{
		Addr:         env.ListenAddr,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	// Graceful shutdown
	go func() {
		log.Printf("HTTP server listening on %s", env.ListenAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server failed: %v", err)
		}
	}()

	// Wait for SIGINT/SIGTERM
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Printf("shutdown signal received")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("server shutdown error: %v", err)
	} else {
		log.Printf("server shutdown complete")
	}
}