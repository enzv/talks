package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	serverAddr           = "127.0.0.1:8080"
	clientTarget         = "http://127.0.0.1:8080"
	scenarioDuration     = 30 * time.Second
	scenarioRate         = 100
	logInputPath         = "/tmp/host-contention-lab/fluent-logs/events.log"
	logInputRecords      = 300
	logInputRate         = 100
	logInputSeed         = uint64(20261115)
	maxInFlight          = 64
	requestTimeout       = 2 * time.Second
	workIterations       = 40000
	clientSampleInterval = 5 * time.Second
)

type result struct {
	Requests         int     `json:"requests"`
	Errors           int     `json:"errors"`
	GeneratorOffered int     `json:"generator_offered"`
	GeneratorStarted int     `json:"generator_started"`
	GeneratorDrops   int     `json:"generator_drops"`
	P95Millis        float64 `json:"p95_ms"`
}

type config struct {
	Mode     string
	Addr     string
	Target   string
	Duration time.Duration
	Rate     int
	LogPath  string
	Records  int
	Seed     uint64
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	cfg, err := parseConfig(args)
	if err != nil {
		return err
	}

	switch cfg.Mode {
	case "server":
		return runServer(ctx, cfg)
	case "client":
		return runClient(ctx, cfg)
	case "loggen":
		return runLoggen(ctx, cfg)
	default:
		return fmt.Errorf("unknown mode %q", cfg.Mode)
	}
}

func parseConfig(args []string) (config, error) {
	fs := flag.NewFlagSet("host-contention-poc", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	cfg := config{
		Mode:     "server",
		Addr:     serverAddr,
		Target:   clientTarget,
		Duration: scenarioDuration,
		Rate:     scenarioRate,
		LogPath:  logInputPath,
		Records:  logInputRecords,
		Seed:     logInputSeed,
	}
	fs.StringVar(&cfg.Mode, "mode", cfg.Mode, "server, client or loggen")
	fs.StringVar(&cfg.Addr, "addr", cfg.Addr, "HTTP server address")
	fs.StringVar(&cfg.Target, "target", cfg.Target, "HTTP client base URL")
	fs.DurationVar(&cfg.Duration, "duration", cfg.Duration, "client measurement duration")
	fs.IntVar(&cfg.Rate, "rate", cfg.Rate, "offered HTTP requests per second")
	fs.StringVar(&cfg.LogPath, "path", cfg.LogPath, "synthetic log file path")
	fs.IntVar(&cfg.Records, "records", cfg.Records, "synthetic log record count")
	fs.Uint64Var(&cfg.Seed, "seed", cfg.Seed, "synthetic log seed")
	if err := fs.Parse(args[1:]); err != nil {
		return config{}, err
	}
	if fs.NArg() != 0 {
		return config{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	switch cfg.Mode {
	case "server":
	case "client":
		if cfg.Duration <= 0 {
			return config{}, fmt.Errorf("duration must be positive")
		}
		if cfg.Rate <= 0 || cfg.Rate > 1000 {
			return config{}, fmt.Errorf("rate must be between 1 and 1000 requests per second")
		}
	case "loggen":
		if cfg.Records <= 0 || cfg.Records > 100000 {
			return config{}, fmt.Errorf("records must be between 1 and 100000")
		}
		if cfg.Rate <= 0 || cfg.Rate > 1000 {
			return config{}, fmt.Errorf("rate must be between 1 and 1000 records per second")
		}
		if cfg.LogPath == "" || cfg.Seed == 0 {
			return config{}, errors.New("loggen requires a path and nonzero seed")
		}
	default:
		return config{}, fmt.Errorf("unknown mode %q", cfg.Mode)
	}
	return cfg, nil
}

func runServer(ctx context.Context, cfg config) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = fmt.Fprintf(w, "%d\n", deterministicWork())
	})

	server := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()
	log.Printf("phase=server event=listening addr=%s pid=%d", cfg.Addr, os.Getpid())

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve HTTP: %w", err)
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shut down HTTP server: %w", err)
		}
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve HTTP: %w", err)
		}
		return nil
	}
}

func deterministicWork() uint64 {
	value := uint64(0x9e3779b97f4a7c15)
	for i := uint64(0); i < workIterations; i++ {
		value ^= value << 7
		value ^= value >> 9
		value += i*0x100000001b3 + 0x517cc1b727220a95
	}
	return value
}

func runClient(ctx context.Context, cfg config) error {
	client := &http.Client{Timeout: requestTimeout}
	period := time.Second / time.Duration(cfg.Rate)
	windowStart := time.Now()
	scheduleEnd := windowStart.Add(cfg.Duration)
	log.Printf("phase=client_window event=start unix_ns=%d", windowStart.UnixNano())

	var offered atomic.Int64
	var started atomic.Int64
	var drops atomic.Int64
	var completed atomic.Int64
	var failures atomic.Int64
	var latenciesMu sync.Mutex
	latencies := make([]time.Duration, 0, cfg.Rate*int(cfg.Duration/time.Second))
	semaphore := make(chan struct{}, maxInFlight)
	var requests sync.WaitGroup
	sampleStop := make(chan struct{})
	sampleDone := make(chan struct{})
	go func() {
		defer close(sampleDone)
		ticker := time.NewTicker(clientSampleInterval)
		defer ticker.Stop()
		previousRequests := 0
		var previousErrors int64
		for {
			select {
			case <-ticker.C:
				latenciesMu.Lock()
				current := len(latencies)
				sample := summarize(latencies[previousRequests:current])
				latenciesMu.Unlock()
				currentErrors := failures.Load()
				log.Printf("phase=client_sample requests=%d errors=%d p95_ms=%.3f",
					current-previousRequests, currentErrors-previousErrors, sample.P95Millis)
				previousRequests = current
				previousErrors = currentErrors
			case <-sampleStop:
				return
			}
		}
	}()

	for index := int64(0); ; index++ {
		scheduled := windowStart.Add(time.Duration(index) * period)
		if !scheduled.Before(scheduleEnd) {
			break
		}
		if err := waitUntil(ctx, scheduled); err != nil {
			return err
		}
		offered.Add(1)
		select {
		case semaphore <- struct{}{}:
			started.Add(1)
			requests.Add(1)
			go func() {
				defer requests.Done()
				defer func() { <-semaphore }()
				latency, err := requestWork(ctx, client, cfg.Target)
				completed.Add(1)
				latenciesMu.Lock()
				latencies = append(latencies, latency)
				latenciesMu.Unlock()
				if err != nil {
					failures.Add(1)
				}
			}()
		default:
			drops.Add(1)
		}
	}

	done := make(chan struct{})
	go func() {
		requests.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		close(sampleStop)
		<-sampleDone
		return ctx.Err()
	}
	close(sampleStop)
	<-sampleDone
	windowEnd := time.Now()
	log.Printf("phase=client_window event=end unix_ns=%d", windowEnd.UnixNano())

	latenciesMu.Lock()
	latencyResult := summarize(latencies)
	latenciesMu.Unlock()
	log.Printf(
		"phase=client_result requests=%d errors=%d generator_offered=%d generator_started=%d generator_drops=%d p95_ms=%.3f",
		completed.Load(), failures.Load(), offered.Load(), started.Load(), drops.Load(),
		latencyResult.P95Millis,
	)
	return nil
}

func runLoggen(ctx context.Context, cfg config) error {
	if err := os.MkdirAll(filepath.Dir(cfg.LogPath), 0o755); err != nil {
		return fmt.Errorf("create log directory: %w", err)
	}
	file, err := os.OpenFile(cfg.LogPath,
		os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("create synthetic log: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = file.Close()
		}
	}()

	start := time.Now()
	hash := sha256.New()
	state := cfg.Seed
	var size int64
	for sequence := 0; sequence < cfg.Records; sequence++ {
		scheduled := start.Add(time.Duration(sequence) * time.Second /
			time.Duration(cfg.Rate))
		if err := waitUntil(ctx, scheduled); err != nil {
			return err
		}
		state = state*6364136223846793005 + 1442695040888963407
		line := []byte(fmt.Sprintf(
			"{\"log\":\"policy reconcile %08x\",\"sequence\":%d}\n",
			uint32(state>>32), sequence))
		written, err := file.Write(line)
		if err != nil {
			return fmt.Errorf("write synthetic log record %d: %w", sequence, err)
		}
		if written != len(line) {
			return io.ErrShortWrite
		}
		_, _ = hash.Write(line)
		size += int64(written)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("sync synthetic log: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close synthetic log: %w", err)
	}
	closed = true
	log.Printf("phase=loggen_result seed=%d rate=%d records=%d bytes=%d sha256=%x",
		cfg.Seed, cfg.Rate, cfg.Records, size, hash.Sum(nil))
	return nil
}

func waitUntil(ctx context.Context, target time.Time) error {
	if delay := time.Until(target); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

func requestWork(ctx context.Context, client *http.Client, target string) (time.Duration, error) {
	requestCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, strings.TrimRight(target, "/")+"/work", nil)
	if err != nil {
		return 0, fmt.Errorf("create HTTP request: %w", err)
	}
	start := time.Now()
	response, err := client.Do(request)
	if err != nil {
		return time.Since(start), fmt.Errorf("send HTTP request: %w", err)
	}
	defer response.Body.Close()
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		return time.Since(start), fmt.Errorf("read HTTP response: %w", err)
	}
	if response.StatusCode < 200 || response.StatusCode >= 400 {
		return time.Since(start), fmt.Errorf("HTTP status %s", response.Status)
	}
	return time.Since(start), nil
}

func summarize(latencies []time.Duration) result {
	if len(latencies) == 0 {
		return result{}
	}
	ordered := append([]time.Duration(nil), latencies...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	return result{
		Requests:  len(ordered),
		P95Millis: percentileMillis(ordered, 0.95),
	}
}

func percentileMillis(ordered []time.Duration, percentile float64) float64 {
	index := int(math.Ceil(percentile*float64(len(ordered)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(ordered) {
		index = len(ordered) - 1
	}
	return float64(ordered[index]) / float64(time.Millisecond)
}
