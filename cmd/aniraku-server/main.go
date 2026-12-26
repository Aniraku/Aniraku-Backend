package main

import (
	"context"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog"

	"github.com/Aniraku/Aniraku-Backend/internal/api"
	"github.com/Aniraku/Aniraku-Backend/internal/api/v1"
	"github.com/Aniraku/Aniraku-Backend/internal/config"
)

var (
	Version   = "0.1.0"
	Commit    = "dev"
	BuildDate = "unknown"
)

// buildLogger constructs the process logger from the logging config.
// JSON (machine-readable) is the default for production; the pretty
// ConsoleWriter is a developer affordance enabled by debug mode or an
// explicit `logging.format: console`. The returned logger is also stored
// globally so libraries that log before NewRouter (or during fatal config
// errors) share the same level and format.
func buildLogger(cfg *config.Config) zerolog.Logger {
	// JSON (default): write JSON lines directly to stderr. A zero-value
	// ConsoleWriter must never reach zerolog.New, its nil Out makes the
	// first log write panic with a nil-pointer dereference (bytes.Buffer
	// wrapping a nil writer).
	var log zerolog.Logger
	switch strings.ToLower(strings.TrimSpace(cfg.Logging.Format)) {
	case "console":
		log = zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339}).With().Timestamp().Logger()
	default:
		log = zerolog.New(os.Stderr).With().Timestamp().Logger()
	}

	var level zerolog.Level
	switch strings.ToLower(strings.TrimSpace(cfg.Logging.Level)) {
	case "trace":
		level = zerolog.TraceLevel
	case "debug":
		level = zerolog.DebugLevel
	case "warn", "warning":
		level = zerolog.WarnLevel
	case "error":
		level = zerolog.ErrorLevel
	case "fatal":
		level = zerolog.FatalLevel
	default:
		// "info" and anything unrecognized: fail safe to info.
		level = zerolog.InfoLevel
	}
	zerolog.SetGlobalLevel(level)
	return log
}

func main() {
	// Provisional logger for startup/config errors, before config.Load can
	// populate logging.level/format. Always writes to stderr.
	log := zerolog.New(os.Stderr).With().Timestamp().Logger()

	cfg, err := config.Load(configPath())
	if err != nil {
		log.Fatal().Err(err).Msg("failed to load config")
	}

	log = buildLogger(cfg)

	if cfg.Server.Debug {
		// Debug mode implies the developer experience: pretty console output
		// at debug level, regardless of the configured format.
		zerolog.SetGlobalLevel(zerolog.DebugLevel)
		log = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})
	}

	v1.Version = Version
	v1.Commit = Commit
	v1.BuildDate = BuildDate

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	startMemWatch(ctx, stop, log)
	startLocalPprof(ctx, log)

	router, rl := api.NewRouter(cfg, log)
	defer rl.Stop()

	addr := cfg.Server.Addr()
	if addr == ":" {
		addr = "127.0.0.1:43211"
	}

	srv := &http.Server{
		Addr:         addr,
		Handler:      router,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		log.Info().
			Str("addr", addr).
			Str("version", Version).
			Str("commit", Commit).
			Str("build_date", BuildDate).
			Str("log_level", zerolog.GlobalLevel().String()).
			Msg("Aniraku server starting")

		// Start dynamic CDN allowlist cleanup (runs every hour)
		go func() {
			ticker := time.NewTicker(1 * time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					v1.CleanupDynamicCDNEntries()
					log.Debug().Int("dynamic_cdn_count", v1.GetDynamicCDNCount()).Msg("cleaned up dynamic CDN entries")
				case <-ctx.Done():
					return
				}
			}
		}()

		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("server failed")
		}
	}()

	<-ctx.Done()
	log.Info().Msg("shutting down...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error().Err(err).Msg("server shutdown error")
	}

	log.Info().Msg("server stopped")
}

// configPath extracts the --config flag without pulling in a flag package:
// the server has exactly one flag and the value is the next argv entry.
func configPath() string {
	args := os.Args[1:]
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "--config" {
			return args[i+1]
		}
	}
	return ""
}

const defaultMemRestartMB = 2800

// memRestartLimitMB reads ANIRAKU_MEM_RESTART_MB: 0/off disables the watchdog,
// empty defaults to 2800 MB (safely under MemoryHigh=3G / MemoryMax=3.5G).
func memRestartLimitMB() int64 {
	v := strings.TrimSpace(os.Getenv("ANIRAKU_MEM_RESTART_MB"))
	if v == "" {
		return defaultMemRestartMB
	}
	if v == "0" || strings.EqualFold(v, "off") {
		return 0
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return defaultMemRestartMB
	}
	return n
}

// processRSSBytes reads resident set size from /proc/self/statm (0 if
// unreadable, which simply disables the RSS trigger on that platform).
func processRSSBytes() int64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(b))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || pages < 0 {
		return 0
	}
	return pages * int64(os.Getpagesize())
}

// memoryWatchdogTripped counts consecutive samples over the limit and trips
// on the second one (at least 30s apart), avoiding a single-sample spike.
// limitBytes <= 0 disables it.
func memoryWatchdogTripped(rssBytes, limitBytes int64, consecutive *int) bool {
	if limitBytes <= 0 || rssBytes <= limitBytes {
		*consecutive = 0
		return false
	}
	*consecutive++
	if *consecutive < 2 {
		return false
	}
	*consecutive = 0
	return true
}

// isLoopbackListenAddr reports whether addr binds only to loopback.
func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// startMemWatch logs memory every 5 minutes (and when approaching the limit)
// and triggers a graceful shutdown + systemd restart before the cgroup hits
// MemoryHigh/MemoryMax and stalls requests. ANIRAKU_MEM_RESTART_MB overrides
// the limit; 0 disables the restart trigger.
func startMemWatch(ctx context.Context, stop context.CancelFunc, log zerolog.Logger) {
	limitMB := memRestartLimitMB()
	limitBytes := limitMB << 20
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		consecutive := 0
		lastLog := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				rss := processRSSBytes()
				near := limitBytes > 0 && rss > limitBytes*85/100
				if now.Sub(lastLog) >= 5*time.Minute || near {
					log.Info().
						Int64("rss_mb", rss>>20).
						Uint64("heap_alloc_mb", ms.HeapAlloc>>20).
						Uint64("heap_sys_mb", ms.HeapSys>>20).
						Uint64("sys_mb", ms.Sys>>20).
						Uint32("num_gc", ms.NumGC).
						Int("goroutines", runtime.NumGoroutine()).
						Msg("memory snapshot")
					lastLog = now
				}
				if memoryWatchdogTripped(rss, limitBytes, &consecutive) {
					log.Error().
						Int64("rss_mb", rss>>20).
						Int64("limit_mb", limitMB).
						Msg("memory watchdog: graceful restart before memory pressure stalls the service")
					stop()
					return
				}
			}
		}
	}()
}

// startLocalPprof optionally exposes net/http/pprof on a loopback-only
// address (ANIRAKU_PPROF_LISTEN=127.0.0.1:6060) so a heap profile can be
// pulled over SSH without admin auth. Non-loopback values are rejected.
func startLocalPprof(ctx context.Context, log zerolog.Logger) {
	addr := strings.TrimSpace(os.Getenv("ANIRAKU_PPROF_LISTEN"))
	if addr == "" {
		return
	}
	if !isLoopbackListenAddr(addr) {
		log.Warn().Str("addr", addr).Msg("ignoring ANIRAKU_PPROF_LISTEN: must bind loopback (e.g. 127.0.0.1:6060)")
		return
	}
	srv := &http.Server{Addr: addr, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	go func() {
		log.Info().Str("addr", addr).Msg("local pprof listening (loopback only)")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Warn().Err(err).Str("addr", addr).Msg("local pprof listener failed")
		}
	}()
}
