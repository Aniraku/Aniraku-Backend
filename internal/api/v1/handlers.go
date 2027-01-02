package v1

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"crypto/tls"

	utls "github.com/refraction-networking/utls"
	"github.com/rs/zerolog"
	"golang.org/x/net/http2"

	"github.com/Aniraku/Aniraku-Backend/internal/config"
	"github.com/Aniraku/Aniraku-Backend/internal/netguard"
	"github.com/Aniraku/Aniraku-Backend/internal/streaming"
)

var (
	Version   = "0.1.0"
	Commit    = "dev"
	BuildDate = "unknown"
)

type Handlers struct {
	cfg            *config.Config
	log            zerolog.Logger
	stream         *streaming.Manager
	h2Client       *http.Client
	h1Client       *http.Client
	httpClient     *http.Client
	goTLSClient    *http.Client
	downloadClient *http.Client

	// Media-proxy clients: same transports as their API counterparts but
	// WITHOUT http.Client.Timeout. That timeout is end-to-end, it covers
	// streaming the response body, so a 30s cap aborts large/slow HLS
	// segments mid-transfer and the browser sees ERR_INCOMPLETE_CHUNKED_ENCODING.
	// Boundaries for these clients: 15s dial timeout, 30s response-header
	// timeout (h1), and the proxy request's context (client disconnect).
	proxyH2Client     *http.Client
	proxyH1Client     *http.Client
	proxyHTTPClient   *http.Client
	proxyGoTLSClient  *http.Client
	proxyGoTLS4Client *http.Client
	// segmentProxyClient fetches FlixCloud segment-CDN objects through an
	// operator-configured egress (ANIRAKU_SEGMENT_PROXY) when set; nil =
	// direct VPS egress (segment CDNs currently refuse it, see proxy.go).
	segmentProxyClient *http.Client
	// flixPool is the public free-proxy egress pool for FlixCloud
	// segment/subtitle CDNs (ANIRAKU_SEGMENT_FREE_POOL=1); tried before
	// segmentProxyClient, which in turn is tried before direct egress.
	flixPool *flixFreePool
	keyCache sync.Map
	// Browse/trending cache with TTL
	browseCache    sync.Map
	browseCacheTTL time.Duration
	anilistClient  *anilistClient
	// In-flight OAuth handshakes for MAL/AniList sync: state -> pendingOAuth.
	syncPending sync.Map

	// --- Resilience layer ---
	anilistCircuit  *circuitBreaker
	anilistInflight sync.Map // request deduplication
	providerHealth  sync.Map // provider -> *providerHealth

	// Notification scheduler state (airing book + bounded dedupe); see
	// notify.go. Initialized lazively via notifier().
	notifyState *notifierState
	notifyOnce  sync.Once
	sweepBusy   atomic.Bool

	// Episodes response cache (see catalog.go episodesCacheGet).
	episodesOnce  sync.Once
	episodesMu    sync.Mutex
	episodesCache map[int]episodesCacheEntry
}

func NewHandlers(cfg *config.Config, log zerolog.Logger) *Handlers {
	resolver := &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 15 * time.Second}).DialContext(ctx, "udp", "8.8.8.8:53")
		},
	}
	baseDialer := &net.Dialer{
		Timeout:  15 * time.Second,
		Resolver: resolver,
		// SSRF guard: every outbound socket this server dials passes through
		// this check on the final resolved IP. This is the authoritative
		// boundary that defeats DNS rebinding and redirects, because any
		// connection to a private address must eventually dial it here.
		Control: netguard.Control,
	}

	h2Transport := &http2.Transport{
		// Idle connections otherwise never close (x/net/http2 default 0), so
		// rotating CDN hosts accumulate open sockets/FDs for the process lifetime.
		IdleConnTimeout: 90 * time.Second,
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			conn, err := baseDialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				conn.Close()
				return nil, err
			}
			tlsConn := utls.UClient(conn, &utls.Config{ServerName: host}, utls.HelloChrome_Auto)
			if err := tlsConn.Handshake(); err != nil {
				conn.Close()
				return nil, err
			}
			return tlsConn, nil
		},
	}
	h1Transport := &http.Transport{
		DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := baseDialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				conn.Close()
				return nil, err
			}
			tlsConn := utls.UClient(conn, &utls.Config{ServerName: host}, utls.HelloChrome_Auto)
			if err := tlsConn.Handshake(); err != nil {
				conn.Close()
				return nil, err
			}
			return tlsConn, nil
		},
		MaxIdleConnsPerHost: 60,
		IdleConnTimeout:     90 * time.Second,
		// Bounds how long a no-timeout proxy client waits for response
		// headers from a stalled CDN; the body itself is unbounded.
		ResponseHeaderTimeout: 30 * time.Second,
	}

	httpClient := &http.Client{
		Timeout:   30 * time.Second,
		Transport: &http.Transport{DialContext: baseDialer.DialContext},
		// Never follow redirects server-side. hls.js re-requests the
		// redirected URL through the proxy itself; following here would let
		// an upstream bounce the server at any internal endpoint.
		CheckRedirect: netguard.NoRedirects,
	}
	goTLSClient := &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			DialContext:         baseDialer.DialContext,
			MaxIdleConnsPerHost: 60,
			IdleConnTimeout:     90 * time.Second,
		},
		CheckRedirect: netguard.NoRedirects,
	}
	h := &Handlers{
		cfg:         cfg,
		log:         log,
		stream:      streaming.NewManager(log),
		h2Client:    &http.Client{Timeout: 30 * time.Second, Transport: h2Transport, CheckRedirect: netguard.NoRedirects},
		h1Client:    &http.Client{Timeout: 30 * time.Second, Transport: h1Transport, CheckRedirect: netguard.NoRedirects},
		httpClient:  httpClient,
		goTLSClient: goTLSClient,
		// Media-proxy variants: no end-to-end Timeout so segment bodies can
		// stream for as long as the client keeps reading (see struct comment).
		proxyH2Client: &http.Client{Transport: h2Transport, CheckRedirect: netguard.NoRedirects},
		proxyH1Client: &http.Client{Transport: h1Transport, CheckRedirect: netguard.NoRedirects},
		proxyHTTPClient: &http.Client{
			Transport: &http.Transport{
				DialContext:           baseDialer.DialContext,
				MaxIdleConnsPerHost:   60,
				IdleConnTimeout:       90 * time.Second,
				ResponseHeaderTimeout: 30 * time.Second,
			},
			CheckRedirect: netguard.NoRedirects,
		},
		proxyGoTLSClient: &http.Client{
			Transport: &http.Transport{
				DialContext:           baseDialer.DialContext,
				MaxIdleConnsPerHost:   60,
				IdleConnTimeout:       90 * time.Second,
				ResponseHeaderTimeout: 30 * time.Second,
			},
			CheckRedirect: netguard.NoRedirects,
		},
		// Same as above but IPv4-only: Cloudflare blocks IPv6 egress outright
		// on some hosts (VPS gets 403/1106), so this is the last-resort
		// fallback in doRequest.
		proxyGoTLS4Client: &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					return baseDialer.DialContext(ctx, "tcp4", addr)
				},
				MaxIdleConnsPerHost:   60,
				IdleConnTimeout:       90 * time.Second,
				ResponseHeaderTimeout: 30 * time.Second,
			},
			CheckRedirect: netguard.NoRedirects,
		},
		// Full-file downloads: no client timeout (the request context bounds
		// the transfer), SSRF-guarded transport, redirects refused.
		downloadClient: netguard.NewHTTPClient(0),
		browseCacheTTL: 5 * time.Minute, // 5 min cache for browse/trending
	}
	h.anilistClient = newAnilistClient(h)
	// Opaque media links: when PROXY_LINK_KEY is set (32-byte hex), /servers
	// and /stream mint /proxy?k= tokens sealing raw URLs + scraper cookies;
	// the proxy resolves them server-side. Unset = legacy raw-URL responses.
	if !proxyLinkInit(os.Getenv("PROXY_LINK_KEY")) {
		h.log.Warn().Msg("PROXY_LINK_KEY invalid or unset, opaque links disabled")
	}
	h.segmentProxyClient = buildSegmentRelayClient(os.Getenv("ANIRAKU_SEGMENT_RELAY_URL"), os.Getenv("ANIRAKU_SEGMENT_RELAY_KEY"), h.log)
	if h.segmentProxyClient == nil {
		h.segmentProxyClient = buildSegmentProxyClient(os.Getenv("ANIRAKU_SEGMENT_PROXY"), h.log)
		if flixFreePoolEnabled(os.Getenv("ANIRAKU_SEGMENT_FREE_POOL")) {
			h.flixPool = newFlixFreePool(h.log)
		}
	}
	h.anilistCircuit = newCircuitBreaker()

	// AnikotoTV resolves directly from megaplay.buzz (AniList/MAL-keyed);
	// no show-mapping state is needed.

	// Anikoto-verified hosts (probeHLS-passed stream hosts, subtitle hosts,
	// download hosts) feed the media-proxy CDN allowlist as they surface, so
	// provider CDN rotation never 403s at the proxy gate.
	h.stream.SetHostLearner(func(host string) { LearnHostFromPlaylist(host) })

	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for range ticker.C {
			h.pruneHandlerCaches()
			// Evict the AniList GraphQL-proxy cache (fresh TTL is 5m; stale
			// fallback entries are kept at most 1h under a byte budget).
			h.anilistClient.evictStale()
			h.anilistClient.evictOldest()
			pruneMALRemoteCache()
			pruneAnilistViewerIDCache()
			pruneTrackCache()
			pruneLogoCache()
			pruneProxyTransportMemo()
		}
	}()

	if h.cfg.Supabase.URL != "" && h.cfg.Supabase.ServiceKey != "" {
		go h.runSourceNotifier(context.Background())
	} else {
		h.log.Warn().Msg("source notifier disabled: supabase service key missing")
	}

	return h
}

const (
	keyCacheMaxEntries    = 512
	browseCacheMaxEntries = 512
)

func (h *Handlers) pruneHandlerCaches() {
	now := time.Now()
	h.keyCache.Range(func(k, v any) bool {
		entry, ok := v.(keyCacheEntry)
		if ok && now.Sub(entry.fetchedAt) > 10*time.Minute {
			h.keyCache.Delete(k)
		}
		return true
	})
	h.browseCache.Range(func(k, v any) bool {
		entry, ok := v.(browseCacheEntry)
		if ok && now.Sub(entry.fetchedAt) > h.browseCacheTTL {
			h.browseCache.Delete(k)
		}
		return true
	})
	trimSyncMapCount(&h.keyCache, keyCacheMaxEntries)
	trimSyncMapCount(&h.browseCache, browseCacheMaxEntries)
}

// trimSyncMapCount caps a sync.Map at max entries by deleting arbitrary keys.
// Only used for TTL caches where every entry is short-lived and eviction is a
// harmless cache miss.
func trimSyncMapCount(m *sync.Map, max int) {
	count := 0
	m.Range(func(_, _ any) bool { count++; return true })
	for count > max {
		m.Range(func(k, _ any) bool {
			m.Delete(k)
			count--
			return count > max
		})
	}
}

func (h *Handlers) respondJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func (h *Handlers) respondError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
func (h *Handlers) Health(w http.ResponseWriter, r *http.Request) {
	h.respondJSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"uptime_seconds": int64(time.Since(metricsStartedAt).Seconds()),
		"version":        Version,
	})
}

// RootHealth answers GET /health (service root): same liveness signal as
// the versioned endpoint for load balancers and uptime monitors that
// probe the bare domain.
func (h *Handlers) RootHealth(w http.ResponseWriter, r *http.Request) {
	h.respondJSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"message":        "we are alive bois",
		"uptime_seconds": int64(time.Since(metricsStartedAt).Seconds()),
		"version":        Version,
	})
}

func (h *Handlers) Version(w http.ResponseWriter, r *http.Request) {
	h.respondJSON(w, http.StatusOK, map[string]string{
		"version": Version,
		"commit":  Commit,
		"date":    BuildDate,
	})
}
