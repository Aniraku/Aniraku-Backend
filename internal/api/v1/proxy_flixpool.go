package v1

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Aniraku/Aniraku-Backend/internal/netguard"
	"github.com/rs/zerolog"
	"golang.org/x/net/proxy"
)

// FlixCloud segment/subtitle CDNs (lostdreamland.cc, vault-*.shadowcdn.top,
// ...) refuse datacenter egress -- the VPS IP and the operator's configured
// ANIRAKU_SEGMENT_PROXY exit both answer 404 {"error":"Item not found"} --
// while residential IPs get the real bytes. This pool scrapes the public
// Geonode proxy list, keeps only non-hosting (residential ISP) candidates,
// probes them against a real FlixCloud object, and holds the ones that
// actually serve a segment at usable speed. Each request takes the
// least-loaded healthy proxy (ties to the fastest), so sequential segments
// ride the fastest exit and parallel ones spread across the set; a failed
// attempt fails over to the next candidate.
const (
	flixFreePoolGeoAPI = "https://proxylist.geonode.com/api/proxy-list?limit=100&sort_by=lastChecked&sort_type=desc&protocols=http%2Chttps%2Csocks4%2Csocks5&page="
	flixFreePoolPages  = 10

	// Default probe objects: a real FlixCloud sidecar subtitle and a real
	// segment from a public catalog title. Replaced at runtime by whatever
	// live FlixCloud object URLs the proxy actually fetches (noteURL), so a
	// retired object cannot poison health checks.
	flixFreePoolDefaultSub = "https://lostdreamland.cc/subtitles/46964815-8f2e-4ead-893f-aa0a77996921/46964815-8f2e-4ead-893f-aa0a77996921_eng_10.srt"
	flixFreePoolDefaultSeg = "https://lostdreamland.cc/v1/46964815-8f2e-4ead-893f-aa0a77996921/seg-0-f1-v1-a0.webp"
	flixFreePoolUA         = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

	flixFreePoolRefresh  = 15 * time.Minute
	flixFreePoolProbeJob = 6 * time.Second
	flixFreePoolSpeedJob = 14 * time.Second
	// A segment body that stalls this long is aborted so the player gets an
	// error (and retries) instead of an indefinite spinner.
	flixFreePoolStall      = 10 * time.Second
	flixFreePoolSpeedBytes = 512 << 10
	flixFreePoolMinBytes   = 128 << 10
	// Real-time HLS playback needs a proxy that can move a ~2-3 MB segment
	// in well under its ~6s duration; the freed Geonode residential exits
	// top out around 200-350 KB/s, so only those are kept.
	flixFreePoolMinKBps     = 150
	flixFreePoolMaxHealthy  = 8
	flixFreePoolProbeWorker = 60
	flixFreePoolSpeedWorker = 20
	flixFreePoolMaxAttempts = 3
	flixFreePoolMaxFails    = 3
)

var errFlixFreePoolEmpty = errors.New("flix free proxy pool has no healthy proxies")

// flixFreePool is an egress pool for FlixCloud segment/subtitle fetches.
type flixFreePool struct {
	log  zerolog.Logger
	api  string
	http *http.Client // geonode list + health probe fetches (direct)

	attemptTimeout time.Duration
	refresh        time.Duration

	probeURL atomic.Value // string: subtitle probe target
	segURL   atomic.Value // string: segment probe/speed target

	mu      sync.RWMutex
	healthy []*freeProxy
}

type freeProxy struct {
	url      string
	client   *http.Client
	fails    atomic.Int32
	inflight atomic.Int32 // active body transfers; least-loaded is picked first
	kbps     int          // measured probe throughput, 0 until scored
}

// flixFreePoolEnabled reports whether ANIRAKU_SEGMENT_FREE_POOL opts in.
func flixFreePoolEnabled(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

func newFlixFreePool(log zerolog.Logger) *flixFreePool {
	p := &flixFreePool{
		log:            log,
		api:            flixFreePoolGeoAPI,
		http:           netguard.NewHTTPClient(20 * time.Second),
		attemptTimeout: 5 * time.Second,
		refresh:        flixFreePoolRefresh,
	}
	p.probeURL.Store(flixFreePoolDefaultSub)
	p.segURL.Store(flixFreePoolDefaultSeg)
	go p.run()
	return p
}

func (p *flixFreePool) run() {
	p.refreshOnce()
	t := time.NewTicker(p.refresh)
	defer t.Stop()
	for range t.C {
		p.refreshOnce()
	}
}

// noteURL keeps the health-check probe targets tied to live FlixCloud object
// URLs as they pass through the proxy.
func (p *flixFreePool) noteURL(u *url.URL) {
	if u == nil {
		return
	}
	host := strings.ToLower(u.Hostname())
	if host == "" || strings.HasSuffix(host, "flixcloud.cc") {
		return
	}
	pth := strings.ToLower(u.Path)
	switch {
	case strings.Contains(pth, "/subtitles/"):
		p.probeURL.Store(u.String())
	case strings.Contains(pth, "/seg-") || strings.HasSuffix(pth, ".webp") || strings.HasSuffix(pth, ".png") || strings.HasSuffix(pth, ".ts"):
		p.segURL.Store(u.String())
	}
}

// flixSubtitleProbeTargets returns target plus its FlixCloud sibling-host
// mirror (deduped) so the stage-1 probe succeeds if either subtitle CDN serves.
func flixSubtitleProbeTargets(target string) []string {
	u, err := url.Parse(target)
	if err != nil {
		return nil
	}
	out := []string{target}
	if alt := flixSubtitleAltURL(u); alt != nil {
		out = append(out, alt.String())
	}
	return out
}

func (p *flixFreePool) snapshot() []*freeProxy {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]*freeProxy, 0, len(p.healthy))
	for _, c := range p.healthy {
		if c.fails.Load() < flixFreePoolMaxFails {
			out = append(out, c)
		}
	}
	return out
}

// Do fetches req through the healthy proxy set. The least-loaded proxy is
// picked first (ties resolve to the faster proxy, since healthy is sorted
// by measured speed), so sequential segment fetches ride the fastest exit
// and parallel ones spread across the set. Up to flixFreePoolMaxAttempts
// candidates are tried per request, failing over on any error.
func (p *flixFreePool) Do(req *http.Request) (*http.Response, error) {
	cands := p.snapshot()
	if len(cands) == 0 {
		return nil, errFlixFreePoolEmpty
	}
	tried := make(map[*freeProxy]bool, len(cands))
	attempts := flixFreePoolMaxAttempts
	if attempts > len(cands) {
		attempts = len(cands)
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		c := p.pick(cands, tried)
		if c == nil {
			break
		}
		tried[c] = true
		resp, err := p.try(c, req)
		if err == nil {
			c.fails.Store(0)
			return resp, nil
		}
		c.fails.Add(1)
		lastErr = err
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
	}
	if lastErr == nil {
		lastErr = errFlixFreePoolEmpty
	}
	return nil, lastErr
}

// pick chooses the next untried candidate: proxies that have not failed
// since the last refresh first, then least in-flight, ties going to the
// earlier (faster) entry.
func (p *flixFreePool) pick(cands []*freeProxy, tried map[*freeProxy]bool) *freeProxy {
	var best *freeProxy
	for _, c := range cands {
		if tried[c] {
			continue
		}
		if best == nil || betterProxy(c, best) {
			best = c
		}
	}
	return best
}

func betterProxy(a, b *freeProxy) bool {
	aBad, bBad := a.fails.Load() > 0, b.fails.Load() > 0
	if aBad != bBad {
		return !aBad
	}
	return a.inflight.Load() < b.inflight.Load()
}

// try runs one attempt against one proxy. A timer bounds the header phase
// (dead/blackholed proxies); once headers arrive the timer is disarmed and
// the request context stays alive until the caller closes resp.Body, so
// segment bodies stream at full length. The proxy's in-flight count is
// held until the body is closed.
func (p *flixFreePool) try(c *freeProxy, req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancel(req.Context())
	timer := time.AfterFunc(p.attemptTimeout, cancel)
	r2 := req.Clone(ctx)
	c.inflight.Add(1)
	resp, err := c.client.Transport.RoundTrip(r2)
	if !timer.Stop() {
		c.inflight.Add(-1)
		if err == nil && resp != nil {
			resp.Body.Close()
		}
		cancel()
		return nil, context.DeadlineExceeded
	}
	if err != nil {
		c.inflight.Add(-1)
		cancel()
		return nil, err
	}
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound || isRetryableUpstreamStatus(resp.StatusCode) {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		c.inflight.Add(-1)
		cancel()
		return nil, fmt.Errorf("free proxy %s: upstream %d", c.url, resp.StatusCode)
	}
	// One in-flight slot stays held until the body is closed. A watchdog
	// aborts the transfer if the proxy stops delivering bytes mid-body, so
	// the player sees an error instead of hanging.
	var lastRead atomic.Int64
	lastRead.Store(time.Now().UnixNano())
	go func() {
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				if now.Sub(time.Unix(0, lastRead.Load())) > flixFreePoolStall {
					cancel()
					return
				}
			}
		}
	}()
	resp.Body = &cancelOnCloseBody{ReadCloser: resp.Body, cancel: cancel, lastRead: &lastRead,
		onClose: func() { c.inflight.Add(-1) }}
	return resp, nil
}

type cancelOnCloseBody struct {
	io.ReadCloser
	cancel   context.CancelFunc
	lastRead *atomic.Int64
	onClose  func()
}

func (b *cancelOnCloseBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 && b.lastRead != nil {
		b.lastRead.Store(time.Now().UnixNano())
	}
	return n, err
}

func (b *cancelOnCloseBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	if b.onClose != nil {
		b.onClose()
	}
	return err
}

// refreshOnce fetches the Geonode list, filters hosting providers out,
// probes every remaining candidate for reachability and speed against a
// real FlixCloud object, and swaps in the healthy set.
func (p *flixFreePool) refreshOnce() {
	started := time.Now()
	cands, err := p.fetchCandidates()
	if err != nil {
		p.log.Warn().Err(err).Msg("flix free pool: geonode list fetch failed, keeping previous set")
		return
	}
	probeURL, _ := p.probeURL.Load().(string)
	segURL, _ := p.segURL.Load().(string)
	if probeURL == "" {
		probeURL = flixFreePoolDefaultSub
	}
	if segURL == "" {
		segURL = flixFreePoolDefaultSeg
	}

	// Stage 1: can this proxy reach a real FlixCloud subtitle at all? The
	// subtitle CDN mirrors live on sibling hosts and an object can be missing
	// on one (or be datacenter-blocked there), so one reachable host is enough.
	probeReach := func(targets []string) []*freeProxy {
		return p.runStage(cands, flixFreePoolProbeWorker, func(c *freeProxy) bool {
			for _, target := range targets {
				body, ok := p.rangedGet(c, target, 1023, flixFreePoolProbeJob)
				if ok && len(body) > 0 && body[0] != '{' {
					return true
				}
			}
			return false
		})
	}
	targets := flixSubtitleProbeTargets(probeURL)
	if len(targets) == 0 {
		targets = []string{flixFreePoolDefaultSub}
	}
	reach := probeReach(targets)
	if len(reach) == 0 && len(targets) == 1 && targets[0] != flixFreePoolDefaultSub {
		reach = probeReach([]string{flixFreePoolDefaultSub})
	}

	// Stage 2: can it move a meaningful chunk of a real video segment, and
	// how fast? Sort fastest first; round-robin spreads load over the set.
	type scored struct {
		c    *freeProxy
		kbps int
	}
	var scoredList []scored
	var smu sync.Mutex
	p.runStage(reach, flixFreePoolSpeedWorker, func(c *freeProxy) bool {
		t0 := time.Now()
		body, ok := p.rangedGet(c, segURL, flixFreePoolSpeedBytes-1, flixFreePoolSpeedJob)
		if !ok || len(body) < flixFreePoolMinBytes {
			return false
		}
		elapsed := time.Since(t0).Seconds()
		if elapsed <= 0 {
			elapsed = 0.001
		}
		kbps := int(float64(len(body)) / elapsed / 1024)
		if kbps < flixFreePoolMinKBps {
			return false
		}
		smu.Lock()
		scoredList = append(scoredList, scored{c: c, kbps: kbps})
		smu.Unlock()
		return false // terminal stage: the callback records results itself
	})
	sort.Slice(scoredList, func(i, j int) bool { return scoredList[i].kbps > scoredList[j].kbps })
	if len(scoredList) > flixFreePoolMaxHealthy {
		scoredList = scoredList[:flixFreePoolMaxHealthy]
	}
	next := make([]*freeProxy, 0, len(scoredList))
	for _, s := range scoredList {
		s.c.kbps = s.kbps
		next = append(next, s.c)
	}
	p.mu.Lock()
	p.healthy = next
	p.mu.Unlock()
	total := len(cands)
	p.log.Info().Int("candidates", total).Int("reachable", len(reach)).Int("healthy", len(next)).
		Dur("took", time.Since(started)).Msg("flix free pool: refreshed")
}

// runStage runs work over items with a worker cap, returning the items whose
// callback returned true. A nil list yields an empty result.
func (p *flixFreePool) runStage(items []*freeProxy, workers int, work func(*freeProxy) bool) []*freeProxy {
	if len(items) == 0 {
		return nil
	}
	sem := make(chan struct{}, workers)
	out := make([]*freeProxy, len(items))
	var wg sync.WaitGroup
	for i, c := range items {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, c *freeProxy) {
			defer wg.Done()
			defer func() { <-sem }()
			if work(c) {
				out[i] = c
			}
		}(i, c)
	}
	wg.Wait()
	res := out[:0]
	for _, c := range out {
		if c != nil {
			res = append(res, c)
		}
	}
	return res
}

// rangedGet GETs rawURL through c with a byte range, returning the capped
// body and whether the upstream answered 200/206.
func (p *flixFreePool) rangedGet(c *freeProxy, rawURL string, lastByte int, timeout time.Duration) ([]byte, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, false
	}
	req.Header.Set("User-Agent", flixFreePoolUA)
	req.Header.Set("Referer", "https://flixcloud.cc/")
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", lastByte))
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		return nil, false
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(lastByte)+1))
	if err != nil {
		return nil, false
	}
	return body, true
}

type geonodeProxy struct {
	IP        string   `json:"ip"`
	Port      string   `json:"port"`
	Protocols []string `json:"protocols"`
	Country   string   `json:"country"`
	Org       string   `json:"org"`
	ISP       string   `json:"isp"`
}

// geonodeHostingWords marks datacenter/cloud ISPs: FlixCloud serves
// residential IPs only (verified: VPS, Oracle and Hurricane Electric exits
// answer 404 {"error":"Item not found"}), so hosting candidates are dropped
// before the expensive probe stages.
var geonodeHostingWords = []string{
	"hetzner", "digitalocean", "contabo", "ovh", "oracle", "amazon", "aws",
	"google", "microsoft", "azure", "cloudflare", "linode", "akamai",
	"vultr", "choopa", "leaseweb", "scaleway", "alibaba", "tencent",
	"huawei", "m247", "datacamp", "cdn77", "hostinger", "ionos",
	"racknerd", "colocrossing", "psychz", "quadranet", "timeweb",
	"selectel", "hosting", "datacenter", "data center", "vps", "server",
	"cloud", "gmbh", "s.a.", "sarl", "b.v.",
}

func geonodeIsHosting(r geonodeProxy) bool {
	s := strings.ToLower(r.Org + " " + r.ISP)
	for _, w := range geonodeHostingWords {
		if strings.Contains(s, w) {
			return true
		}
	}
	return false
}

// proxyURLFor picks the first supported protocol on a geonode row.
func proxyURLFor(r geonodeProxy) string {
	host := net.JoinHostPort(strings.TrimSpace(r.IP), strings.TrimSpace(r.Port))
	switch {
	case len(r.Protocols) == 0:
		return ""
	case r.Protocols[0] == "http" || r.Protocols[0] == "https":
		return "http://" + host
	case r.Protocols[0] == "socks5":
		return "socks5h://" + host
	case r.Protocols[0] == "socks4":
		return "socks4a://" + host
	}
	return ""
}

// fetchCandidates pulls the Geonode pages and turns the non-hosting rows into
// ready-to-use proxy clients.
func (p *flixFreePool) fetchCandidates() ([]*freeProxy, error) {
	type pageResult struct {
		rows []geonodeProxy
		err  error
	}
	pages := flixFreePoolPages
	results := make([]pageResult, pages)
	var wg sync.WaitGroup
	for i := 0; i < pages; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			u := p.api + strconv.Itoa(i+1)
			resp, err := p.http.Get(u)
			if err != nil {
				results[i].err = err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				results[i].err = fmt.Errorf("geonode page %d: status %d", i+1, resp.StatusCode)
				return
			}
			var payload struct {
				Data []geonodeProxy `json:"data"`
			}
			if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&payload); err != nil {
				results[i].err = err
				return
			}
			results[i].rows = payload.Data
		}(i)
	}
	wg.Wait()
	var rows []geonodeProxy
	var firstErr error
	for _, r := range results {
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
			}
			continue
		}
		rows = append(rows, r.rows...)
	}
	if len(rows) == 0 && firstErr != nil {
		return nil, firstErr
	}
	seen := make(map[string]bool, len(rows))
	out := make([]*freeProxy, 0, len(rows)/2)
	for _, r := range rows {
		if geonodeIsHosting(r) {
			continue
		}
		raw := proxyURLFor(r)
		if raw == "" || seen[raw] {
			continue
		}
		seen[raw] = true
		tr, err := buildFreeProxyTransport(raw)
		if err != nil {
			continue
		}
		out = append(out, &freeProxy{
			url:    raw,
			client: &http.Client{Transport: tr, CheckRedirect: netguard.NoRedirects},
		})
	}
	if len(out) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// buildFreeProxyTransport builds an HTTP transport that dials through the
// candidate proxy. The dial sits behind netguard.Control so a list entry
// pointing at a private IP can never become an SSRF hop.
func buildFreeProxyTransport(raw string) (*http.Transport, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("invalid proxy url")
	}
	tr := &http.Transport{
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   8 * time.Second,
		ResponseHeaderTimeout: flixFreePoolProbeJob,
		ForceAttemptHTTP2:     false,
	}
	dialer := &net.Dialer{Timeout: 8 * time.Second, KeepAlive: 20 * time.Second, Control: netguard.Control}
	switch u.Scheme {
	case "http", "https":
		tr.Proxy = http.ProxyURL(u)
		tr.DialContext = dialer.DialContext
	case "socks5", "socks5h", "socks4", "socks4a":
		if u.Scheme == "socks4" || u.Scheme == "socks4a" {
			sd := &socks4Dialer{proxyAddr: u.Host, dialer: dialer}
			tr.DialContext = sd.DialContext
			return tr, nil
		}
		var auth *proxy.Auth
		if u.User != nil {
			pw, _ := u.User.Password()
			auth = &proxy.Auth{User: u.User.Username(), Password: pw}
		}
		d, derr := proxy.SOCKS5("tcp", u.Host, auth, dialer)
		if derr != nil {
			return nil, derr
		}
		tr.DialContext = dialContextOf(d)
	default:
		return nil, fmt.Errorf("unsupported proxy scheme %q", u.Scheme)
	}
	return tr, nil
}

// socks4Dialer dials a target through a SOCKS4/4a proxy (Geonode lists a
// handful of socks4-only residential exits). SOCKS4a resolves the target
// hostname at the proxy, so no local DNS is needed.
type socks4Dialer struct {
	proxyAddr string
	dialer    *net.Dialer
}

func (d *socks4Dialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return nil, fmt.Errorf("socks4: invalid port %q", portStr)
	}
	conn, err := d.dialer.DialContext(ctx, "tcp", d.proxyAddr)
	if err != nil {
		return nil, err
	}
	req := []byte{0x04, 0x01, byte(port >> 8), byte(port), 0, 0, 0, 1, 0x00}
	if ip := net.ParseIP(host).To4(); ip != nil {
		copy(req[4:8], ip)
	} else {
		req = append(req, host...)
		req = append(req, 0x00)
	}
	deadline := time.Now().Add(8 * time.Second)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = conn.SetDeadline(deadline)
	if _, err := conn.Write(req); err != nil {
		conn.Close()
		return nil, err
	}
	reply := make([]byte, 8)
	if _, err := io.ReadFull(conn, reply); err != nil {
		conn.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	if reply[1] != 0x5a {
		conn.Close()
		return nil, fmt.Errorf("socks4: request rejected (status 0x%02x)", reply[1])
	}
	return conn, nil
}
