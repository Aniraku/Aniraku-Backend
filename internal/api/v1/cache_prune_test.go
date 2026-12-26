package v1

import (
	"testing"
	"time"
)

func TestAnilistCacheByteBudget(t *testing.T) {
	client := &anilistClient{}
	defer func() {
		client.cache.Range(func(k, _ any) bool {
			client.cache.Delete(k)
			return true
		})
		client.cacheBytes.Store(0)
	}()
	base := time.Now()
	// 9 entries x 8 MB = 72 MB, over the 64 MB budget; oldest two-ish go first.
	for i := 0; i < 9; i++ {
		client.cache.Store(i, anilistCacheEntry{
			data:      make([]byte, 8<<20),
			fetchedAt: base.Add(time.Duration(i) * time.Second),
		})
	}
	client.cacheBytes.Store(9 * 8 << 20)
	client.evictOldest()

	var count int
	var total int64
	client.cache.Range(func(_, v any) bool {
		count++
		total += int64(len(v.(anilistCacheEntry).data))
		return true
	})
	if total > anilistCacheMaxBytes {
		t.Fatalf("total bytes = %d, want <= %d", total, anilistCacheMaxBytes)
	}
	if count != 8 {
		t.Fatalf("count = %d, want 8 (oldest evicted to fit byte budget)", count)
	}
	if _, ok := client.cache.Load(0); ok {
		t.Fatal("oldest entry should have been evicted first")
	}
	if client.cacheBytes.Load() != total {
		t.Fatalf("cacheBytes = %d, want %d", client.cacheBytes.Load(), total)
	}
}

func TestPruneMALRemoteCache(t *testing.T) {
	clear := func() {
		malRemoteCache.Range(func(k, _ any) bool {
			malRemoteCache.Delete(k)
			return true
		})
	}
	clear()
	defer clear()
	now := time.Now()
	malRemoteCache.Store("expired", &malRemoteCacheEntry{at: now.Add(-malRemoteCacheTTL - time.Minute)})
	for i := 0; i < malRemoteCacheMaxEntries+5; i++ {
		malRemoteCache.Store(i, &malRemoteCacheEntry{at: now.Add(time.Duration(i) * time.Millisecond)})
	}
	pruneMALRemoteCache()

	if _, ok := malRemoteCache.Load("expired"); ok {
		t.Fatal("expired snapshot survived prune")
	}
	count := 0
	malRemoteCache.Range(func(_, _ any) bool { count++; return true })
	if count > malRemoteCacheMaxEntries {
		t.Fatalf("count = %d, want <= %d", count, malRemoteCacheMaxEntries)
	}
	if _, ok := malRemoteCache.Load(malRemoteCacheMaxEntries + 4); !ok {
		t.Fatal("newest snapshot should survive")
	}
	if _, ok := malRemoteCache.Load(0); ok {
		t.Fatal("oldest snapshot should be evicted first")
	}
}

func TestPruneSmallCaches(t *testing.T) {
	trackCache.Range(func(k, _ any) bool { trackCache.Delete(k); return true })
	logoCache.Range(func(k, _ any) bool { logoCache.Delete(k); return true })
	proxyTransportMemo.Range(func(k, _ any) bool { proxyTransportMemo.Delete(k); return true })
	anilistViewerIDCache.Range(func(k, _ any) bool { anilistViewerIDCache.Delete(k); return true })
	defer func() {
		trackCache.Range(func(k, _ any) bool { trackCache.Delete(k); return true })
		logoCache.Range(func(k, _ any) bool { logoCache.Delete(k); return true })
		proxyTransportMemo.Range(func(k, _ any) bool { proxyTransportMemo.Delete(k); return true })
		anilistViewerIDCache.Range(func(k, _ any) bool { anilistViewerIDCache.Delete(k); return true })
	}()

	old := time.Now().Add(-48 * time.Hour)
	trackCache.Store(1, trackCacheEntry{at: old})
	trackCache.Store(2, trackCacheEntry{miss: true, at: time.Now().Add(-10 * time.Minute)})
	trackCache.Store(3, trackCacheEntry{at: time.Now()})
	logoCache.Store(1, logoCacheEntry{at: old})
	logoCache.Store(2, logoCacheEntry{miss: true, at: time.Now().Add(-3 * time.Hour)})
	logoCache.Store(3, logoCacheEntry{logo: "x", at: time.Now()})
	proxyTransportMemo.Store("old", proxyTransportEntry{at: time.Now().Add(-proxyMemoTTL - time.Minute)})
	proxyTransportMemo.Store("new", proxyTransportEntry{at: time.Now()})
	anilistViewerIDCache.Store("old", viewerIDCacheEntry{id: 1, at: time.Now().Add(-viewerIDCacheTTL - time.Minute)})
	anilistViewerIDCache.Store("new", viewerIDCacheEntry{id: 2, at: time.Now()})

	pruneTrackCache()
	pruneLogoCache()
	pruneProxyTransportMemo()
	pruneAnilistViewerIDCache()

	for _, tc := range []struct {
		name string
		load func() bool
	}{
		{"track stale", func() bool { _, ok := trackCache.Load(1); return ok }},
		{"track negative stale", func() bool { _, ok := trackCache.Load(2); return ok }},
		{"logo stale", func() bool { _, ok := logoCache.Load(1); return ok }},
		{"logo negative stale", func() bool { _, ok := logoCache.Load(2); return ok }},
		{"proxy memo stale", func() bool { _, ok := proxyTransportMemo.Load("old"); return ok }},
		{"viewer stale", func() bool { _, ok := anilistViewerIDCache.Load("old"); return ok }},
	} {
		if tc.load() {
			t.Errorf("%s entry survived prune", tc.name)
		}
	}
	for _, tc := range []struct {
		name string
		load func() bool
	}{
		{"track fresh", func() bool { _, ok := trackCache.Load(3); return ok }},
		{"logo fresh", func() bool { _, ok := logoCache.Load(3); return ok }},
		{"proxy memo fresh", func() bool { _, ok := proxyTransportMemo.Load("new"); return ok }},
		{"viewer fresh", func() bool { _, ok := anilistViewerIDCache.Load("new"); return ok }},
	} {
		if !tc.load() {
			t.Errorf("%s entry was evicted", tc.name)
		}
	}
}
