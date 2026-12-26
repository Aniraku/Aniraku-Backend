package streaming

import (
	"testing"
	"time"
)

func TestHentaiCacheBounded(t *testing.T) {
	m := &Manager{hentaiCache: map[int]hentaiEntry{}}
	for i := 0; i < maxHentaiCacheEntries+25; i++ {
		m.rememberHentai(i, i%2 == 0)
	}
	if len(m.hentaiCache) > maxHentaiCacheEntries {
		t.Fatalf("cache size = %d, want <= %d", len(m.hentaiCache), maxHentaiCacheEntries)
	}

	// Expired entries are cleared first when the cache is full.
	m = &Manager{hentaiCache: map[int]hentaiEntry{}}
	for i := 0; i < maxHentaiCacheEntries; i++ {
		m.hentaiCache[i] = hentaiEntry{expires: time.Now().Add(-time.Minute)}
	}
	keepID := maxHentaiCacheEntries + 1
	m.rememberHentai(keepID, true)
	if len(m.hentaiCache) != 1 {
		t.Fatalf("cache size after expired sweep = %d, want 1", len(m.hentaiCache))
	}
	if _, ok := m.hentaiCache[keepID]; !ok {
		t.Fatal("new entry missing after expired sweep")
	}
}
