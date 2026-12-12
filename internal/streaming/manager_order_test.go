package streaming

import (
	"testing"

	"github.com/Aniraku/Aniraku-Backend/internal/core"
)

// The operator's playback priority (2026-12-12 rerank) is the primary
// sort key: Miruro, AniPM, Kaa, FlixCloud, Zoko, AnimeX, AnV, AniXo,
// NovusCloud, MegaPlay (megavid), Anikoto. A better verdict inside a
// lower-priority provider must not lift it above a higher-priority one.
// Inside AnimeX, Hana always leads its provider tier.
func TestProviderPlayOrder(t *testing.T) {
	mk := func(provider, verification string) core.Server {
		return core.Server{
			Name:     provider,
			Provider: provider,
			Sources:  []core.Source{{URL: "https://x/" + provider, Verification: verification}},
		}
	}
	mkNamed := func(provider, name, verification string) core.Server {
		s := mk(provider, verification)
		s.Name = name
		return s
	}
	ordered := []core.Server{
		mk("miruro", "embed"), // worst verdict, still first
		mk("anipm", "embed"),
		mk("kaa", "embed"),
		mk("flixcloud", "embed"),
		mk("zoko", "embed"),
		mkNamed("animex", "Hana", "embed"),
		mkNamed("animex", "Mochi", "proxy"), // best verdict, Hana still leads AnimeX
		mk("anv", "embed"),
		mk("anixo", "embed"),
		mk("novuscloud", "embed"),
		mk("megavid", "embed"),
		mk("anikoto", "proxy"), // best verdict, still after megavid
	}
	for i := 0; i < len(ordered)-1; i++ {
		ri, rj := serverVerdictRank(ordered[i]), serverVerdictRank(ordered[i+1])
		if ri <= rj {
			t.Fatalf("%s/%s (rank %d) must outrank %s/%s (rank %d)",
				ordered[i].Provider, ordered[i].Name, ri,
				ordered[i+1].Provider, ordered[i+1].Name, rj)
		}
	}
}
