<div align="center">

# Aniraku Backend

Go service layer for the Aniraku web and Android clients.

<a href="https://github.com/Aniraku/Aniraku">Client</a>
&nbsp; · &nbsp;
<a href="https://github.com/Aniraku/Aniraku-App">Android client</a>
&nbsp; · &nbsp;
<a href="https://discord.gg/kFajq9R9Ft">Discord</a>
&nbsp; · &nbsp;
<a href="https://t.me/aniraku_updates">Telegram</a>
&nbsp; · &nbsp;
<a href="CONTRIBUTING.md">Contribute</a>
&nbsp; · &nbsp;
<a href="LICENSE">License</a>

</div>

---

## Support Aniraku

Aniraku is open source. Voluntary support helps fund **hosting, releases, and open-source development** and never changes access to API or app features.
> [!IMPORTANT]
> This branch uses a **publicly hosted Anilist offline database** for metadata Helping with **no rate limits**.
> - **Ok the rest-api Web-GUI is being disabled to keep the service lightweight for playback coordination and episode routes**. Enjoy
> - **Anilist Mirror Graphql With Same Anilist Endpoint:** [Mirror](https://graphql.aniraku.tech)
> - **GitHub Repository:** [Shoislam0311/anilist-offline-db](https://github.com/Shoislam0311/anilist-offline-db)

> [!CAUTION]
>If it has saved you time, a small donation keeps it up. And the library keeps growing. Feature requests and metadata corrections go through the [issue tracker](https://github.com/Aniraku/Aniraku-Backend/issues).
> 
<p align="center">
  <a href="https://discord.gg/kFajq9R9Ft"><img src="https://img.shields.io/badge/Discord-Join%20the%20server-5865F2?style=for-the-badge&logo=discord&logoColor=white" alt="Join the Aniraku Discord" /></a>
  <a href="https://t.me/aniraku_updates"><img src="https://img.shields.io/badge/Telegram-Join%20updates-26A5E4?style=for-the-badge&logo=telegram&logoColor=white" alt="Join Aniraku on Telegram" /></a>
  <a href="https://patreon.com/ShoIslam"><img src="https://img.shields.io/badge/Support_on_Patreon-FF4D4D?style=for-the-badge&logo=patreon&logoColor=white" alt="Support on Patreon" /></a>
</p>
<p align="center">
  <sub>Patreon · USDT on BSC (BEP20) <code>0x4f30f37d12a55245b30e847bad3e2243d87f8377</code> · full details in <a href="./SUPPORT.md">SUPPORT.md</a></sub>
</p>

## What this service does

Aniraku-Backend keeps the client-facing API separate from provider-specific work. It handles API routing, authentication, episode metadata, playback coordination, account data, sync, and the network checks needed around upstream requests.

The service is written entirely in **Go**, one binary in one container, no external services to run. Playback is coordinated by a pluggable source layer (see [the provider guide](docs/PROVIDERS.md)): each module serves one upstream family, the manager fans requests out across the enabled modules, verifies what comes back, and falls down the chain when a module fails. Modules are enabled or disabled through configuration, and the request flow is identical for all of them.

Server lists use a live fan-out with a short stability window. Identical requests reuse the same raw provider set, transient empty or partial collectors retain previously verified slots, and `refresh=1` forces a new round. Sources play through the `/api/v1/proxy` media gateway.

Episode titles/thumbnails are resolved via **AniZip + TMDB** (AniBridge verified mappings + Fribb fallback, bidirectional).

## Request flow

```text
Aniraku web / Android client
              │
              ▼
        Chi HTTP router
              │
    ┌─────────┼─────────┐
    ▼         ▼         ▼
  auth    episodes   streaming
 Supabase AniZip↔TMDB pluggable sources (fan-out)
 JWT/JWKS  unlimited  enabled modules, verified per request
   │        │       + embed passthrough (fallback)
   ▼        ▼          │
     normalized API response
```

## API areas

The current router includes playback, episodes, account, sync, and admin.

| Area | Endpoints | Notes |
|:--|:--|:--|
| **Episodes** | `GET /api/v1/anime/{id}/episodes` | AniZip + TMDB bidirectional fallback (AniBridge + Fribb, `coverFallback` if missing) |
| **Playback** | `POST /api/v1/stream`, `GET /api/v1/servers`, `GET /api/v1/proxy`, `GET /api/v1/download`, `GET /ani/v1/epsrc` | per-source verified `hls` `master.m3u8` + `subtitles[]`/`intro/outro`; `proxy` is `uTLS` + `netguard` SSRF guard + CDN allowlist + HLS rewrite; `download` streams provider file links through the same allowlisted gate |
| **Catalog** | `search`, `trending`, `seasonal`, `browse`, `genres`, `schedule` | served through the backend's rate-limited AniList client (token bucket + circuit breaker) |
| **Account** | `profiles`, `favorites`, `settings`, `notifications`, `logs`, `progress`, `ratings`, `continue-watching` | Supabase RLS via `supabaseRequest` (`apikey=anon` + `Bearer user JWT`) |
| **Import/export** | `POST /api/v1/import/mal`/`anilist`, `export`, `sync` (`mal`/`anilist` OAuth), `SyncScore`/`SyncUpdate` | `resolveMalIDsToAniList` via `idMal_in` |
All versioned routes live under `/api/v1`. The legacy `/ani/v1/epsrc` route is kept for compatibility.

## Stack

`Go 1.26` · `Chi v5` · `Zerolog` · `Supabase JWT/JWKS` · `Docker` · `Render`

| Responsibility | Location |
|:--|:--|
| Server entrypoint | `cmd/aniraku-server/` |
| HTTP routing | `internal/api/` |
| API handlers | `internal/api/v1/` |
| Media proxy | `internal/api/v1/proxy.go` (`Stream`, `GetServers`, `Proxy`, HLS rewrite, allowlist glue) |
| Provider manager | `internal/streaming/manager.go` (fan-out/merge, fallback chain, aliases, gates, verification) |
| Authentication | `internal/auth/` |
| Configuration | `internal/config/` (`TMDB`, upstream bases) |
| Core models and errors | `internal/core/` |
| Network safety | `internal/netguard/` (SSRF `Control` + `NoRedirects` + guarded `http.Client` factory) |
| Streaming providers | `internal/streaming/` (pluggable source modules, see [provider guide](docs/PROVIDERS.md)) |
| TMDB resolver | `internal/tmdb/` (`resolver.go` AniBridge+Fribb, `merge.go`) |
| API contract | [`docs/openapi.yaml`](docs/openapi.yaml) |
| Architecture deep-dive | [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) |

## Configuration

The default configuration is in [`config.yaml`](config.yaml). Secrets are read from environment variables (see `.env.example`) rather than being committed. **Never commit real keys**, and note that deleting a file from git does not remove it from history; secrets must be rotated after any leak.

**Key areas:**
- `server.host/port/debug`, `ui_dist`;
- `supabase.url/anon_key/service_key/jwt_aud`, `jwks_url` is derived automatically (`{url}/auth/v1/.well-known/jwks.json`), override with `ANIRAKU_SUPABASE_JWKS_URL` only if needed;
- `tmdb.read_access_token/api_base/image_base/anibridge_api`, `TMDB_READ_ACCESS_TOKEN` (v4) for episode fallback;
- `scraping.animex_base/flixcloud_base/anizip_base`, override via `ANIRAKU_*` env vars;
- `logging.level/format`, `update.channel/url`.

The default local address is `127.0.0.1:43211` with bounded `Read/Write/Idle` timeouts and `SIGINT`/`SIGTERM` shutdown.

See `.env.example` for a template (placeholders, no real keys).

### Deployment notes

- **Trusted proxies & rate limiting**: `ANIRAKU_TRUSTED_PROXY_CIDRS` (comma-separated CIDRs) declares reverse proxies whose `X-Forwarded-For` entries may be trusted; the rightmost untrusted entry becomes the client IP used for rate limiting and logging. With **no** CIDRs configured, `X-Forwarded-For` is ignored entirely and the socket peer is used. Behind Render (default `render.yaml`) that means all visitors share one rate-limit bucket keyed on the proxy IP, safe against spoofing, but coarse. Render publishes no stable proxy CIDRs, so the safe default is left in place; set the variable only when terminating TLS somewhere with *known* CIDRs (e.g. Cloudflare). Never trust client-supplied XFF entries directly, spoofed values mint fresh rate-limit buckets.

## Embedded API interface

Production container builds embed the Aniraku API interface at the service root. API routes under `/api/` remain served by the Go router.

## Run locally

```bash
go mod download

# configure
cp .env.example .env
# edit .env: set ANIRAKU_SUPABASE_* and TMDB_READ_ACCESS_TOKEN

go run ./cmd/aniraku-server/ --config config.yaml
```

To build the container:

```bash
docker build -t aniraku-backend .
docker run --rm -p 43211:43211 --env-file .env aniraku-backend
```

`render.yaml` and `Dockerfile` (multi-stage `golang:1.26-alpine` → `alpine:3.20`, non-root) describe deployment.

## Security and upstream use

Do not commit Supabase keys, service credentials, JWT material, or other local secrets. Keep the authentication middleware, admin checks, SSRF protections (`internal/netguard/ssrf.go:16`), request timeouts, cancellation, provider fallback, and error handling intact.

Upstream services have their own terms, limits, and content policies. Use the service only for media and requests you are authorized to access, and avoid unnecessary request volume.

For security concerns, follow the private reporting process in [SECURITY.md](SECURITY.md) rather than posting sensitive details publicly.

<div align="center"><sub>Go · Chi · Supabase · Docker</sub></div>
