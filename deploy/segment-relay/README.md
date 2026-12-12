# FlixCloud segment relay (Cloudflare Worker)

FlixCloud's segment CDNs refuse this VPS's datacenter IP (Cloudflare
hard block, every fingerprint/header variant verified 2026-12-12) while
serving residential IPs. This worker fetches segments from Cloudflare's
edge network instead. The backend (ANIRAKU_SEGMENT_RELAY_URL +
ANIRAKU_SEGMENT_RELAY_KEY) calls it for flixcloud segment hosts only;
everything else keeps the normal path. It supersedes the temporary
30GB/day test proxy when deployed.

## Deploy (one time, ~3 minutes)

    cd deploy/segment-relay
    npx wrangler login            # once, browser OAuth
    npx wrangler secret put SEG_SECRET   # paste a random hex string
    npx wrangler deploy           # prints https://<name>.<account>.workers.dev

Generate the secret with: `openssl rand -hex 16`

## Wire the backend

On the VPS, in /home/shoislam/Aniraku-Backend/.env:

    ANIRAKU_SEGMENT_RELAY_URL=https://<name>.<account>.workers.dev/seg
    ANIRAKU_SEGMENT_RELAY_KEY=<the secret from wrangler secret put>

Then `systemctl restart aniraku-api`. The startup log confirms
("segment relay configured", host redacted to the registrable suffix).
Remove the temporary ANIRAKU_SEGMENT_PROXY line once the relay is live
(relay takes precedence; the proxy env is only a fallback builder).

## Notes

- Worker code is stateless; rotate SEG_SECRET by re-running
  `wrangler secret put` and updating the VPS env.
- Free tier is 100k requests/day (~400 full episode views); a
  Workers Paid plan ($5/mo) raises this to 10M requests/month.
- Only flixcloud segment hosts (lostdreamland.cc, vault-* CDNs, ...)
  route here; playlists/keys stay on the normal proxied path.
