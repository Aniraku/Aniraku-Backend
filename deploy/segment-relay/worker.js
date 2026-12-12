// FlixCloud segment relay (Cloudflare Worker).
//
// Why: FlixCloud's segment CDNs (lostdreamland.cc, vault-*.shadowcdn.top,
// ...) hard-block datacenter egress IPs -- the VPS gets a Cloudflare
// 403/404 for every segment while residential IPs succeed. This worker
// fetches segments from Cloudflare's edge network (a different egress
// class) with the Referer the segment zones require, and streams the
// bytes back. The backend calls it via ANIRAKU_SEGMENT_RELAY_URL with
// the segment URL in ?u= and the shared secret in X-Seg-Key.
//
// Deploy: see README.md in this directory.
export default {
  async fetch(request, env) {
    const u = new URL(request.url);
    const target = u.searchParams.get("u");
    if (!target) {
      return new Response("missing u", { status: 400 });
    }
    if (env.SEG_SECRET && request.headers.get("X-Seg-Key") !== env.SEG_SECRET) {
      return new Response("forbidden", { status: 403 });
    }
    const headers = new Headers();
    headers.set("Referer", "https://flixcloud.cc/");
    headers.set(
      "User-Agent",
      request.headers.get("User-Agent") ||
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    );
    const range = request.headers.get("Range");
    if (range) headers.set("Range", range);
    const resp = await fetch(target, { headers, redirect: "manual" });
    const out = new Response(resp.body, resp);
    out.headers.set("Access-Control-Allow-Origin", "*");
    return out;
  },
};
