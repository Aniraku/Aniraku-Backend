#!/usr/bin/env python3
"""Hourly freshness for the local AniList mirror data (SQLite primary path).

Checks anilist-offline-db's latest GitHub release. On a new tag:
  1. fetch shard_manifest.json + docs from raw.githubusercontent@main
  2. the manifest MUST carry the same releaseTag (coherent revision set)
  3. download anilist.db.gz release asset into a staging dir
  4. verify the asset digest (when GitHub provides it), gunzip, PRAGMA
     quick_check and match the anime row count against metadata.totalAnime
  5. atomically swap the ~/mirror-data symlink to the verified release
Any failure anywhere leaves the currently-served release untouched.

TURSO_REQUIRED=1 on the mirror workers means GraphQL serves from SQLite
only, so shard_*.json.gz assets are no longer downloaded here.

First run uses an adopt path: if the existing ~/mirror-data directory
already holds the newest release (manifest tag + healthy anilist.db), it
is renamed into position and only the symlink is created - no re-download.
"""
import fcntl
import gzip
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.request

BASE = os.path.expanduser("~/mirror-sync")
LIVE = os.path.expanduser("~/mirror-data")
JS = "https://raw.githubusercontent.com/Shoislam0311/anilist-offline-db/main/docs/api"
RELEASES = "https://api.github.com/repos/Shoislam0311/anilist-offline-db/releases/latest"
UA = {"User-Agent": "aniraku-mirror-sync/1.0 (henix user timer)"}
KEEP = 2  # keep the newest release dir + one previous for instant rollback


def get(url, timeout=120):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def latest_release():
    r = json.loads(get(RELEASES))
    assets = {
        a["name"]: {"url": a["browser_download_url"], "digest": a.get("digest") or ""}
        for a in r["assets"]
    }
    return r["tag_name"], assets


def synced_tag():
    try:
        return json.load(open(os.path.join(BASE, ".synced"))).get("tag")
    except Exception:
        return None


def manifest_tag(path):
    try:
        return json.load(open(os.path.join(path, "shard_manifest.json"))).get("releaseTag")
    except Exception:
        return None


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def db_ok(path, expect_rows=None):
    try:
        c = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            if c.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                return False
            if expect_rows is not None:
                if c.execute("SELECT COUNT(*) FROM anime").fetchone()[0] != expect_rows:
                    return False
        finally:
            c.close()
        return True
    except Exception:
        return False


def promote(rel_dir):
    tmp = os.path.join(BASE, "current.tmp")
    if os.path.lexists(tmp):
        os.remove(tmp)
    os.symlink(rel_dir, tmp)
    os.replace(tmp, LIVE)


def prune():
    rels = sorted(
        (os.path.join(BASE, d) for d in os.listdir(BASE) if d.startswith("rel-")),
        key=os.path.getmtime, reverse=True,
    )
    live_target = os.path.realpath(LIVE)
    for old in rels[KEEP:]:
        if os.path.realpath(old) != live_target:
            shutil.rmtree(old, ignore_errors=True)
            print(f"pruned old release dir {os.path.basename(old)}")


def sync_new(tag, assets):
    stage = os.path.join(BASE, f"stage-{tag}")
    if os.path.lexists(stage):
        shutil.rmtree(stage)
    os.makedirs(stage)

    manifest_bytes = get(f"{JS}/shard_manifest.json")
    manifest = json.loads(manifest_bytes)
    if manifest.get("releaseTag") != tag:
        print(f"docs on main still say {manifest.get('releaseTag')} != release {tag}; retry next tick")
        shutil.rmtree(stage, ignore_errors=True)
        return False
    open(os.path.join(stage, "shard_manifest.json"), "wb").write(manifest_bytes)
    for name in ("metadata.json", "schedule_index.json", "search_index.json"):
        open(os.path.join(stage, name), "wb").write(get(f"{JS}/{name}", timeout=180))
    try:
        expect_rows = int(json.load(open(os.path.join(stage, "metadata.json")))["totalAnime"])
    except Exception as ex:
        print(f"metadata.json unusable ({ex}); prior set untouched")
        shutil.rmtree(stage, ignore_errors=True)
        return False

    db_asset = assets.get("anilist.db.gz")
    if not db_asset:
        print("release has no anilist.db.gz asset; prior set untouched")
        shutil.rmtree(stage, ignore_errors=True)
        return False

    t0 = time.time()
    db_gz = os.path.join(stage, "anilist.db.gz")
    for _ in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(db_asset["url"], headers=UA), timeout=600) as r, open(db_gz, "wb") as f:
                shutil.copyfileobj(r, f)
            break
        except Exception as ex:
            print(f"download failed ({ex}); retrying")
            time.sleep(3)
    else:
        print("anilist.db.gz download failed; prior set untouched")
        shutil.rmtree(stage, ignore_errors=True)
        return False

    want = db_asset["digest"].removeprefix("sha256:").strip().lower()
    if want and sha256_file(db_gz) != want:
        print(f"sha256 mismatch on anilist.db.gz (want {want}); prior set untouched")
        shutil.rmtree(stage, ignore_errors=True)
        return False

    db_tmp = os.path.join(stage, "anilist.db.tmp")
    with gzip.open(db_gz, "rb") as src, open(db_tmp, "wb") as dst:
        shutil.copyfileobj(src, dst)
    os.remove(db_gz)
    db = os.path.join(stage, "anilist.db")
    os.replace(db_tmp, db)
    if not db_ok(db, expect_rows):
        print("anilist.db failed quick_check / totalAnime count; prior set untouched")
        shutil.rmtree(stage, ignore_errors=True)
        return False
    c = sqlite3.connect(db)
    c.execute("CREATE TABLE IF NOT EXISTS sync_state (key TEXT PRIMARY KEY, value TEXT)")
    c.execute("INSERT OR REPLACE INTO sync_state(key,value) VALUES (?,?)", ("bootstrap_complete", "1"))
    c.commit(); c.close()
    print(f"prepared anilist.db ({os.path.getsize(db)} bytes, {expect_rows} anime)")

    rel_dir = os.path.join(BASE, f"rel-{tag}")
    if os.path.lexists(rel_dir):
        shutil.rmtree(rel_dir)
    os.rename(stage, rel_dir)
    promote(rel_dir)
    print(f"downloaded+verified {tag} in {time.time() - t0:.0f}s; promoted")
    return True


def adopt(tag, assets):
    """First run: ~/mirror-data is a plain dir -> verify in place, then symlink."""
    mtag = manifest_tag(LIVE)
    if mtag != tag:
        print(f"existing mirror-data holds {mtag}, release is {tag}; downloading instead")
        return sync_new(tag, assets)
    db = os.path.join(LIVE, "anilist.db")
    print("existing corpus matches latest release; verifying before adopting")
    if not os.path.exists(db) or not db_ok(db):
        print("local anilist.db missing or corrupt; downloading instead")
        return sync_new(tag, assets)
    rel_dir = os.path.join(BASE, f"rel-{tag}")
    if os.path.lexists(rel_dir):
        shutil.rmtree(rel_dir)
    os.rename(LIVE, rel_dir)          # LIVE disappears for microseconds only
    promote(rel_dir)                  # symlink back into place at once
    print(f"adopted existing verified corpus as rel-{tag} (no download)")
    return True


def spawn_warm(full):
    """Run the warmer as its own transient user unit. A plain Popen child
    lives inside THIS service's cgroup and is killed by systemd the moment
    the sync service exits (that silently killed every spawn since the hook
    shipped). systemd-run escapes the cgroup and keeps it alive+logged."""
    warm = os.path.expanduser("~/bin/mirror-warm.py")
    if not os.path.exists(warm):
        return
    unit = f"mirror-warm-{int(time.time())}"
    mode = ["--full"] if full else []
    try:
        subprocess.run(
            ["systemd-run", "--user", f"--unit={unit}", "--collect",
             sys.executable, warm, *mode],
            check=True, timeout=30, capture_output=True,
        )
        print(f"warm sweep spawned as {unit} ({'full' if full else 'top'})")
    except Exception as ex:
        print(f"warm spawn failed: {ex}")


def restart_and_warm():
    """Long cache TTLs (self-host tuning) mean stale pages would outlive the
    data swap; restart the engine right after promotion (only on release-swap
    days), then re-fill the hot surface so first users hit warm caches."""
    try:
        subprocess.run(["systemctl", "--user", "restart", "anilist-mirror.service", "anilist-mirror-2.service"], check=True, timeout=90)
    except Exception as ex:
        print(f"engine restart failed: {ex}")
        return
    print("engine restarted after release swap")
    for _ in range(30):
        try:
            req = urllib.request.Request(
                "http://127.0.0.1:4401/",
                data=b'{"query":"{ Page(perPage:1) { media(id:21) { id } } }"}',
                headers={"Content-Type": "application/json"},
            )
            urllib.request.urlopen(req, timeout=5).read()
            break
        except Exception:
            time.sleep(1)
    spawn_warm(full=True)


def main():
    os.makedirs(BASE, exist_ok=True)
    lock = open(os.path.join(BASE, ".lock"), "a+")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("another sync is running; exiting")
        return
    tag, assets = latest_release()
    if tag == synced_tag() and manifest_tag(LIVE) == tag:
        print(f"up-to-date: {tag}")
        # keep the hourly-refreshed hot surface warm (3-10h TTLs would decay)
        spawn_warm(full=False)
        return
    if os.path.islink(LIVE):
        done = sync_new(tag, assets)
    else:
        done = adopt(tag, assets)
    if not done:
        return
    prune()
    json.dump({"tag": tag, "at": time.time()}, open(os.path.join(BASE, ".synced"), "w"))
    print(f"synced -> {tag}")
    restart_and_warm()


if __name__ == "__main__":
    main()
