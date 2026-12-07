#!/usr/bin/env python3
"""Onboard a new TFT set end-to-end — the one command to run when a new set ships.

What it does (all idempotent, --dry-run to preview):

  1. Resolve the TARGET set: --set N, else the newest set CommunityDragon
     publishes (optionally also checking PBE with --include-pbe).
  2. GUARD: if CDragon doesn't carry that set yet, stop with a clear message —
     the whole pipeline is CDragon-derived, so there's nothing to build until
     Riot publishes it (this is the expected state for a set that's only on PBE).
  3. Archive the OUTGOING set's live snapshot to its set-numbered historical file
     so the old set stays browsable after the homepage flips to the new set.
  4. Scrape TFT Academy + tftactics comps for the target set
     (→ tftacademy_set<N>.json / tftactics_set<N>.json). --skip-scrape to skip.
  5. Record set windows in set_windows.json: cap the previous set's end at "now"
     and open the new set's window, so --backfill-set works for the old set.
  6. Print the exact go-live checklist (flip TFT_ACTIVE_SET in the cron, commit
     the new comp files, trigger a refresh).

Everything downstream is already set-aware: refresh.py resolves the active set
(TFT_ACTIVE_SET env > newest CDragon set), _load_tft_comps picks the matching
comp file, and the frontend reads the set from the snapshot's setNum.

Usage:
    python scripts/new_set.py --dry-run          # preview (auto-detect target set)
    python scripts/new_set.py                     # do it for the newest CDragon set
    python scripts/new_set.py --set 19            # force a specific set
    python scripts/new_set.py --include-pbe       # also consider PBE's newest set
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from typing import Optional

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import set_config  # noqa: E402

CDRAGON_TFT = set_config.CDRAGON_TFT
CDRAGON_PBE_TFT = set_config.CDRAGON_PBE_TFT
SET_WINDOWS_JSON = os.path.join(HERE, "set_windows.json")


def _fetch_cdragon(url: str) -> Optional[dict]:
    try:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        print(f"  ! fetch failed {url}: {e}")
        return None


def _set_info(data: dict, set_num: int) -> Optional[dict]:
    """The setData entry for set_num, or None. Returns champion count + name."""
    for s in data.get("setData", []):
        if s.get("number") == set_num:
            return {"name": s.get("name"), "champions": len(s.get("champions") or [])}
    return None


def _live_snapshot_set() -> Optional[int]:
    """The set the homepage currently shows (live snapshot's setNum)."""
    p = set_config.live_snapshot_path()
    try:
        with open(p) as f:
            return json.load(f).get("setNum")
    except Exception:
        return None


def _run_scraper(script: str, set_num: int, dry: bool) -> bool:
    out = (set_config.tftacademy_path(set_num) if "academy" in script
           else set_config.tftactics_path(set_num))
    rel = os.path.relpath(out, set_config.ROOT)
    if dry:
        print(f"  [dry-run] would run {script} --set {set_num} → {rel}")
        return True
    print(f"  running {script} --set {set_num} …")
    try:
        subprocess.run([sys.executable, os.path.join(HERE, script),
                        "--set", str(set_num), "--out", out],
                       check=True, cwd=HERE)
        n = len(json.load(open(out))) if os.path.exists(out) else 0
        print(f"    ✓ wrote {n} comps → {rel}")
        return n > 0
    except Exception as e:
        print(f"    ! {script} failed: {e}")
        return False


def _write_set_windows(prev_set: Optional[int], new_set: int, dry: bool) -> None:
    """Cap the previous set's end at now and open the new set's window."""
    now = int(time.time())
    windows: dict = {}
    if os.path.exists(SET_WINDOWS_JSON):
        try:
            windows = json.load(open(SET_WINDOWS_JSON)) or {}
        except Exception:
            windows = {}
    prev = windows.get(str(prev_set)) if prev_set else None
    # Only cap a window we know the start of; otherwise refresh.py's baked-in
    # window for the previous set stays in effect.
    if prev_set and prev_set != new_set and isinstance(prev, (list, tuple)) and prev:
        windows[str(prev_set)] = [prev[0], now]
    windows.setdefault(str(new_set), [now, 9999999999])
    if dry:
        print(f"  [dry-run] would write set_windows.json: {json.dumps(windows)}")
        return
    with open(SET_WINDOWS_JSON, "w") as f:
        json.dump(windows, f, indent=2)
    print(f"  ✓ updated {os.path.relpath(SET_WINDOWS_JSON, set_config.ROOT)}")


def _archive_outgoing(prev_set: int, dry: bool) -> None:
    """Preserve the outgoing set's board by copying the live alias to its
    set-numbered historical file (so it stays browsable post-flip)."""
    live = set_config.live_snapshot_path()
    hist = set_config.set_snapshot_path(prev_set)
    if not os.path.exists(live):
        print("  ! no live snapshot to archive")
        return
    if os.path.exists(hist) and os.path.getmtime(hist) >= os.path.getmtime(live):
        print(f"  ✓ Set {prev_set} already archived ({os.path.basename(hist)})")
        return
    if dry:
        print(f"  [dry-run] would copy live snapshot → {os.path.basename(hist)}")
        return
    shutil.copy2(live, hist)
    print(f"  ✓ archived Set {prev_set} → {os.path.basename(hist)}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Onboard a new TFT set.")
    ap.add_argument("--set", type=int, default=None, help="target set (default: newest on CDragon)")
    ap.add_argument("--include-pbe", action="store_true", help="also consider PBE's newest set")
    ap.add_argument("--skip-scrape", action="store_true", help="don't run the comp scrapers")
    ap.add_argument("--dry-run", action="store_true", help="preview only")
    args = ap.parse_args()

    print("── TFT new-set onboarding ──")

    live = _fetch_cdragon(CDRAGON_TFT)
    if live is None:
        print("Cannot reach CDragon — aborting.")
        sys.exit(1)
    live_nums = sorted({s.get("number") for s in live.get("setData", []) if isinstance(s.get("number"), int)})
    newest_live = max(live_nums) if live_nums else None
    print(f"CDragon live newest set: {newest_live}  (all: {live_nums})")

    pbe_newest = None
    if args.include_pbe:
        pbe = _fetch_cdragon(CDRAGON_PBE_TFT)
        if pbe:
            pbe_nums = [s.get("number") for s in pbe.get("setData", []) if isinstance(s.get("number"), int)]
            pbe_newest = max(pbe_nums) if pbe_nums else None
            print(f"CDragon PBE newest set:  {pbe_newest}")

    ddragon_set = set_config.detect_latest_ddragon_set()
    print(f"Data Dragon live set:    {ddragon_set}")
    target = args.set or set_config.detect_latest_live_set() or newest_live
    if target is None:
        print("Could not determine a target set — aborting.")
        sys.exit(1)

    # GUARD: we need a catalog for the set — CDragon, or (while CDragon lags a
    # launch) MetaTFT's lookup / TFT Academy for a set Data Dragon shows live.
    info = _set_info(live, target)
    if (not info or not info["champions"]) and ddragon_set == target and (
            set_config.metatft_lookup_available(target)
            or set_config.tftacademy_catalog_available(target)):
        print(f"Set {target} is live but not on CDragon yet — the pipeline will use the "
              f"MetaTFT / TFT Academy catalog fallback.")
        info = {"name": f"Set {target}", "champions": "fallback"}
    if not info or not info["champions"]:
        print(f"\n⛔ Set {target} is NOT published on CommunityDragon (live) yet.")
        if pbe_newest and pbe_newest >= target:
            print(f"   It appears on PBE, but PBE isn't buildable: the Riot API needs a")
            print(f"   separate PBE key and PBE ladders aren't a representative meta.")
        print("   Everything on the site is CDragon-derived, so there's nothing to")
        print("   generate until Riot ships Set {} to live. Re-run this when it does."
              .format(target))
        sys.exit(2)

    print(f"Target set: {target}  ({info['name']}, {info['champions']} champions)")

    current = _live_snapshot_set()
    print(f"Homepage currently shows set: {current}")
    if current == target:
        print(f"\nℹ️  Set {target} is already the active set. Re-running the scrape to")
        print("   refresh comps; nothing else to flip.")

    print("\n[1/3] Archiving outgoing set …")
    if current and current != target:
        _archive_outgoing(current, args.dry_run)
    else:
        print("  (no outgoing set to archive)")

    print("\n[2/3] Scraping comps for the target set …")
    if args.skip_scrape:
        print("  (skipped via --skip-scrape)")
    else:
        ok_a = _run_scraper("scrape_tftacademy.py", target, args.dry_run)
        ok_t = _run_scraper("scrape_tftactics.py", target, args.dry_run)
        if not (ok_a or ok_t):
            print("  ⚠️  Both scrapes produced nothing — the comp sites may not cover")
            print("      this set yet. The refresh will still run off CDragon data, but")
            print("      without authored positioning/tiers/openers until comps exist.")

    print("\n[3/3] Recording set windows …")
    _write_set_windows(current, target, args.dry_run)

    print("\n── Go-live checklist ──")
    print(f"  1. Commit the new comp file(s) in THIS (chrszhu/tft) repo:")
    print(f"       scripts/tftacademy_set{target}.json (+ tftactics_set{target}.json)")
    print(f"       scripts/set_windows.json")
    print(f"  2. SYNC the pipeline scripts to the chrszhu/tft-cron repo (the cron runs")
    print(f"     its OWN copy of scripts/, so they must match for it to target the new set):")
    print(f"       scripts/refresh.py  scripts/set_config.py")
    print(f"       scripts/scrape_tftacademy.py  scripts/scrape_tftactics.py")
    print(f"       scripts/tftacademy_set{target}.json (+ tftactics_set{target}.json)  scripts/set_windows.json")
    print(f"     (Reconcile any existing drift in tft-cron's refresh.py when you do.)")
    print(f"  3. In chrszhu/tft-cron, set the Actions variable TFT_ACTIVE_SET={target}:")
    print(f"       gh variable set TFT_ACTIVE_SET --repo chrszhu/tft-cron --body {target}")
    print(f"  4. Trigger a refresh (seeds the new set from the live ladder):")
    print(f"       gh workflow run refresh.yml --repo chrszhu/tft-cron -f region=na1 -f tier=all")
    print(f"  5. The refresh writes snapshot_na1_challenger.json (setNum={target}) and")
    print(f"     pushes it to chrszhu/tft; the frontend picks up the new set automatically.")
    if args.dry_run:
        print("\n(dry-run — no files changed)")


if __name__ == "__main__":
    main()
