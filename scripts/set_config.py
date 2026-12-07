#!/usr/bin/env python3
"""Single source of truth for "which TFT set are we on?" and the per-set file
paths, so onboarding a new set is config/data — never scattered edits.

Lightweight on purpose (stdlib + requests only) so the standalone patch scripts
and new_set.py can import it without pulling in refresh.py's heavy deps
(duckdb etc.). refresh.py keeps its own equivalent resolver for the same reason
(it must run even if this import graph changes), but both honor the identical
contract:

    active set  =  TFT_ACTIVE_SET env var
                >  newest live set we can build (CDragon's newest, or a newer set
                   Data Dragon shows live when MetaTFT's lookup can stand in for
                   CDragon's catalog)
                >  DEFAULT_ACTIVE_SET
"""
from __future__ import annotations

import os
import re
from collections import Counter
from typing import Optional

try:
    import requests
except Exception:  # requests always present in this project, but stay defensive
    requests = None  # type: ignore

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
DATA_DIR = os.path.join(ROOT, "public", "data")

CDRAGON_TFT = "https://raw.communitydragon.org/latest/cdragon/tft/en_us.json"
CDRAGON_PBE_TFT = "https://raw.communitydragon.org/pbe/cdragon/tft/en_us.json"
DDRAGON_VERSIONS_URL = "https://ddragon.leagueoflegends.com/api/versions.json"
DDRAGON_CDN = "https://ddragon.leagueoflegends.com/cdn"
METATFT_LOOKUP_URL = "https://data.metatft.com/lookups/TFTSet{set}_latest_en_us.json"
METATFT_HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://www.metatft.com/"}
TFTA_RECORDS_URL = "https://api.tftacademy.com/api/collections/{coll}/records"
DEFAULT_ACTIVE_SET = 18


def detect_latest_cdragon_set(include_pbe: bool = False) -> Optional[int]:
    """Highest TFT set number CDragon publishes (live, optionally also PBE)."""
    if requests is None:
        return None
    urls = [CDRAGON_TFT] + ([CDRAGON_PBE_TFT] if include_pbe else [])
    best: Optional[int] = None
    for url in urls:
        try:
            resp = requests.get(url, timeout=120)
            resp.raise_for_status()
            nums = [s.get("number") for s in resp.json().get("setData", [])
                    if isinstance(s.get("number"), int)]
            if nums:
                best = max(best or 0, max(nums))
        except Exception:
            continue
    return best


def _set_num_from_id(api: str) -> Optional[int]:
    """Set number in a champion id: TFT14_Ahri / DA_19_Ahri / DA_Alune19 → 14/19/19."""
    m = (re.match(r"^(?:TFT|DA_)(\d+)_", api or "")
         or re.search(r"(\d+)(?:_[A-Za-z]+)?$", api or ""))
    n = int(m.group(1)) if m else 0
    return n if 0 < n < 100 else None


def detect_latest_ddragon_set() -> Optional[int]:
    """Set number of the champions in Data Dragon's newest live patch, or None."""
    if requests is None:
        return None
    try:
        v = requests.get(DDRAGON_VERSIONS_URL, timeout=30).json()[0]
        champs = requests.get(f"{DDRAGON_CDN}/{v}/data/en_US/tft-champion.json",
                              timeout=30).json().get("data") or {}
    except Exception:
        return None
    counts = Counter(n for n in (_set_num_from_id(k) for k in champs) if n)
    if not counts:
        return None
    n, c = counts.most_common(1)[0]
    return n if c >= 20 else None


def metatft_lookup_available(set_num: int) -> bool:
    """Whether MetaTFT publishes a static lookup (catalog) for the set."""
    if requests is None:
        return False
    try:
        r = requests.get(METATFT_LOOKUP_URL.format(set=set_num),
                         headers=METATFT_HEADERS, timeout=120)
        return r.ok and bool(r.json().get("units"))
    except Exception:
        return False


def tftacademy_catalog_available(set_num: int) -> bool:
    """Whether TFT Academy's API lists champions for the set."""
    if requests is None:
        return False
    try:
        r = requests.get(TFTA_RECORDS_URL.format(coll="better_champions"), timeout=30,
                         params={"perPage": 1, "filter": f"(set={set_num})"})
        return r.ok and (r.json().get("totalItems") or 0) >= 20
    except Exception:
        return False


def detect_latest_live_set() -> Optional[int]:
    """Newest set we can build (mirrors refresh.detect_latest_live_set)."""
    cd = detect_latest_cdragon_set()
    dd = detect_latest_ddragon_set()
    if dd and (cd is None or dd > cd) and (
            metatft_lookup_available(dd) or tftacademy_catalog_available(dd)):
        return dd
    return cd


def resolve_active_set(force: Optional[int] = None) -> int:
    """TFT set the tooling should target (see module docstring for priority)."""
    if force:
        return int(force)
    env = os.environ.get("TFT_ACTIVE_SET", "").strip()
    if env.isdigit() and int(env) > 0:
        return int(env)
    return detect_latest_live_set() or DEFAULT_ACTIVE_SET


# ── Per-set file paths ───────────────────────────────────────────────────────

def tftacademy_path(set_num: int) -> str:
    return os.path.join(HERE, f"tftacademy_set{set_num}.json")


def tftactics_path(set_num: int) -> str:
    return os.path.join(HERE, f"tftactics_set{set_num}.json")


def live_snapshot_path(region: str = "na1", tier: str = "challenger") -> str:
    """The homepage ("active set") snapshot alias — no set number in the name."""
    return os.path.join(DATA_DIR, f"snapshot_{region}_{tier}.json")


def set_snapshot_path(set_num: int, region: str = "na1", tier: str = "challenger") -> str:
    """The set-numbered snapshot copy (historical + current-set mirror)."""
    return os.path.join(DATA_DIR, f"snapshot_{region}_{tier}_{set_num}.json")


def snapshot_paths(set_num: int, region: str = "na1", tier: str = "challenger") -> list:
    """Both snapshots the meta page reads for the active set: the live alias and
    the set-numbered copy. Only the ones that exist on disk."""
    return [p for p in (live_snapshot_path(region, tier),
                        set_snapshot_path(set_num, region, tier)) if os.path.exists(p)]
