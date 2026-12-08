#!/usr/bin/env python3
"""Precompute the static Early Boards dataset (public/data/early_boards_{set}.json).

These are cost<=3 early-game "tempo" boards you play stages 2-3 and then SELL to
pivot into a finishing comp. Each line is a nested L4->L7 chain (add one unit per
level; L4-L6 use only cost 1-2 units, L7 may add a single 3-cost). We favour
breadth of *real* combat synergies (each active trait shows its concrete effect).

Content per set: a hand-curated module (early_boards_set18.py) when one exists,
otherwise generated from TFT Academy's openers + our snapshot
(early_boards_auto.py). The active traits + tiers are computed from the set's
catalog (traits membership + traitStyles breakpoints) so the JSON is always
internally consistent. Each set gets its own file, so older sets stay available
as an archive; early_boards_index.json lists them for the page.

Run:  python3 scripts/build_early_boards.py [--set N]   (default: snapshot's set)
Output is fully static and CDN-served (no DB / no RU at request time).
"""
from __future__ import annotations

import argparse
import glob
import importlib
import json
import os
import re
import urllib.request
from datetime import datetime, timezone

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(REPO, "public", "data")
SNAPSHOT = os.path.join(DATA_DIR, "snapshot_na1_challenger.json")
OUT_TMPL = os.path.join(DATA_DIR, "early_boards_{set}.json")
INDEX = os.path.join(DATA_DIR, "early_boards_index.json")
CATALOG_URL = "https://zhu-tft.vercel.app/api/tft-catalog?set={set}"
CATALOG_CACHE = "/tmp/catalog_{set}.json"

ROLL_TIMING = {4: "Stage 2-1", 5: "Stage 2-5", 6: "Stage 3-2", 7: "Stage 4-1"}


def load_catalog(set_num):
    cache = CATALOG_CACHE.format(set=set_num)
    try:
        if os.path.exists(cache):
            with open(cache) as f:
                return json.load(f)
    except Exception:
        pass
    req = urllib.request.Request(CATALOG_URL.format(set=set_num), headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=60) as r:
        data = json.load(r)
    try:
        with open(cache, "w") as f:
            json.dump(data, f)
    except Exception:
        pass
    return data


TEAM_PLANNER_URL = (
    "https://raw.communitydragon.org/latest/plugins/rcp-be-lol-game-data/"
    "global/default/v1/tftchampions-teamplanner.json"
)
TEAM_PLANNER_CACHE = "/tmp/teamplanner.json"


def _norm_key(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


def _http_json(url: str, cache: str):
    """GET JSON with a browser UA (CDragon 403s the default urllib agent)."""
    try:
        if os.path.exists(cache):
            with open(cache) as f:
                return json.load(f)
    except Exception:
        pass
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=30) as r:
        data = json.load(r)
    try:
        with open(cache, "w") as f:
            json.dump(data, f)
    except Exception:
        pass
    return data


def load_team_planner(active_set) -> dict:
    """{norm(displayName) -> team_planner_code} for the active set (or {})."""
    if not active_set:
        return {}
    try:
        data = _http_json(TEAM_PLANNER_URL, TEAM_PLANNER_CACHE)
    except Exception as e:
        print(f"[teamplanner] fetch failed ({e}); team codes disabled")
        return {}
    code_by_name: dict = {}
    for it in data.get(f"TFTSet{active_set}", []) or []:
        name = it.get("display_name") or ""
        code = it.get("team_planner_code")
        if name and isinstance(code, int):
            code_by_name.setdefault(_norm_key(name), code)
    if not code_by_name:
        # Set not on CDragon yet: TFT Academy's hexIndex is the same code.
        try:
            from early_boards_auto import tfta_records
            for c in tfta_records("better_champions", active_set):
                hx = str(c.get("hexIndex") or "")
                if c.get("name") and re.fullmatch(r"[0-9A-Fa-f]{1,3}", hx) and int(hx, 16):
                    code_by_name.setdefault(_norm_key(c["name"]), int(hx, 16))
        except Exception as e:
            print(f"[teamplanner] TFT Academy fallback failed ({e})")
    return code_by_name


def team_code(unit_names, team_planner: dict, active_set) -> str | None:
    """In-game Team Planner code: '02' + 3-hex per champ + padding + 'TFTSetN'."""
    if not team_planner or not active_set:
        return None
    segs, seen = [], set()
    for nm in unit_names:
        key = _norm_key(nm)
        if key in seen:
            continue
        code = team_planner.get(key)
        if code is None:
            continue
        seen.add(key)
        segs.append(format(code, "03x"))
        if len(segs) >= 10:
            break
    if not segs:
        return None
    out = "02" + "".join(segs) + "000" * (10 - len(segs)) + f"TFTSet{active_set}"
    return out if len(out) == 40 else None


def board_positions(units, ranges, carry_name):
    """Assign each L7 unit a hex {row, col} on a 4-row × 7-col board.

    Standard front/back layout: melee (range 1) on the front row, ranged
    (range >= 2) on the back row, with the main carry pushed to a back corner
    for safety. Returns {unit_name: {"row": r, "col": c}} (row 0 = back line,
    row 3 = front line facing the enemy).
    """
    COLS = 7
    back = [u for u in units if (ranges.get(u) or 1) >= 2]
    front = [u for u in units if (ranges.get(u) or 1) < 2]
    # carry to a back corner
    if carry_name in back:
        back.remove(carry_name)
        back = [carry_name] + back

    def place(names, row):
        n = len(names)
        start = max(0, (COLS - n) // 2)
        # keep the carry corner at col 0 rather than centered
        if names and names[0] == carry_name and row == 0:
            start = 0
        out = {}
        col = start
        for nm in names:
            out[nm] = {"row": row, "col": min(col, COLS - 1)}
            col += 1
        return out

    pos = {}
    pos.update(place(back, 0))    # back line
    pos.update(place(front, 3))   # front line
    return pos


def style_to_tier(style: int, breakpoints) -> str:
    # Single-breakpoint "unique" traits (activate at 1 unit) shouldn't read as Prismatic.
    if len(breakpoints) == 1 and breakpoints[0]["minUnits"] == 1:
        return "Unique"
    return {1: "Bronze", 2: "Bronze", 3: "Silver", 4: "Gold", 5: "Gold", 6: "Prismatic"}.get(style, "Bronze")


def load_snapshot(set_num):
    """The set's snapshot: snapshot_na1_challenger_{N}.json, else the live alias."""
    for path in ([os.path.join(DATA_DIR, f"snapshot_na1_challenger_{set_num}.json")] if set_num else []) + [SNAPSHOT]:
        try:
            with open(path) as f:
                snap = json.load(f)
            if not set_num or snap.get("setNum") == set_num:
                return snap
        except Exception:
            continue
    return None


def write_index(data_dir=DATA_DIR):
    """early_boards_index.json from the early_boards_{N}.json files in data_dir."""
    sets = sorted({int(m.group(1)) for p in glob.glob(os.path.join(data_dir, "early_boards_*.json"))
                   if (m := re.search(r"early_boards_(\d+)\.json$", p))}, reverse=True)
    try:
        with open(os.path.join(data_dir, os.path.basename(SNAPSHOT))) as f:
            live = json.load(f).get("setNum")
    except Exception:
        live = None
    active = live if live in sets else (sets[0] if sets else None)
    index = os.path.join(data_dir, os.path.basename(INDEX))
    with open(index, "w") as f:
        json.dump({"sets": sets, "activeSet": active}, f)
    print(f"Wrote {index}: sets={sets} active={active}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--set", type=int, default=None)
    ap.add_argument("--index-only", metavar="DATA_DIR",
                    help="only rebuild early_boards_index.json for the files in DATA_DIR")
    args = ap.parse_args()
    if args.index_only:
        write_index(args.index_only)
        return
    snap = load_snapshot(args.set)
    set_num = args.set or (snap or {}).get("setNum")
    if not set_num:
        raise SystemExit("No set number (pass --set or provide a snapshot)")
    catalog = load_catalog(set_num)
    try:
        content = importlib.import_module(f"early_boards_set{set_num}").__dict__
    except ModuleNotFoundError:
        import early_boards_auto
        content = early_boards_auto.build(set_num, catalog, snap)
    TRAIT_INFO = content["TRAIT_INFO"]
    EXCLUDED_TRAITS = content["EXCLUDED_TRAITS"]
    SYNERGY_GUIDES = content["SYNERGY_GUIDES"]
    LINES = content["LINES"]

    # unit -> set(traits) and unit -> icon, from catalog.traits (list of {name,iconUrl}).
    unit_traits: dict[str, set] = {}
    unit_icon: dict[str, str] = {}
    for trait, units in catalog.get("traits", {}).items():
        for u in units:
            nm = u.get("name")
            if not nm:
                continue
            unit_traits.setdefault(nm, set()).add(trait)
            if u.get("iconUrl") and nm not in unit_icon:
                unit_icon[nm] = u["iconUrl"]

    cunits = catalog.get("units", {})
    def unit_cost(name):
        v = cunits.get(name) or {}
        return v.get("cost")
    def unit_icon_url(name):
        if name in unit_icon:
            return unit_icon[name]
        v = cunits.get(name) or {}
        return v.get("tileIconUrl")

    styles = catalog.get("traitStyles", {})
    trait_icons = catalog.get("traitIcons", {})
    def breakpoints(tr):
        return sorted(styles.get(tr, []), key=lambda x: x["minUnits"])
    def active_tier(tr, count):
        best = None
        for b in breakpoints(tr):
            if count >= b["minUnits"]:
                best = b
        return best

    # Item icon resolver: snapshot builds first, then catalog.items by displayName.
    item_icon: dict[str, str] = {}
    for e in ((snap or {}).get("itemBuilds", {}) or {}).get("units", []):
        for b in e.get("builds", []):
            for it in b.get("items", []):
                if it.get("name") and it.get("iconUrl"):
                    item_icon.setdefault(it["name"], it["iconUrl"])
    item_recipe: dict[str, list] = {}
    for k, v in (catalog.get("items", {}) or {}).items():
        if not isinstance(v, dict):
            continue
        if v.get("displayName") and v.get("iconUrl"):
            item_icon.setdefault(v["displayName"], v["iconUrl"])
        # Component recipe (2 components -> completed item), keyed by both the
        # catalog key and the displayName so item_obj() can look it up by name.
        comp = v.get("composition")
        if comp:
            resolved = [
                {"name": c.get("name"), "iconUrl": c.get("iconUrl")}
                for c in comp
                if isinstance(c, dict) and c.get("name")
            ]
            if resolved:
                item_recipe.setdefault(k, resolved)
                if v.get("displayName"):
                    item_recipe.setdefault(v["displayName"], resolved)

    # In-game Team Planner codes + attack ranges (for L7 board positioning).
    team_planner = load_team_planner(set_num)
    unit_range = {name: (v or {}).get("range") for name, v in cunits.items()}

    # Normalized lookups so apostrophe-less names (e.g. "Guinsoos Rageblade" from
    # boardItems) still resolve to the right icon / recipe / canonical name.
    item_icon_norm = {_norm_key(k): v for k, v in item_icon.items()}
    item_recipe_norm = {_norm_key(k): v for k, v in item_recipe.items()}
    item_name_norm = {_norm_key(k): k for k in item_icon}

    def item_obj(name):
        nk = _norm_key(name)
        return {
            "name": item_name_norm.get(nk, name),
            "iconUrl": item_icon.get(name) or item_icon_norm.get(nk),
            "recipe": item_recipe.get(name) or item_recipe_norm.get(nk),
        }

    # ── Final meta comps (from snapshot.winningBoards.archetypes) ──────────────
    # We match each early line to the final comps whose MAIN CARRY builds the same
    # damage BIS items, so the page can show "play this early → build toward this
    # final board" with a deep link into the meta page.
    TIER_RANK = {"S": 0, "A": 1, "B": 2, "C": 3, "D": 4, "X": 5}
    ROLL_LEVEL_BY_CATEGORY = {
        "1-Cost Reroll": "5",
        "2-Cost Reroll": "6",
        "3-Cost Reroll": "7",
        "Standard (Fast 8)": "8",
        "Fast 9 / Legendaries": "9",
    }

    def resolve_cell(name):
        """A final-board cell: {name, cost, iconUrl} or None."""
        if not name:
            return None
        return {"name": name, "cost": unit_cost(name), "iconUrl": unit_icon_url(name)}

    archetypes = ((snap or {}).get("winningBoards", {}) or {}).get("archetypes", []) or []
    finals = []  # preprocessed, each with a normalized carry-item set for matching
    for arch in archetypes:
        carry = arch.get("carryName") or (arch.get("carries") or [None])[0]
        if not carry:
            continue
        board_items = arch.get("boardItems") or {}
        carry_item_names = list(board_items.get(carry) or [])
        if not carry_item_names:
            # Fallback: the carry's most common items from coreUnits.
            for cu in arch.get("coreUnits", []) or []:
                if cu.get("name") == carry:
                    carry_item_names = [ti.get("name") for ti in (cu.get("topItems") or [])[:3] if ti.get("name")]
                    break
        norm_items = {_norm_key(n) for n in carry_item_names if n}
        carries_set = set(arch.get("carries") or [])
        tanks_set = set(arch.get("tanks") or [])
        summon_icons = arch.get("summonIcons") or {}
        board = arch.get("board") or []

        def cell(name):
            if not name:
                return None
            c = resolve_cell(name)
            if not c.get("iconUrl") and name in summon_icons:
                c["iconUrl"], c["isSummon"] = summon_icons[name], True
            c["isCarry"] = name in carries_set
            c["isTank"] = name in tanks_set
            return c

        board_cells = [
            [cell(row[ci] if ci < len(row) else None) for ci in range(7)]
            for row in (board[:4] if board else [])
        ]

        # Active traits on the final board (computed from the board units, as the
        # meta page does) — icon + breakpoint count + tier.
        tcounts: dict[str, int] = {}
        for row in board_cells:
            for c in row:
                if c and not c.get("isSummon"):
                    for tr in unit_traits.get(c["name"], ()):
                        tcounts[tr] = tcounts.get(tr, 0) + 1
        TIER_ORDER = {"Prismatic": 0, "Gold": 1, "Silver": 2, "Bronze": 3}
        traits_out = []
        for tr, ct in tcounts.items():
            t = active_tier(tr, ct)
            if not t:
                continue
            tier = style_to_tier(t["style"], breakpoints(tr))
            if tier == "Unique":
                continue
            traits_out.append({"name": tr, "count": ct, "tier": tier, "iconUrl": trait_icons.get(tr)})
        traits_out.sort(key=lambda s: (TIER_ORDER.get(s["tier"], 9), -s["count"]))

        def holder(name):
            return {
                "name": name,
                "cost": unit_cost(name),
                "iconUrl": unit_icon_url(name),
                "items": [item_obj(n) for n in (board_items.get(name) or [])[:3]],
            }

        finals.append({
            "id": arch.get("id"),
            "metaName": arch.get("metaName") or f"{carry} comp",
            "tier": arch.get("tier"),
            "tierRank": TIER_RANK.get((arch.get("tier") or "").upper(), 9),
            "category": arch.get("category"),
            "difficulty": arch.get("difficulty"),
            "levelingPath": arch.get("levelingPath"),
            "levelCurve": arch.get("levelCurve") or [],
            "rollLevel": ROLL_LEVEL_BY_CATEGORY.get(arch.get("category") or ""),
            "rollGuidance": arch.get("rollGuidance"),
            "carryName": carry,
            "boardCount": arch.get("boardCount") or 0,
            "teamCode": arch.get("teamCode"),
            "board": board_cells,
            "traits": traits_out,
            "carries": [holder(n) for n in (arch.get("carries") or [])],
            "tanks": [holder(n) for n in (arch.get("tanks") or [])],
            "carryItems": [item_obj(n) for n in carry_item_names[:3]],
            "_normItems": norm_items,
            "_carryItemNames": carry_item_names,
        })

    def match_finals(early_item_names, limit=3, prefer_ids=()):
        """Final comps this line leads into (prefer_ids, in order), then comps
        whose carry shares BIS items with this early carry."""
        want = {_norm_key(n) for n in early_item_names if n}
        by_id = {fb["id"]: fb for fb in finals if fb.get("id")}
        picked = [(None, None, None, [n for n in by_id[i]["_carryItemNames"] if _norm_key(n) in want], by_id[i])
                  for i in dict.fromkeys(prefer_ids) if i in by_id]
        scored = []
        for fb in finals:
            overlap = want & fb["_normItems"]
            if not overlap or fb.get("id") in prefer_ids:
                continue
            matched = [n for n in fb["_carryItemNames"] if _norm_key(n) in want]
            # rank: most shared items, then best tier, then most popular.
            scored.append((len(overlap), fb["tierRank"], fb["boardCount"], matched, fb))
        scored.sort(key=lambda s: (-s[0], s[1], -s[2]))
        out = []
        for _ov, _tr, _bc, matched, fb in (picked + scored)[:limit]:
            out.append({
                "id": fb["id"],
                "metaName": fb["metaName"],
                "tier": fb["tier"],
                "category": fb["category"],
                "difficulty": fb["difficulty"],
                "levelingPath": fb["levelingPath"],
                "levelCurve": fb["levelCurve"],
                "rollLevel": fb["rollLevel"],
                "rollGuidance": fb["rollGuidance"],
                "carryName": fb["carryName"],
                "teamCode": fb["teamCode"],
                "board": fb["board"],
                "traits": fb["traits"],
                "carries": fb["carries"],
                "tanks": fb["tanks"],
                "carryItems": fb["carryItems"],
                "matchedItems": matched,
            })
        return out

    def unit_trait_objs(name):
        # A unit's OWN real traits (from the catalog), for accurate attribution.
        return [
            {"name": tr, "iconUrl": trait_icons.get(tr)}
            for tr in sorted(unit_traits.get(name, ()))
        ]

    def unit_obj(name, carry_name, tank_name):
        return {
            "name": name,
            "cost": unit_cost(name),
            "iconUrl": unit_icon_url(name),
            "isCarry": name == carry_name,
            "isTank": name == tank_name,
        }

    out_lines = []
    for line in LINES:
        carry_name = line["carry"]["name"]
        tank_name = line["tank"]["name"]
        prev_set: set = set()
        levels = []
        for i, roster in enumerate(line["rosters"]):
            level = 4 + i
            counts: dict[str, int] = {}
            for u in roster:
                for tr in unit_traits.get(u, ()):  # active-trait math from catalog
                    counts[tr] = counts.get(tr, 0) + 1
            synergies = []
            for tr, ct in counts.items():
                if tr in EXCLUDED_TRAITS:
                    continue
                t = active_tier(tr, ct)
                if not t:
                    continue
                if tr not in TRAIT_INFO:
                    continue  # skip traits we can't describe (keeps effects honest)
                role, effect = TRAIT_INFO[tr]
                synergies.append({
                    "trait": tr,
                    "count": ct,
                    "tier": style_to_tier(t["style"], breakpoints(tr)),
                    "role": role,
                    "effect": effect,
                    "iconUrl": trait_icons.get(tr),
                })
            # order: tank first, then dmg, then util; stronger tiers / bigger counts first
            role_rank = {"tank": 0, "dmg": 1, "util": 2}
            tier_rank = {"Prismatic": 0, "Gold": 1, "Silver": 2, "Bronze": 3, "Unique": 4}
            synergies.sort(key=lambda s: (role_rank[s["role"]], tier_rank.get(s["tier"], 5), -s["count"]))

            added = [u for u in roster if u not in prev_set]
            prev_set = set(roster)
            units_out = [unit_obj(u, carry_name, tank_name) for u in roster]
            # Positioning is only meaningful for the final (Level 7) example board.
            if level == 7:
                pos = board_positions(roster, unit_range, carry_name)
                for uo in units_out:
                    uo["pos"] = pos.get(uo["name"])
            levels.append({
                "level": level,
                "roll": ROLL_TIMING.get(level),
                "added": added[0] if (added and level > 4) else None,
                "units": units_out,
                "synergies": synergies,
                "synergyCount": len(synergies),
            })

        l7_roster = line["rosters"][-1]
        tc = team_code(l7_roster, team_planner, set_num)

        out_lines.append({
            "id": line["id"],
            "name": line["name"],
            "aka": line.get("aka"),
            "style": line["style"],
            "rank": line["rank"],
            "confidence": line["confidence"],
            "playWhen": line["playWhen"],
            "note": line["note"],
            "specialNote": line.get("specialNote"),
            "teamCode": tc,
            "finalBoards": match_finals(list(line["carry"]["items"]), prefer_ids=line.get("finalIds") or ()),
            "carry": {
                "name": carry_name,
                "cost": unit_cost(carry_name),
                "iconUrl": unit_icon_url(carry_name),
                "traits": unit_trait_objs(carry_name),
                "items": [item_obj(n) for n in line["carry"]["items"]],
            },
            "tank": {
                "name": tank_name,
                "cost": unit_cost(tank_name),
                "iconUrl": unit_icon_url(tank_name),
                "traits": unit_trait_objs(tank_name),
                "items": [item_obj(n) for n in line["tank"]["items"]],
            },
            "levels": levels,
        })

    out_lines.sort(key=lambda l: l["rank"])

    # Synergy guides for the econ / non-combat traits (order preserved).
    synergy_guides = []
    for trait, g in SYNERGY_GUIDES.items():
        synergy_guides.append({
            "trait": trait,
            "iconUrl": trait_icons.get(trait),
            "breakpoints": g["breakpoints"],
            "whatItDoes": g["whatItDoes"],
            "gameplan": g["gameplan"],
            "winCon": g["winCon"],
            "howToPlay": g["howToPlay"],
            "keyUnits": g["keyUnits"],
            "pickWhen": g["pickWhen"],
        })

    payload = {
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "setNum": set_num,
        "rollOdds": {  # shop roll odds by level (cost1..cost5), for context on the page
            "4": [55, 30, 15, 0, 0],
            "5": [45, 33, 20, 2, 0],
            "6": [30, 40, 25, 5, 0],
            "7": [16, 30, 43, 10, 1],
        },
        "lines": out_lines,
        "synergyGuides": synergy_guides,
    }
    if content.get("GUIDES_BLURB"):
        payload["synergyGuidesBlurb"] = content["GUIDES_BLURB"]
    if content.get("RULES"):
        payload["rules"] = content["RULES"]
    out = OUT_TMPL.format(set=set_num)
    with open(out, "w") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"Wrote {out}")
    write_index()
    print(f"  set {set_num} · {len(out_lines)} lines · {len(synergy_guides)} synergy guides")
    for l in out_lines:
        counts = " ".join(f"L{lv['level']}={lv['synergyCount']}" for lv in l["levels"])
        print(f"  - {l['name']}: {counts}")


if __name__ == "__main__":
    main()
