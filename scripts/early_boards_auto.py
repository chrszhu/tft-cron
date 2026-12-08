"""Data-driven Early Boards content for sets without a hand-curated module.

Builds the same structures as early_boards_set18.py (TRAIT_INFO, EXCLUDED_TRAITS,
SYNERGY_GUIDES, LINES) from:
  • TFT Academy's comp guides (scripts/tftacademy_set{N}.json): each comp's
    4-unit early board (the Level 4 opener), stage tips, carries, final board;
  • TFT Academy's trait records: description + per-breakpoint effects;
  • our challenger snapshot: which comps actually perform (tier, board count)
    and the most common items per unit.

Lines are TFT Academy openers ranked by how well the comps they lead into do in
our data; Levels 5–7 greedily add the 1–2 cost unit (3-cost at Level 7) that
turns on or upgrades the most described synergies.
"""
from __future__ import annotations

import json
import os
import re
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
TFTA_RECORDS_URL = "https://api.tftacademy.com/api/collections/{coll}/records"
TIER_RANK = {"S": 0, "A": 1, "B": 2, "C": 3, "D": 4, "X": 5}
MAX_LINES = 8
MAX_GUIDES = 10
STAT_LABEL = {"ap": "AP", "ad": "AD", "as": "Attack Speed", "ar": "Armor & MR",
              "heal": "Health", "ov": "Omnivamp", "mana": "Mana", "crit": "Crit"}
TANK_STATS = {"ar", "heal"}
DMG_STATS = {"ap", "ad", "as", "ov", "crit", "mana"}
TANK_WORDS = ("armor", "magic resist", "durability", "shield", "damage reduction",
              "less damage", "max health", "health")
DMG_WORDS = ("attack damage", "ability power", "attack speed", "damage amp", "critical",
             "precision", "omnivamp", "true damage", "ricochet", "mana regen", "execute")
FALLBACK_TANK_ITEMS = ["Warmog's Armor", "Gargoyle Stoneplate", "Sunfire Cape"]


def _norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


def tfta_records(coll: str, set_num: int) -> list:
    out, page = [], 1
    while True:
        q = urllib.parse.urlencode({"perPage": 500, "page": page, "filter": f"(set={set_num})"})
        req = urllib.request.Request(f"{TFTA_RECORDS_URL.format(coll=coll)}?{q}",
                                     headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=30) as r:
            d = json.load(r)
        out += d.get("items") or []
        if page >= (d.get("totalPages") or 1):
            return out
        page += 1


def _clean(text: str) -> str:
    """TFT Academy markup → plain text; <stat type="ap">12%</stat> → '12% AP'."""
    s = re.sub(r'<stat type="(\w+)">([^<]*)</stat>',
               lambda m: f"{m.group(2)} {STAT_LABEL.get(m.group(1), '')}".strip(), text or "")
    s = re.sub(r"<TFTCurveTable[^>]*/>", "", s)
    s = re.sub(r"<[^>]*>", "", s)
    s = s.replace("&nbsp;", " ")
    s = re.sub(r"\s+", " ", s).strip()
    return re.sub(r"\s+([,.;])", r"\1", s).strip(" ,;")


def _first_sentence(text: str) -> str:
    t = _clean(text)
    m = re.match(r"(.+?[.!])(\s|$)", t)
    return m.group(1) if m else t


def _role(rec: dict) -> str:
    raw = " ".join([rec.get("description") or "", *(rec.get("effects") or [])])
    stats = set(re.findall(r'<stat type="(\w+)">', raw))
    low = _clean(raw).lower()
    tank = len(stats & TANK_STATS) * 2 + sum(w in low for w in TANK_WORDS)
    dmg = len(stats & DMG_STATS) * 2 + sum(w in low for w in DMG_WORDS)
    if tank == dmg == 0:
        return "util"
    return "tank" if tank > dmg else "dmg"


def _effect_lines(rec: dict) -> list:
    out = []
    for e in rec.get("effects") or []:
        if "Placeholder" in (e or ""):
            continue
        c = _clean(e)
        if len(re.sub(r"[\d()%,.; ]", "", c)) >= 3 or re.search(r"\d", c):
            out.append(c)
    return out


def _style(role: str) -> str:
    """TFT Academy champion role ('Magic Caster', 'Attack Marksman') → a short style."""
    if not role:
        return "Flex carry"
    dmg, _, kind = role.partition(" ")
    kind = {"Marksman": "ranged carry", "Fighter": "bruiser", "Caster": "caster",
            "Assassin": "assassin", "Tank": "tank", "Specialist": "specialist"}.get(kind, kind.lower())
    return f"{'AP' if dmg == 'Magic' else 'AD'} {kind}".strip()


def build(set_num: int, catalog: dict, snap: dict | None) -> dict:
    """{TRAIT_INFO, EXCLUDED_TRAITS, SYNERGY_GUIDES, LINES, RULES, GUIDES_BLURB}."""
    comps = json.load(open(os.path.join(HERE, f"tftacademy_set{set_num}.json")))
    champs = {c["name"]: c for c in tfta_records("better_champions", set_num) if c.get("name")}
    trait_recs = {t["name"]: t for t in tfta_records("better_traits", set_num) if t.get("name")}

    unit_traits: dict = {}
    for trait, units in (catalog.get("traits") or {}).items():
        for u in units:
            unit_traits.setdefault(u.get("name"), set()).add(trait)
    cunits = catalog.get("units") or {}
    styles = catalog.get("traitStyles") or {}

    def cost(n):
        return (cunits.get(n) or {}).get("cost") or (champs.get(n) or {}).get("cost")

    def rng(n):
        return (cunits.get(n) or {}).get("range") or 1

    # ── Traits: effect text + role; skip uniques / unplayable ───────────────
    trait_info, excluded = {}, set()
    for name in styles:
        rec = trait_recs.get(name)
        if not rec or rec.get("type") == "unique" or (rec.get("breakpoints") or [0]) == [0]:
            excluded.add(name)
            continue
        effects = _effect_lines(rec)
        desc = _first_sentence(rec.get("description") or "")
        effect = " ".join(x for x in (desc, effects[0] if effects else "") if x)
        if effect:
            trait_info[name] = (_role(rec), effect)

    # ── Rank comps by our challenger data ───────────────────────────────────
    archs = ((snap or {}).get("winningBoards") or {}).get("archetypes") or []
    arch_by_name = {}
    for a in archs:
        for key in (a.get("metaName"), (a.get("opener") or {}).get("label")):
            if key:
                arch_by_name.setdefault(_norm(key), a)

    def comp_score(c):
        a = arch_by_name.get(_norm(c.get("name")))
        if a:
            return (0, TIER_RANK.get((a.get("tier") or "").upper(), 9), -(a.get("boardCount") or 0))
        return (1, int(c.get("tier") or 9), 0)

    comps = [c for c in comps if len(c.get("earlyComp") or []) >= 3]
    comps.sort(key=comp_score)

    groups: dict = {}
    for c in comps:
        key = frozenset(u["name"] for u in c["earlyComp"])
        groups.setdefault(key, []).append(c)
    ordered = sorted(groups.values(), key=lambda g: comp_score(g[0]))[:MAX_LINES]

    builds = {e.get("unit"): e for e in ((snap or {}).get("itemBuilds") or {}).get("units") or []}
    item_names = {i["apiName"]: i.get("name") for i in tfta_records("better_items", set_num) if i.get("apiName")}

    def top_items(unit, n=3):
        """TFT Academy's recommended items for the unit, else our most common build."""
        rec = [item_names.get(a) for a in (champs.get(unit) or {}).get("recommendedItems") or []]
        rec = list(dict.fromkeys(x for x in rec if x))
        if len(rec) >= n:
            return rec[:n]
        for b in (builds.get(unit) or {}).get("builds") or []:
            names = list(dict.fromkeys(i.get("name") for i in b.get("items") or [] if i.get("name")))
            if len(names) >= n:
                return names[:n]
        return rec

    def active_bp(trait, count):
        best = None
        for b in sorted(styles.get(trait) or [], key=lambda x: x["minUnits"]):
            if count >= b["minUnits"]:
                best = b["minUnits"]
        return best

    def counts(roster):
        out: dict = {}
        for u in roster:
            for t in unit_traits.get(u, ()):
                if t in trait_info:
                    out[t] = out.get(t, 0) + 1
        return out

    def add_unit(roster, max_cost, prefer):
        cur = counts(roster)
        has_front = any(rng(u) <= 1 for u in roster)
        best, best_key = None, None
        for name in champs:
            c = cost(name)
            if name in roster or not c or c > max_cost or name not in unit_traits:
                continue
            gain = 0.0
            for t in unit_traits[name]:
                if t not in trait_info:
                    continue
                n = cur.get(t, 0)
                if active_bp(t, n + 1) != active_bp(t, n):
                    gain += 1.0
                elif n:
                    gain += 0.3
            gain += 0.5 if name in prefer else 0
            gain += 0.2 if not has_front and rng(name) <= 1 else 0
            key = (gain, name in prefer, -c)
            if best_key is None or key > best_key:
                best, best_key = name, key
        return best

    lines = []
    for rank, group in enumerate(ordered, 1):
        lead = group[0]
        early = lead["earlyComp"]
        roster = [u["name"] for u in early]
        holder = max(early, key=lambda u: (len(u.get("items") or []), cost(u["name"]) or 0))
        carry = holder["name"]
        carry_items = list(dict.fromkeys(holder.get("items") or []))
        for it in top_items(carry):
            if len(carry_items) >= 3:
                break
            if it not in carry_items:
                carry_items.append(it)
        tanks = [u for u in roster if u != carry and "Tank" in ((champs.get(u) or {}).get("role") or "")]
        tanks = tanks or [u for u in roster if u != carry and rng(u) <= 1] or [u for u in roster if u != carry]
        tank = max(tanks, key=lambda u: cost(u) or 0)
        tank_items = list(dict.fromkeys(top_items(tank) + FALLBACK_TANK_ITEMS))

        prefer = set()
        for c in group:
            prefer |= {u.get("name") for u in (c.get("finalComp") or []) + (c.get("earlyComp") or [])}
        rosters = [list(roster)]
        for level in (5, 6, 7):
            nxt = add_unit(rosters[-1], 3 if level == 7 else 2, prefer)
            rosters.append(rosters[-1] + ([nxt] if nxt else []))

        final_counts = counts(rosters[-1])
        top_traits = sorted(final_counts, key=lambda t: (-(active_bp(t, final_counts[t]) or 0), -final_counts[t]))
        top_traits = [t for t in top_traits if active_bp(t, final_counts[t])][:2]
        tips = {t.get("stage"): t.get("tip") for t in lead.get("tips") or []}
        matched = [arch_by_name.get(_norm(c.get("name"))) for c in group]
        matched = [a for a in matched if a]
        best = matched[0] if matched else None
        streak = ((best or {}).get("opener") or {}).get("streak")
        names = list(dict.fromkeys(c["name"] for c in group))
        reroll = "reroll" in (lead.get("style") or "").lower()

        play = tips.get("Stage 2") or lead.get("description") or ""
        if carry_items:
            play = f"{play} Hold {', '.join(carry_items[:2])} on {carry}.".strip()
        note = " ".join(x for x in (
            "Play for a win-streak." if streak == "win" else "",
            tips.get("Stage 3") or "",
            f"Leads into {', '.join(names[:3])}.",
        ) if x)
        name = f"{carry} — {' / '.join(top_traits)}" if top_traits else f"{carry} opener"
        if any(l["carry"]["name"] == carry for l in lines):
            name = f"{carry} — into {lead['name']}"
        lines.append({
            "id": _norm(f"{carry}-{lead['name']}") or f"line{rank}",
            "name": name,
            "aka": f"TFT Academy opener for {', '.join(names[:3])}",
            "style": _style((champs.get(carry) or {}).get("role") or ""),
            "rank": rank,
            "confidence": ("high" if best and TIER_RANK.get((best.get("tier") or "").upper(), 9) <= 1
                           else "medium" if best else "low"),
            "playWhen": play,
            "note": note,
            "specialNote": (f"This opener leads into a {lead.get('style')} — keep the reroll "
                            f"units instead of selling them." if reroll else None),
            "rosters": rosters,
            "carry": {"name": carry, "items": carry_items[:3]},
            "tank": {"name": tank, "items": tank_items[:3]},
            "finalIds": [a.get("id") for a in matched if a.get("id")],
        })

    # ── Synergy guides: traits the strongest comps are built around ─────────
    guides = {}
    for c in comps:
        cname = _norm(c.get("name"))
        for trait, rec in trait_recs.items():
            if trait in guides or trait in excluded or trait not in styles or len(guides) >= MAX_GUIDES:
                continue
            if _norm(trait) and _norm(trait) in cname:
                users = [x for x in comps if _norm(trait) in _norm(x.get("name"))]
                tips = [f"{t.get('stage')}: {t.get('tip')}" for t in c.get("tips") or [] if t.get("tip")]
                pool = {}
                for x in users:
                    for u in x.get("finalComp") or []:
                        if trait in unit_traits.get(u.get("name"), ()):
                            pool[u["name"]] = pool.get(u["name"], 0) + 1
                for u in (catalog.get("traits") or {}).get(trait) or []:
                    pool.setdefault(u.get("name"), 0)
                key_units = sorted(pool, key=lambda n: (-pool[n], cost(n) or 9))[:6]
                early_names = [u["name"] for u in c.get("earlyComp") or []]
                holder_items = [i for u in c.get("earlyComp") or [] for i in u.get("items") or []]
                stage_tips = {t.get("stage"): t.get("tip") for t in c.get("tips") or []}
                guides[trait] = {
                    "breakpoints": _effect_lines(rec),
                    "whatItDoes": _clean(rec.get("description") or "") or "; ".join(_effect_lines(rec)[:2]),
                    "gameplan": " ".join(x for x in (stage_tips.get("Stage 3"), stage_tips.get("Stage 4")) if x),
                    "winCon": " ".join(x for x in (
                        f"{c['name']}, carried by {', '.join(c.get('carries') or [])}." if c.get("carries") else c["name"],
                        _clean(c.get("description") or ""),
                    ) if x),
                    "howToPlay": tips + ([f"Also played in: {', '.join(x['name'] for x in users[1:4])}."]
                                         if len(users) > 1 else []),
                    "keyUnits": [f"{n} ({cost(n)}c)" if cost(n) else n for n in key_units],
                    "pickWhen": f"You open {', '.join(early_names)}"
                                + (f" and can slam {', '.join(holder_items[:2])}." if holder_items else "."),
                }

    return {
        "TRAIT_INFO": trait_info,
        "EXCLUDED_TRAITS": excluded,
        "SYNERGY_GUIDES": guides,
        "LINES": lines,
        "GUIDES_BLURB": "How to play the traits this set's strongest comps are built around — "
                        "from TFT Academy's comp guides, ranked by our challenger data.",
        "RULES": [
            "Level 4 is TFT Academy's recommended opener for the comps it leads into; "
            "Levels 5–6 add 1–2 cost units and Level 7 may add a 3-cost.",
            "Each added unit is the one that turns on or upgrades the most real synergies; "
            "every active trait shows its effect (unique traits are excluded).",
            "Lines are ranked by how the comps they lead into perform in our challenger games.",
            "Active traits & tiers are computed from the live set data; the Copy team code "
            "button imports the Level 7 board into the in-game Team Planner.",
        ],
    }
