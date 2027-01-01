#!/usr/bin/env python3
"""Lightweight HKJC live WIN odds poller for the public `live-odds` JSON feed.

Stdlib-only. Fetches public HKJC GraphQL race meeting & WIN pool odds and
force-pushes a single-commit orphan branch (`live-odds`) containing ONLY
`live_odds.json` (~3 KB) whenever odds actually change.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib import request as urllib_request

HKT = timezone(timedelta(hours=8))
HKJC_GQL_ENDPOINT = "https://info.cld.hkjc.com/graphql/base/"
HKJC_HEADERS = {
    "accept": "*/*",
    "accept-encoding": "gzip, deflate",
    "accept-language": "en,zh-TW;q=0.9,zh;q=0.8",
    "content-type": "application/json",
    "origin": "https://bet.hkjc.com",
    "referer": "https://bet.hkjc.com/",
    "user-agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
}

# Exact byte-for-byte whitelisted HKJC GraphQL operations (do NOT reformat whitespace!)
CARD_QUERY = (
    "query racing($date: String, $venueCode: String) {\n"
    "  raceMeetings(date: $date, venueCode: $venueCode) {\n"
    "    status\n"
    "    currentNumberOfRace\n"
    "    totalInvestment\n"
    "    races {\n"
    "      no\n"
    "      status\n"
    "      runners {\n"
    "        id\n"
    "        no\n"
    "        standbyNo\n"
    "        status\n"
    "        name_ch\n"
    "        name_en\n"
    "        horse {\n"
    "          id\n"
    "          code\n"
    "        }\n"
    "        color\n"
    "        barrierDrawNumber\n"
    "        handicapWeight\n"
    "        currentWeight\n"
    "        currentRating\n"
    "        internationalRating\n"
    "        gearInfo\n"
    "        racingColorFileName\n"
    "        allowance\n"
    "        trainerPreference\n"
    "        last6run\n"
    "        saddleClothNo\n"
    "        trumpCard\n"
    "        priority\n"
    "        finalPosition\n"
    "        deadHeat\n"
    "        winOdds\n"
    "        jockey {\n"
    "          code\n"
    "          name_en\n"
    "          name_ch\n"
    "        }\n"
    "        trainer {\n"
    "          code\n"
    "          name_en\n"
    "          name_ch\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }\n"
    "}"
)

ODDS_QUERY = (
    "query racing($date: String, $venueCode: String, $oddsTypes: [OddsType], $raceNo: Int) {\n"
    "  raceMeetings(date: $date, venueCode: $venueCode) {\n"
    "    pmPools(oddsTypes: $oddsTypes, raceNo: $raceNo) {\n"
    "      id\n"
    "      status\n"
    "      sellStatus\n"
    "      oddsType\n"
    "      lastUpdateTime\n"
    "      guarantee\n"
    "      minTicketCost\n"
    "      name_en\n"
    "      name_ch\n"
    "      leg {\n"
    "        number\n"
    "        races\n"
    "      }\n"
    "      cWinSelections {\n"
    "        composite\n"
    "        name_ch\n"
    "        name_en\n"
    "        starters\n"
    "      }\n"
    "      oddsNodes {\n"
    "        combString\n"
    "        oddsValue\n"
    "        hotFavourite\n"
    "        oddsDropValue\n"
    "        bankerOdds {\n"
    "          combString\n"
    "          oddsValue\n"
    "        }\n"
    "      }\n"
    "    }\n"
    "  }\n"
    "}"
)

DONE_STATUSES = {"FINAL", "PAY", "PAYOUT", "RESULT", "CLOSED", "COMPLETED", "ABANDONED"}


def _safe_float(val: Any) -> float | None:
    if val in (None, "", "SCR", "—", "-", "N/A"):
        return None
    try:
        v = float(val)
        return round(v, 2) if v > 1.0 else None
    except (TypeError, ValueError):
        return None


def _safe_int(val: Any) -> int | None:
    if val in (None, "", "—", "-"):
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


def _parse_comb_horse_no(comb: Any) -> int | None:
    if comb is None:
        return None
    m = re.match(r"^0*(\d+)$", str(comb).strip())
    return int(m.group(1)) if m else None


def _gql_post(query: str, variables: dict[str, Any], timeout: int = 20) -> dict[str, Any]:
    body = json.dumps({
        "operationName": "racing",
        "variables": variables,
        "query": query,
    }).encode("utf-8")
    req = urllib_request.Request(
        HKJC_GQL_ENDPOINT, data=body, headers=HKJC_HEADERS, method="POST"
    )
    with urllib_request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        enc = (resp.headers.get("Content-Encoding") or "").lower()
        if "gzip" in enc or raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        elif "deflate" in enc:
            raw = zlib.decompress(raw)
        return json.loads(raw.decode("utf-8", errors="replace"))


def _fetch_pm_win_odds(race_date: str, venue: str, race_no: int) -> tuple[dict[str, float], str, str]:
    resp = _gql_post(
        ODDS_QUERY,
        {"date": race_date, "venueCode": venue, "oddsTypes": ["WIN", "PLA"], "raceNo": race_no},
    )
    meetings = (resp.get("data") or {}).get("raceMeetings") or []
    if not meetings:
        return {}, "", ""
    win_map: dict[str, float] = {}
    last_upd = ""
    pool_status = ""
    for pool in meetings[0].get("pmPools") or []:
        if str(pool.get("oddsType") or "").upper() != "WIN":
            continue
        pool_status = str(pool.get("status") or "")
        last_upd = str(pool.get("lastUpdateTime") or "")
        for node in pool.get("oddsNodes") or []:
            hno = _parse_comb_horse_no(node.get("combString"))
            val = _safe_float(node.get("oddsValue"))
            if hno is not None and val is not None:
                win_map[str(hno)] = val
    return win_map, last_upd, pool_status


def fetch_today_snapshot(target_date: str, venue_hint: str = "") -> dict[str, Any] | None:
    venues = [venue_hint.upper()] if venue_hint.upper() in ("ST", "HV") else ["ST", "HV"]
    chosen_venue = ""
    chosen_meeting: dict[str, Any] | None = None
    for v in venues:
        try:
            resp = _gql_post(CARD_QUERY, {"date": target_date, "venueCode": v})
        except Exception as exc:
            print(f"[warn] CARD_QUERY {target_date} {v} failed: {exc}", file=sys.stderr)
            continue
        meetings = (resp.get("data") or {}).get("raceMeetings") or []
        if meetings and (meetings[0].get("races") or []):
            chosen_venue = v
            chosen_meeting = meetings[0]
            break

    if not chosen_meeting:
        return None

    now_hkt = datetime.now(HKT)
    m_status = str(chosen_meeting.get("status") or "").upper()
    cur_race = _safe_int(chosen_meeting.get("currentNumberOfRace"))
    races_payload: dict[str, Any] = {}
    active_races: list[int] = []

    for ra in chosen_meeting.get("races") or []:
        rno = _safe_int(ra.get("no"))
        if not rno:
            continue
        r_status = str(ra.get("status") or "").upper()
        odds: dict[str, float] = {}
        scratched: list[int] = []
        for ru in ra.get("runners") or []:
            hno = _safe_int(ru.get("no"))
            if not hno:
                continue
            st = str(ru.get("status") or "")
            if any(tok in st.lower() for tok in ("scratch", "withdraw")):
                scratched.append(hno)
                continue
            w = _safe_float(ru.get("winOdds"))
            if w is not None:
                odds[str(hno)] = w
        if r_status not in DONE_STATUSES:
            active_races.append(rno)
        races_payload[str(rno)] = {
            "status": r_status,
            "odds": odds,
            "scratched": sorted(scratched),
        }

    # Overlay freshest WIN pool odds for all non-finished races
    for rno in sorted(active_races):
        try:
            pm_odds, last_upd, pool_st = _fetch_pm_win_odds(target_date, chosen_venue, rno)
            if pm_odds:
                races_payload[str(rno)]["odds"].update(pm_odds)
            if last_upd:
                races_payload[str(rno)]["last_update"] = last_upd
            if pool_st:
                races_payload[str(rno)]["pool_status"] = pool_st
        except Exception as exc:
            print(f"[warn] ODDS_QUERY R{rno} failed: {exc}", file=sys.stderr)
        time.sleep(0.12)

    return {
        "schema": "hkjc_live_odds_v1",
        "date": target_date,
        "venue": chosen_venue,
        "meeting_status": m_status,
        "current_race": cur_race,
        "active_races": sorted(active_races),
        "updated_at_hkt": now_hkt.isoformat(timespec="seconds"),
        "updated_hhmmss": now_hkt.strftime("%H:%M:%S"),
        "source": "HKJC",
        "races": races_payload,
    }


def _content_fingerprint(payload: dict[str, Any]) -> str:
    stable = {
        "date": payload.get("date"),
        "venue": payload.get("venue"),
        "meeting_status": payload.get("meeting_status"),
        "current_race": payload.get("current_race"),
        "races": payload.get("races"),
    }
    raw = json.dumps(stable, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _read_remote_fingerprint(repo: str, branch: str) -> str:
    url = f"https://raw.githubusercontent.com/{repo}/{branch}/live_odds.json"
    try:
        req = urllib_request.Request(url, headers={"user-agent": "hkjc-live-odds-bot/1.0"})
        with urllib_request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return _content_fingerprint(data)
    except Exception:
        return ""


def _push_orphan_branch(payload: dict[str, Any], repo: str, branch: str, token: str) -> None:
    with tempfile.TemporaryDirectory(prefix="hkjc_live_odds_") as tmp:
        tmp_path = Path(tmp)
        (tmp_path / "live_odds.json").write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n",
            encoding="utf-8",
        )
        remote_url = f"https://x-access-token:{token}@github.com/{repo}.git"
        cmds = [
            ["git", "init", "-q", "-b", branch],
            ["git", "config", "user.name", "hkjc-live-odds[bot]"],
            ["git", "config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com"],
            ["git", "add", "live_odds.json"],
            [
                "git",
                "commit",
                "-q",
                "-m",
                f"odds: {payload['date']} {payload['venue']} {payload['updated_hhmmss']} HKT",
            ],
            ["git", "push", "--force", "-q", remote_url, f"{branch}:{branch}"],
        ]
        for cmd in cmds:
            res = subprocess.run(cmd, cwd=tmp, capture_output=True, text=True)
            if res.returncode != 0:
                # Never echo token in error logs
                err = (res.stderr or res.stdout or "").replace(token, "***")
                raise RuntimeError(f"git step failed ({cmd[:2]}): {err.strip()}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Poll live HKJC WIN odds and push single-commit JSON branch")
    parser.add_argument("--date", default="", help="Override HKT race date YYYY-MM-DD")
    parser.add_argument("--venue", default="", help="Optional venue hint ST/HV")
    parser.add_argument("--branch", default="live-odds", help="Target orphan branch")
    parser.add_argument("--duration-sec", type=int, default=510, help="Max polling window in seconds")
    parser.add_argument("--interval-sec", type=int, default=45, help="Seconds between polls")
    parser.add_argument("--force-first", action="store_true", help="Always push first valid snapshot")
    parser.add_argument("--dry-run", action="store_true", help="Fetch once without pushing")
    args = parser.parse_args()

    repo = os.environ.get("GITHUB_REPOSITORY", "tsangapikey1-lab/hkjc-live")
    token = os.environ.get("GITHUB_TOKEN", "")
    target_date = args.date.strip() or datetime.now(HKT).strftime("%Y-%m-%d")

    start_mono = time.monotonic()
    last_fp = "" if args.force_first else _read_remote_fingerprint(repo, args.branch)
    pushes = 0
    cycles = 0

    while True:
        cycles += 1
        snap = fetch_today_snapshot(target_date, venue_hint=args.venue)
        if not snap:
            print(json.dumps({"status": "no_meeting_today", "date": target_date}, ensure_ascii=False))
            return 0

        fp = _content_fingerprint(snap)
        changed = fp != last_fp
        if args.dry_run:
            print(json.dumps({
                "status": "dry_run",
                "date": snap["date"],
                "venue": snap["venue"],
                "current_race": snap["current_race"],
                "active_races": snap["active_races"],
                "updated_hhmmss": snap["updated_hhmmss"],
            }, ensure_ascii=False))
            return 0

        if changed:
            if not token:
                raise RuntimeError("GITHUB_TOKEN is required when not in --dry-run mode")
            _push_orphan_branch(snap, repo, args.branch, token)
            last_fp = fp
            pushes += 1
            print(
                f"[push #{pushes}] {snap['date']} {snap['venue']} "
                f"cur=R{snap['current_race']} active={len(snap['active_races'])} "
                f"at {snap['updated_hhmmss']} HKT"
            )
        else:
            print(f"[cycle #{cycles}] unchanged at {snap['updated_hhmmss']} HKT")

        # Smart early exit when meeting finished or night meeting hasn't started yet
        now_hkt = datetime.now(HKT)
        if snap["meeting_status"] in DONE_STATUSES or not snap["active_races"]:
            print(f"[done] meeting finished ({snap['meeting_status']}); pushes={pushes}")
            return 0
        if snap["venue"] == "HV" and now_hkt.hour < 17:
            print(f"[done] HV night meeting not in live window yet ({now_hkt.strftime('%H:%M')} HKT); pushes={pushes}")
            return 0

        elapsed = time.monotonic() - start_mono
        if elapsed + args.interval_sec > args.duration_sec:
            print(f"[done] window complete ({int(elapsed)}s, cycles={cycles}, pushes={pushes})")
            return 0
        time.sleep(args.interval_sec)


if __name__ == "__main__":
    raise SystemExit(main())
