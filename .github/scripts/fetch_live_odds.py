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

SUMMARY_QUERY = (
    "\nquery rw_Summary ($dates: [String!]) {\n"
    "  commonMeetings(dates: $dates, venueCodes: [\"ST\", \"HV\", \"S1\", \"S2\", \"S3\", \"S4\", \"S5\", \"S6\", \"S7\", \"S8\", \"S9\"]) {\n"
    "    date\n    venueCode\n    startTime\n    totalNumberOfRace\n\n"
    "    pmPools(oddsTypes: [WIN,PLA,QIN,QPL,CWA,CWB,CWC,IWN,FCT,TCE,TRI,FF,QTT,DBL,TBL,DT,TT,SixUP]) {\n"
    "      id\n      jackpot\n      leg {\n        number\n        races\n      }\n"
    "      dividends {\n        winComb\n        type\n        seq\n        partialUnit\n        guarantee\n        div\n        partial\n        status\n      }\n"
    "      oddsType\n      hasCombs\n      estimatedDividend\n      comingleStatus\n      rebateRate\n      sellStatus\n      mergedPoolId\n      futureJackpot {\n        venCode\n        meetingDate\n        meetingID\n        firstLegRaceNo\n        mergedBetType\n        poolOrder\n        includeResFund\n        jackpot\n      }\n    }\n    isActive\n    jkSuspensions {\n      commencedOn\n      desc {\n        code\n        english\n        chinese\n      }\n      jockeyId\n      jockeyNms {\n        chinese\n        code\n        english\n      }\n      resumedOn\n      spsnTyp\n    }\n    foPools {\n      oddsType\n      oddsTypeDes {\n        chinese\n        english\n      }\n      instNo\n    }\n    stewards {\n      name_ch\n      name_en\n      role {\n        english\n        chinese\n        code\n      }\n      sequenceNumber\n    }\n    venueDes {\n      chinese\n      english\n      code\n    }\n    country {\n      namech\n      nameen\n      seq\n    }\n    penetrometerReadings {\n      reading\n      readingTime\n    }\n    hammerReadings {\n      readingTime\n      reading\n    }\n    meetingTrack_ch\n    meetingTrack_en\n    meetingType\n    meetingTrackCode\n    status\n    isSeasonLastMeeting\n    course {\n      chinese\n      code\n      english\n    }\n    races {\n      no\n      raceCourse {\n        code\n        displayCode\n        description_en\n        description_ch\n      }\n      raceTrack {\n        code\n        description_en\n        description_ch\n      }\n      go_ch\n      go_en\n      goCode\n      venueCode\n    }\n  }\n}\n"
)

WEATHER_QUERY = (
    "\nquery Weather {\n  weather {\n    racecourse\n    sectional {\n      location\n      date\n      time\n"
    "      avgCorrectedWindDirection\n      avgCorrectedWindSpeed\n      correctedGustDirection\n      correctedGustSpeed\n"
    "      gpsPosition\n      supplyVoltage\n      status\n      isValid\n    }\n    weatherStation {\n      location\n"
    "      date\n      time\n      avgCorrectedWindDirection\n      avgCorrectedWindSpeed\n      correctedGustDirection\n      correctedGustSpeed\n"
    "      gpsPosition\n      supplyVoltage\n      relativeHumidity\n      temperature\n"
    "      solarRadiation\n      sunshineHour\n      pressure\n      correctedGustSpeedDailyMax\n"
    "      relativeHumidityDailyMax\n      relativeHumidityDailyMin\n      temperatureDailyMax\n      temperatureDailyMin\n"
    "      rainFallPrecipitation1Min\n      rainFallPrecipitation10Min\n      rainPrecipitationDailyTotal\n"
    "      soilVolumeticWaterContent\n      soilMoistureLoss1Min\n      soilMoistureLossDailyTotal\n      soilMoistureLoss24H\n"
    "      status\n      isValid\n    }\n  }\n}\n\n  "
)

DONE_STATUSES = {"FINAL", "PAY", "PAYOUT", "RESULT", "CLOSED", "COMPLETED", "ABANDONED"}
RESULT_STATUSES = {"FINAL", "PAY", "PAYOUT", "RESULT", "CLOSED", "COMPLETED"}
SINGLE_RACE_POOLS = {
    "獨贏",
    "位置",
    "連贏",
    "位置Q",
    "二重彩",
    "三重彩",
    "單T",
    "四連環",
    "四重彩",
}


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


def _decode_http_bytes(raw: bytes, enc: str) -> str:
    enc_l = (enc or "").lower()
    if "gzip" in enc_l or raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    elif "deflate" in enc_l:
        raw = zlib.decompress(raw)
    return raw.decode("utf-8", errors="replace")


def _gql_post(
    query: str,
    variables: dict[str, Any] | None,
    timeout: int = 20,
    operation_name: str = "racing",
) -> dict[str, Any]:
    body = json.dumps({
        "operationName": operation_name,
        "variables": variables,
        "query": query,
    }).encode("utf-8")
    req = urllib_request.Request(
        HKJC_GQL_ENDPOINT, data=body, headers=HKJC_HEADERS, method="POST"
    )
    with urllib_request.urlopen(req, timeout=timeout) as resp:
        txt = _decode_http_bytes(resp.read(), resp.headers.get("Content-Encoding") or "")
        return json.loads(txt)


def _fetch_live_track_status(
    target_date: str,
    venue: str,
    include_weather: bool = True,
) -> dict[str, Any]:
    """Fetch live per-race official going, penetrometer, Clegg hammer, and on-track rainfall."""
    venue_u = venue.upper()
    out: dict[str, Any] = {
        "penetrometer": "",
        "penetrometer_time": "",
        "hammer": "",
        "hammer_time": "",
        "going_by_race": {},
        "weather": None,
    }
    try:
        sm = _gql_post(SUMMARY_QUERY, {"dates": [target_date]}, timeout=10, operation_name="rw_Summary")
        for m in (sm.get("data") or {}).get("commonMeetings") or []:
            if str(m.get("venueCode") or "").upper() != venue_u:
                continue
            pens = [p for p in (m.get("penetrometerReadings") or []) if p and str(p.get("reading") or "").strip()]
            if pens:
                pens.sort(key=lambda p: str(p.get("readingTime") or ""), reverse=True)
                out["penetrometer"] = str(pens[0]["reading"]).strip()
                m_hm = re.search(r"T(\d{2}:\d{2})", str(pens[0].get("readingTime") or ""))
                out["penetrometer_time"] = m_hm.group(1) if m_hm else ""
            hams = [h for h in (m.get("hammerReadings") or []) if h and str(h.get("reading") or "").strip()]
            if hams:
                hams.sort(key=lambda h: str(h.get("readingTime") or ""), reverse=True)
                out["hammer"] = str(hams[0]["reading"]).strip()
                m_hm = re.search(r"T(\d{2}:\d{2})", str(hams[0].get("readingTime") or ""))
                out["hammer_time"] = m_hm.group(1) if m_hm else ""
            g_map: dict[str, str] = {}
            for ra in m.get("races") or []:
                rno = _safe_int(ra.get("no"))
                go_ch = str(ra.get("go_ch") or "").strip()
                if rno and go_ch:
                    g_map[str(rno)] = go_ch
            out["going_by_race"] = g_map
            break
    except Exception:
        pass

    if include_weather:
        try:
            w = _gql_post(WEATHER_QUERY, None, timeout=8, operation_name="Weather")
            for rc in (w.get("data") or {}).get("weather") or []:
                if str(rc.get("racecourse") or "").upper() != venue_u:
                    continue
                ws = rc.get("weatherStation") or {}
                if isinstance(ws, list):
                    ws = ws[0] if ws else {}
                if isinstance(ws, dict) and ws:
                    def _f1(v: Any) -> float | None:
                        try:
                            return round(float(v), 1)
                        except (TypeError, ValueError):
                            return None
                    out["weather"] = {
                        "time": str(ws.get("time") or "")[:5],
                        "temp_c": _f1(ws.get("temperature")),
                        "humidity_pct": _f1(ws.get("relativeHumidity")),
                        "rain_10m_mm": _f1(ws.get("rainFallPrecipitation10Min")),
                        "rain_daily_mm": _f1(ws.get("rainPrecipitationDailyTotal")),
                        "soil_moisture_pct": _f1(ws.get("soilVolumeticWaterContent")),
                        "wind_kph": _f1(ws.get("avgCorrectedWindSpeed")),
                    }
                break
        except Exception:
            pass
    return out


def parse_hkjc_dividends_html(html_doc: str) -> list[dict[str, str]]:
    """Extract official HKJC single-race $10 dividends from LocalResults.aspx HTML."""
    m = re.search(
        r"<table[^>]*>\s*<thead>\s*<tr[^>]*>\s*<td[^>]*>\s*派彩.*?</table\s*>",
        html_doc,
        re.S | re.I,
    )
    if not m:
        return []
    tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody\s*>", m.group(0), re.S | re.I)
    body_html = tbody_m.group(1) if tbody_m else m.group(0)

    out: list[dict[str, str]] = []
    current_pool = ""
    for tr_m in re.finditer(r"<tr[^>]*>(.*?)</tr\s*>", body_html, re.S | re.I):
        cells = [
            re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", td_m.group(1))).strip()
            for td_m in re.finditer(r"<td[^>]*>(.*?)</td\s*>", tr_m.group(1), re.S | re.I)
        ]
        if len(cells) >= 3:
            current_pool = cells[0].replace(" ", "")
            comb, payout = cells[1].strip(), cells[2].strip()
        elif len(cells) == 2 and current_pool:
            comb, payout = cells[0].strip(), cells[1].strip()
        else:
            continue
        if current_pool not in SINGLE_RACE_POOLS:
            continue
        if not comb or not payout or "彩池" in current_pool:
            continue
        out.append({"pool": current_pool, "comb": comb, "payout": payout})
    return out


def fetch_hkjc_race_dividends(
    race_date: str, venue: str, race_no: int, timeout: int = 10
) -> list[dict[str, str]]:
    """Fetch official HKJC LocalResults.aspx dividends for one finished race."""
    ymd_slash = race_date.strip().replace("-", "/")
    url = (
        "https://racing.hkjc.com/racing/information/Chinese/Racing/LocalResults.aspx"
        f"?RaceDate={ymd_slash}&Racecourse={venue.upper()}&RaceNo={int(race_no)}"
    )
    headers = {
        "accept": "text/html,application/xhtml+xml,*/*;q=0.8",
        "accept-encoding": "gzip, deflate",
        "accept-language": "zh-HK,zh-TW;q=0.9,zh;q=0.8",
        "user-agent": HKJC_HEADERS["user-agent"],
    }
    req = urllib_request.Request(url, headers=headers, method="GET")
    with urllib_request.urlopen(req, timeout=timeout) as resp:
        html_doc = _decode_http_bytes(resp.read(), resp.headers.get("Content-Encoding") or "")
    return parse_hkjc_dividends_html(html_doc)


def _dividends_complete(divs: list[dict[str, str]] | None, field_size: int = 0) -> bool:
    """Return True once HKJC dividends contain all core pools (including First4/Quartet when field >= 4)."""
    if not divs:
        return False
    pools = {str(d.get("pool") or "").strip() for d in divs}
    core = {"獨贏", "位置", "連贏", "二重彩", "三重彩", "單T"}
    if not core.issubset(pools):
        return False
    if field_size >= 4 and not {"四連環", "四重彩"}.issubset(pools):
        return False
    if field_size >= 7 and "位置Q" not in pools:
        return False
    return True


IN_PLAY_OR_POST_STATUSES = DONE_STATUSES | {
    "CLOSED",
    "RUNNING",
    "INTERIM",
    "PROVISIONAL",
    "AUTHORIZED",
    "VOID",
    "STOP_SELL",
}


def _meeting_matches_date_venue(meeting: dict[str, Any], target_date: str, venue: str) -> bool:
    """Verify HKJC CARD_QUERY response actually belongs to target_date + venue.

    On non-race days HKJC GraphQL may return the most recent meeting; runner IDs
    are prefixed with `<YYYYMMDD><VENUE>` (e.g. `20270101ST01H436`).
    """
    prefix = f"{target_date.replace('-', '')}{venue.upper()}"
    for ra in meeting.get("races") or []:
        for ru in ra.get("runners") or []:
            rid = str(ru.get("id") or "").strip().upper()
            if rid:
                return rid.startswith(prefix)
    return False


def _load_local_post_times(
    target_date: str,
    venue: str,
    repo_root: Path | None = None,
) -> dict[int, str]:
    """Extract scheduled race post times (`YYYY-MM-DDTHH:MM:00+08:00`) from local index.html."""
    root = repo_root if repo_root is not None else Path(__file__).resolve().parents[2]
    out: dict[int, str] = {}
    for fname in ("index.html", "web.html"):
        fpath = root / fname
        if not fpath.exists():
            continue
        try:
            doc = fpath.read_text(encoding="utf-8", errors="replace")
            m_meta = re.search(r"var\s+MEETING_META\s*=\s*(\{.*?\});", doc)
            if not m_meta:
                continue
            meta = json.loads(m_meta.group(1))
            if str(meta.get("date") or "")[:10] != target_date:
                continue
            if str(meta.get("venue") or "").upper() != venue.upper():
                continue
            m_races = re.search(r"var\s+RACES\s*=\s*(\[.*?\]);\n", doc)
            if not m_races:
                continue
            for ra in json.loads(m_races.group(1)):
                rno = _safe_int(ra.get("raceNo"))
                pt = str(ra.get("postTime") or "").strip()
                if rno and re.match(r"^\d{1,2}:\d{2}$", pt):
                    hh, mm = pt.split(":")
                    out[rno] = f"{target_date}T{int(hh):02d}:{int(mm):02d}:00+08:00"
            if out:
                return out
        except Exception:
            continue
    return out


def _compute_mtp(post_iso: str, now_hkt: datetime) -> float | None:
    if not post_iso:
        return None
    try:
        pt = datetime.fromisoformat(post_iso.replace("Z", "+00:00"))
        if pt.tzinfo is None:
            pt = pt.replace(tzinfo=HKT)
        return round((pt.astimezone(HKT) - now_hkt.astimezone(HKT)).total_seconds() / 60.0, 2)
    except ValueError:
        return None


def update_pre_off_entry(
    existing: dict[str, Any] | None,
    *,
    declared_nos: list[int],
    odds: dict[str, float],
    place_odds: dict[str, float] | None = None,
    r_status: str,
    pool_status: str,
    sell_status: str,
    has_winner: bool,
    post_iso: str,
    last_upd: str,
    now_hkt: datetime,
) -> dict[str, Any] | None:
    """Maintain a race's pre-off ~1-minute WIN+PLA odds snapshot and lock before jump.

    Updates continuously on every 45s poll ONLY while:
      - The race has not jumped/finished (`r_status` & `pool_status` active, no winner),
      - HKJC WIN pool is actively accepting bets (`sell_status == 'START_SELL'`),
      - Current time is at least 5s (`0.08` min) before scheduled post time (when known),
      - Every declared active runner has valid WIN odds > 1.0.
    The moment any cutoff is reached (`< 5s` to post or `STOP_SELL` / `CLOSED`),
    the last valid pre-off snapshot is permanently marked `locked: True`.
    """
    already_locked = bool(existing and existing.get("locked"))
    mtp_val = _compute_mtp(post_iso, now_hkt) if post_iso else None
    before_cutoff = (mtp_val is None) or (mtp_val >= 0.08)
    is_pre_race = (not has_winner) and (r_status.upper() not in IN_PLAY_OR_POST_STATUSES)
    is_selling = (sell_status.upper() == "START_SELL") and (
        pool_status.upper() not in IN_PLAY_OR_POST_STATUSES
    )
    complete_field = bool(declared_nos) and all(
        str(h) in odds and float(odds[str(h)]) > 1.0 for h in declared_nos
    )

    if (not already_locked) and is_pre_race and is_selling and before_cutoff and complete_field:
        clean_odds = {str(h): round(float(odds[str(h)]), 2) for h in sorted(declared_nos)}
        clean_pla = {
            str(h): round(float(place_odds[str(h)]), 2)
            for h in sorted(declared_nos)
            if place_odds and str(h) in place_odds and float(place_odds[str(h)]) > 1.0
        }
        body: dict[str, Any] = {
            "odds": clean_odds,
            "captured_at_hkt": now_hkt.isoformat(timespec="seconds"),
            "captured_hhmm": now_hkt.strftime("%H:%M"),
            "captured_hhmmss": now_hkt.strftime("%H:%M:%S"),
            "pool_update_hkt": last_upd or "",
            "post_time_hkt": post_iso or "",
            "minutes_before_post": mtp_val,
            "sell_status": sell_status.upper(),
        }
        if clean_pla:
            body["place_odds"] = clean_pla
        digest = hashlib.sha256(
            json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        return {**body, "locked": False, "sha256": digest}

    if existing:
        if (not before_cutoff) or (not is_selling) or (not is_pre_race):
            if not existing.get("locked"):
                return {**existing, "locked": True}
        return existing
    return None


def _fetch_pm_win_odds(
    race_date: str, venue: str, race_no: int
) -> tuple[dict[str, float], dict[str, float], str, str, str]:
    resp = _gql_post(
        ODDS_QUERY,
        {"date": race_date, "venueCode": venue, "oddsTypes": ["WIN", "PLA"], "raceNo": race_no},
    )
    meetings = (resp.get("data") or {}).get("raceMeetings") or []
    if not meetings:
        return {}, {}, "", "", ""
    win_map: dict[str, float] = {}
    pla_map: dict[str, float] = {}
    last_upd = ""
    pool_status = ""
    sell_status = ""
    for pool in meetings[0].get("pmPools") or []:
        otype = str(pool.get("oddsType") or "").upper()
        if otype not in ("WIN", "PLA"):
            continue
        if otype == "WIN":
            pool_status = str(pool.get("status") or "")
            sell_status = str(pool.get("sellStatus") or "")
            last_upd = str(pool.get("lastUpdateTime") or "")
        target = win_map if otype == "WIN" else pla_map
        for node in pool.get("oddsNodes") or []:
            hno = _parse_comb_horse_no(node.get("combString"))
            val = _safe_float(node.get("oddsValue"))
            if hno is not None and val is not None:
                target[str(hno)] = val
    return win_map, pla_map, last_upd, pool_status, sell_status


def fetch_today_snapshot(
    target_date: str,
    venue_hint: str = "",
    dividends_cache: dict[int, list[dict[str, str]]] | None = None,
    pre_off_cache: dict[int, dict[str, Any]] | None = None,
    post_times_cache: dict[int, str] | None = None,
    going_cache: dict[int, str] | None = None,
    track_cache: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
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
        if meetings and (meetings[0].get("races") or []) and _meeting_matches_date_venue(meetings[0], target_date, v):
            chosen_venue = v
            chosen_meeting = meetings[0]
            break

    if not chosen_meeting:
        return None

    if dividends_cache is None:
        dividends_cache = {}
    if pre_off_cache is None:
        pre_off_cache = {}
    if post_times_cache is None:
        post_times_cache = {}
    if going_cache is None:
        going_cache = {}
    if track_cache is None:
        track_cache = {}

    local_pts = _load_local_post_times(target_date, chosen_venue)
    for rk, pt_iso in local_pts.items():
        post_times_cache.setdefault(rk, pt_iso)

    now_hkt = datetime.now(HKT)
    m_status = str(chosen_meeting.get("status") or "").upper()
    cur_race = _safe_int(chosen_meeting.get("currentNumberOfRace"))
    races_payload: dict[str, Any] = {}
    declared_by_race: dict[int, list[int]] = {}
    has_winner_by_race: dict[int, bool] = {}
    active_races: list[int] = []
    finished_races: list[int] = []

    for ra in chosen_meeting.get("races") or []:
        rno = _safe_int(ra.get("no"))
        if not rno:
            continue
        r_status = str(ra.get("status") or "").upper()
        odds: dict[str, float] = {}
        scratched: list[int] = []
        declared_nos: list[int] = []
        placings: list[dict[str, Any]] = []
        for ru in ra.get("runners") or []:
            hno = _safe_int(ru.get("no"))
            if not hno:
                continue
            st = str(ru.get("status") or "")
            if any(tok in st.lower() for tok in ("scratch", "withdraw", "standby", "reserve")):
                if any(tok in st.lower() for tok in ("scratch", "withdraw")):
                    scratched.append(hno)
                continue
            declared_nos.append(hno)
            w = _safe_float(ru.get("winOdds"))
            if w is not None:
                odds[str(hno)] = w
            fpos = _safe_int(ru.get("finalPosition"))
            if fpos is not None and fpos >= 1:
                entry: dict[str, Any] = {
                    "pos": fpos,
                    "no": hno,
                    "name": str(ru.get("name_ch") or "").strip(),
                }
                if w is not None:
                    entry["sp"] = w
                if ru.get("deadHeat"):
                    entry["dh"] = True
                placings.append(entry)

        declared_by_race[rno] = sorted(declared_nos)
        placings.sort(key=lambda x: (int(x["pos"]), int(x["no"])))
        has_winner = any(int(x["pos"]) == 1 for x in placings)
        has_winner_by_race[rno] = has_winner
        top4 = [x for x in placings if int(x["pos"]) <= 4] or placings[:4]

        if r_status not in DONE_STATUSES:
            active_races.append(rno)
        race_entry: dict[str, Any] = {
            "status": r_status,
            "odds": odds,
            "scratched": sorted(scratched),
        }
        if post_times_cache.get(rno):
            race_entry["post_time_hkt"] = post_times_cache[rno]
        if has_winner and (r_status in RESULT_STATUSES or len(top4) >= 3):
            race_entry["top4"] = top4
            finished_races.append(rno)
        races_payload[str(rno)] = race_entry

    # Overlay freshest WIN + PLA pool odds for all non-finished races & maintain T-1m pre_off lock
    pool_meta_by_race: dict[int, tuple[str, str, str]] = {}
    for rno in sorted(active_races):
        try:
            pm_odds, pm_pla, last_upd, pool_st, sell_st = _fetch_pm_win_odds(target_date, chosen_venue, rno)
            if pm_odds:
                races_payload[str(rno)]["odds"].update(pm_odds)
            if pm_pla:
                races_payload[str(rno)]["place_odds"] = pm_pla
            if last_upd:
                races_payload[str(rno)]["last_update"] = last_upd
            if pool_st:
                races_payload[str(rno)]["pool_status"] = pool_st
            if sell_st:
                races_payload[str(rno)]["sell_status"] = sell_st
            pool_meta_by_race[rno] = (last_upd, pool_st, sell_st)
        except Exception as exc:
            print(f"[warn] ODDS_QUERY R{rno} failed: {exc}", file=sys.stderr)
        time.sleep(0.12)

    for rno_str, r_entry in races_payload.items():
        rno = int(rno_str)
        last_upd, pool_st, sell_st = pool_meta_by_race.get(rno, ("", "", "STOP_SELL"))
        updated_po = update_pre_off_entry(
            pre_off_cache.get(rno),
            declared_nos=declared_by_race.get(rno, []),
            odds=r_entry["odds"],
            place_odds=r_entry.get("place_odds"),
            r_status=r_entry["status"],
            pool_status=pool_st,
            sell_status=sell_st,
            has_winner=has_winner_by_race.get(rno, False),
            post_iso=post_times_cache.get(rno, ""),
            last_upd=last_upd,
            now_hkt=now_hkt,
        )
        if updated_po:
            pre_off_cache[rno] = updated_po
            r_entry["pre_off"] = updated_po

    # Populate official single-race dividends for finished races (retry until all core pools including First4/Quartet publish)
    for rno in sorted(finished_races):
        cached = dividends_cache.get(rno)
        field_sz = len(declared_by_race.get(rno, []))
        if _dividends_complete(cached, field_sz):
            races_payload[str(rno)]["dividends"] = cached
            continue
        if cached:
            races_payload[str(rno)]["dividends"] = cached
        try:
            divs = fetch_hkjc_race_dividends(target_date, chosen_venue, rno)
            if divs and len(divs) >= len(cached or []):
                dividends_cache[rno] = divs
                races_payload[str(rno)]["dividends"] = divs
        except Exception as exc:
            print(f"[warn] DIVIDENDS R{rno} failed: {exc}", file=sys.stderr)
        time.sleep(0.12)

    # Fetch live per-race official going, penetrometer, Clegg hammer & on-track rainfall (when races active)
    track_live = _fetch_live_track_status(
        target_date,
        chosen_venue,
        include_weather=bool(active_races),
    )
    live_going_map = track_live.get("going_by_race") or {}
    for rk_g, gv in live_going_map.items():
        if rk_g.isdigit() and gv:
            going_cache[int(rk_g)] = gv
    for rk_g in races_payload:
        if rk_g.isdigit() and going_cache.get(int(rk_g)):
            races_payload[rk_g]["going"] = going_cache[int(rk_g)]

    if track_live.get("penetrometer"):
        track_cache["penetrometer"] = track_live["penetrometer"]
        if track_live.get("penetrometer_time"):
            track_cache["penetrometer_time"] = track_live["penetrometer_time"]
    if track_live.get("hammer"):
        track_cache["hammer"] = track_live["hammer"]
        if track_live.get("hammer_time"):
            track_cache["hammer_time"] = track_live["hammer_time"]
    if track_live.get("weather"):
        track_cache["weather"] = track_live["weather"]
    track_payload = dict(track_cache)

    snap_out: dict[str, Any] = {
        "schema": "hkjc_live_odds_v3",
        "date": target_date,
        "venue": chosen_venue,
        "meeting_status": m_status,
        "current_race": cur_race,
        "active_races": sorted(active_races),
        "finished_races": sorted(finished_races),
        "updated_at_hkt": now_hkt.isoformat(timespec="seconds"),
        "updated_hhmmss": now_hkt.strftime("%H:%M:%S"),
        "source": "HKJC",
        "races": races_payload,
    }
    if track_payload:
        snap_out["track"] = track_payload
    return snap_out


def _content_fingerprint(payload: dict[str, Any]) -> str:
    trk = payload.get("track") or {}
    w = trk.get("weather") or {}
    rain10 = float(w.get("rain_10m_mm") or 0.0) if isinstance(w, dict) else 0.0
    rain_day = float(w.get("rain_daily_mm") or 0.0) if isinstance(w, dict) else 0.0
    stable = {
        "date": payload.get("date"),
        "venue": payload.get("venue"),
        "meeting_status": payload.get("meeting_status"),
        "current_race": payload.get("current_race"),
        "penetrometer": trk.get("penetrometer") or "",
        "hammer": trk.get("hammer") or "",
        "rain_flag": (rain10 >= 0.5, int(rain_day)),
        "races": payload.get("races"),
    }
    raw = json.dumps(stable, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _read_remote_snapshot(repo: str, branch: str) -> dict[str, Any] | None:
    url = f"https://raw.githubusercontent.com/{repo}/{branch}/live_odds.json"
    try:
        req = urllib_request.Request(url, headers={"user-agent": "hkjc-live-odds-bot/1.0"})
        with urllib_request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data if isinstance(data, dict) else None
    except Exception:
        return None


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
    parser = argparse.ArgumentParser(description="Poll live HKJC WIN odds + results and push single-commit JSON branch")
    parser.add_argument("--date", default="", help="Override HKT race date YYYY-MM-DD")
    parser.add_argument("--venue", default="", help="Optional venue hint ST/HV")
    parser.add_argument("--branch", default="live-odds", help="Target orphan branch")
    parser.add_argument("--duration-sec", type=int, default=555, help="Max polling window in seconds")
    parser.add_argument("--interval-sec", type=int, default=45, help="Seconds between polls")
    parser.add_argument("--force-first", action="store_true", help="Always push first valid snapshot")
    parser.add_argument("--dry-run", action="store_true", help="Fetch once without pushing")
    args = parser.parse_args()

    repo = os.environ.get("GITHUB_REPOSITORY", "tsangapikey1-lab/hkjc-live")
    token = os.environ.get("GITHUB_TOKEN", "")
    target_date = args.date.strip() or datetime.now(HKT).strftime("%Y-%m-%d")

    start_mono = time.monotonic()
    remote = _read_remote_snapshot(repo, args.branch)
    dividends_cache: dict[int, list[dict[str, str]]] = {}
    pre_off_cache: dict[int, dict[str, Any]] = {}
    post_times_cache: dict[int, str] = {}
    going_cache: dict[int, str] = {}
    track_cache: dict[str, Any] = {}
    if remote and remote.get("date") == target_date and isinstance(remote.get("races"), dict):
        if isinstance(remote.get("track"), dict):
            track_cache = dict(remote["track"])
        for rk, rv in remote["races"].items():
            if not rk.isdigit() or not isinstance(rv, dict):
                continue
            rno_i = int(rk)
            if rv.get("dividends"):
                dividends_cache[rno_i] = list(rv["dividends"])
            if isinstance(rv.get("pre_off"), dict) and rv["pre_off"].get("odds"):
                pre_off_cache[rno_i] = dict(rv["pre_off"])
            if rv.get("post_time_hkt"):
                post_times_cache[rno_i] = str(rv["post_time_hkt"])
            if rv.get("going"):
                going_cache[rno_i] = str(rv["going"])

    last_fp = "" if args.force_first else (_content_fingerprint(remote) if remote else "")
    pushes = 0
    cycles = 0

    while True:
        cycles += 1
        snap = fetch_today_snapshot(
            target_date,
            venue_hint=args.venue,
            dividends_cache=dividends_cache,
            pre_off_cache=pre_off_cache,
            post_times_cache=post_times_cache,
            going_cache=going_cache,
            track_cache=track_cache,
        )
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
                "finished_races": snap["finished_races"],
                "dividends_loaded": sorted(dividends_cache.keys()),
                "pre_off_locked": sorted(k for k, v in pre_off_cache.items() if v.get("locked")),
                "post_times_loaded": sorted(post_times_cache.keys()),
                "sample_finished": snap["races"].get(str(snap["finished_races"][-1])) if snap["finished_races"] else None,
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
                f"finished={len(snap['finished_races'])} at {snap['updated_hhmmss']} HKT"
            )
        else:
            print(f"[cycle #{cycles}] unchanged at {snap['updated_hhmmss']} HKT")

        # Smart early exit when meeting finished (after dividends are populated) or night meeting hasn't started yet
        now_hkt = datetime.now(HKT)
        missing_divs = any(
            bool(r.get("top4")) and not bool(r.get("dividends"))
            for r in snap["races"].values()
        )
        if (snap["meeting_status"] in DONE_STATUSES or not snap["active_races"]) and not missing_divs:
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
