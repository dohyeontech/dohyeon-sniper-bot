import json
import os
import sys
import threading
import time
import traceback
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

KST = timezone(timedelta(hours=9))


def kst_now_str():
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")

current_dir = os.path.dirname(os.path.abspath(__file__))
if current_dir not in sys.path:
    sys.path.append(current_dir)

from sniper_engine import (STRATEGIES, STRATEGY_KEYS, TICK_INTERVAL_SEC,  # noqa: E402
                           ensure_v4_state, get_candle_cache, run_sniper_tick,
                           set_candle_cache, VERSION)
from candles import CandleCache  # noqa: E402
from persistence import load_state, sync_status  # noqa: E402
from ws_stream import UpbitTradeStream  # noqa: E402

is_running = True
stream = UpbitTradeStream()
_candle_cache = CandleCache(lambda: stream.markets(), top_n=15, refresh_sec=60.0,
                            sleep_between=0.25)
_boot = {"started_at": None, "ticks": 0, "last_error": None}


def engine_loop():
    """1.5초 주기 판단 루프 (단일 스레드 — 4전략 상태 경합 방지)."""
    print(f"[Bot Engine] v{VERSION} 10-strategy league loop started "
          f"(interval {TICK_INTERVAL_SEC}s, strategies {len(STRATEGY_KEYS)}).")
    time.sleep(1.0)
    while is_running:
        t0 = time.time()
        try:
            res = run_sniper_tick(stream)
            _boot["ticks"] += 1
            lead = ""
            lb = res.get("leaderboard") or []
            if lb:
                top = lb[0]
                lead = f" | 1위 {top['key']} {top['ret_pct']:+.2f}%"
            print(f"[Tick {datetime.now(KST).strftime('%H:%M:%S')}] {res.get('status')} | "
                  f"{res.get('event')} | Total {res.get('equity')} KRW{lead}")
        except Exception as e:
            _boot["last_error"] = f"{type(e).__name__}: {e}"
            print(f"[Bot Engine Error] {e}")
            traceback.print_exc()
        elapsed = time.time() - t0
        time.sleep(max(0.2, TICK_INTERVAL_SEC - elapsed))


def ws_watch_loop():
    """웹소켓·캔들·4전략 상태 60초 주기 로그 (Render 로그 검증용)."""
    while is_running:
        try:
            s = stream.stats()
            st = load_state()
            c = _candle_cache.stats()
            board = st.get("leaderboard") or []
            top3 = " ".join(f"{r['key']}={r['ret_pct']:+.2f}%" for r in board[:3])
            print(f"[WS-STATUS] connected={s['ws_connected']} markets={s['ws_markets_count']} "
                  f"ticks/s={s['ws_ticks_per_sec']} total_ticks={s['ws_ticks_total']} "
                  f"reconnects={s['ws_reconnects']} msg_age={s['ws_message_age_sec']}s | "
                  f"candles={c['markets_cached']}/{c['markets_target']} req={c['requests']} | "
                  f"equity={st.get('current_equity')} trades={st.get('total_trades')} | "
                  f"top3 {top3} | gist={sync_status().get('gist_last_sync_at')}")
        except Exception as e:
            print(f"[WS-STATUS] log error: {e}")
        time.sleep(60)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global is_running
    is_running = True
    _boot["started_at"] = kst_now_str()
    try:
        ensure_v4_state()
    except Exception as e:
        print(f"[Boot] state init error: {e}")
    stream.start()
    set_candle_cache(_candle_cache)
    _candle_cache.start()
    threads = [
        threading.Thread(target=engine_loop, name="sniper-engine", daemon=True),
        threading.Thread(target=ws_watch_loop, name="ws-watch", daemon=True),
    ]
    for t in threads:
        t.start()
    yield
    is_running = False
    _candle_cache.stop()
    stream.stop()
    print("[Bot Engine] Shutting down.")


app = FastAPI(title="도현의 테크브리프 · 단타 전략 실시간 비교 리그 v5.4", lifespan=lifespan)


def _trim_trades(strategy_state, keep=0):
    """매매내역은 통합 recent_trades 한 벌만 내려보낸다 (페이로드 절감)."""
    out = dict(strategy_state)
    trades = out.get("recent_trades") or []
    out["recent_trades"] = trades[-keep:] if keep else []
    out["recent_trade_count"] = len(trades)
    return out


def _merged_status():
    state = load_state()
    data = dict(state)
    ws = stream.stats()
    data["ws"] = ws
    data["ws_connected"] = ws["ws_connected"]
    data["ws_markets_count"] = ws["ws_markets_count"]
    data["ws_ticks_per_sec"] = ws["ws_ticks_per_sec"]
    data["ws_ticks_total"] = ws["ws_ticks_total"]
    data["ws_last_message_at"] = ws["ws_last_message_at"]
    data["ws_reconnects"] = ws["ws_reconnects"]
    data["persistence"] = sync_status()
    data["candles"] = _candle_cache.stats()
    data["server_time"] = kst_now_str()
    data["engine_ticks"] = _boot["ticks"]
    data["engine_started_at"] = _boot["started_at"]
    data["engine_last_error"] = _boot["last_error"]

    strategies = state.get("strategies") or {}
    data["strategies"] = {k: _trim_trades(strategies[k]) for k in STRATEGY_KEYS if k in strategies}
    data["strategy_order"] = list(STRATEGY_KEYS)
    data["strategy_meta"] = {
        k: {"key": k, "label": STRATEGIES[k]["label"], "name": STRATEGIES[k]["name"],
            "style": STRATEGIES[k]["style"], "entry": STRATEGIES[k]["entry"],
            "exit": STRATEGIES[k]["exit"], "params": STRATEGIES[k]["params"],
            "btc_filter": bool(STRATEGIES[k]["btc_filter"]),
            "carried_over": STRATEGIES[k]["legacy"]}
        for k in STRATEGY_KEYS
    }
    data["leaderboard"] = state.get("leaderboard") or []
    data["bots"] = data["strategies"]        # 구 대시보드 호환 별칭
    data["tiers"] = {k: data["strategies"][k] for k in ("3m", "10m", "30m")
                     if k in data["strategies"]}
    data["aggregate"] = {
        "equity": data.get("current_equity"),
        "initial_capital": data.get("initial_capital"),
        "ret_pct": data.get("current_ret_pct"),
        "total_trades": data.get("total_trades"),
        "wins": data.get("wins"),
        "losses": data.get("losses"),
        "realized_pnl": data.get("total_realized_pnl"),
        "active_positions": data.get("active_positions", 0),
        "leader": data.get("leader"),
        "laggard": data.get("laggard"),
        "strategy_count": len(STRATEGY_KEYS),
    }

    # 퇴출 계좌는 라이브 수익률과 분리해 보여준다 (숨기지 않고 별도 표기)
    # v5.4: 퇴출 계좌가 두 세대(v4.0 3계좌 + v5.3 6계좌)이므로 두 아카이브를 합산한다.
    archive = state.get("v4_archive") or {}
    retired = archive.get("retired_totals") or {}
    arc53 = state.get("v5_3_archive") or {}
    retired53 = arc53.get("retired_totals") or {}
    retired_all = {
        "count": (retired.get("count") or 0) + (retired53.get("count") or 0),
        "initial_capital": (retired.get("initial_capital") or 0) + (retired53.get("initial_capital") or 0),
        "final_equity": (retired.get("final_equity") or 0) + (retired53.get("final_equity") or 0),
        "trades": (retired.get("trades") or 0) + (retired53.get("trades") or 0),
        "realized_pnl": (retired.get("realized_pnl") or 0) + (retired53.get("realized_pnl") or 0),
    }
    if retired_all["initial_capital"]:
        retired_all["ret_pct"] = round(
            (retired_all["final_equity"] - retired_all["initial_capital"])
            / retired_all["initial_capital"] * 100, 2)
    else:
        retired_all["ret_pct"] = None
    alltime = {
        "live_equity": data.get("current_equity"),
        "live_initial": data.get("initial_capital"),
        "live_ret_pct": data.get("current_ret_pct"),
        "retired_equity": retired_all["final_equity"] or None,
        "retired_initial": retired_all["initial_capital"] or None,
        "retired_ret_pct": retired_all["ret_pct"],
        "retired_count": retired_all["count"],
        "retired_detail": [
            {"version": "v4.0", "count": retired.get("count"), "equity": retired.get("final_equity"),
             "initial": retired.get("initial_capital"), "ret_pct": retired.get("ret_pct")},
            {"version": "v5.3", "count": retired53.get("count"),
             "equity": retired53.get("final_equity"), "initial": retired53.get("initial_capital"),
             "ret_pct": retired53.get("ret_pct")},
        ],
    }
    if retired_all["initial_capital"] and data.get("current_equity") is not None:
        all_equity = (data.get("current_equity") or 0) + retired_all["final_equity"]
        all_initial = (data.get("initial_capital") or 0) + retired_all["initial_capital"]
        alltime.update({"all_equity": round(all_equity), "all_initial": round(all_initial),
                        "all_ret_pct": round((all_equity - all_initial) / all_initial * 100, 2)
                        if all_initial else None})
    data["league_all_time"] = alltime
    data["retired_summary"] = retired_all

    # v5.3: v5.2 리그 아카이브 요약 (alt_rs 퇴출 — 잔고는 confirmed_surge가 승계)
    # v5.4 승계 시 state에서 빠졌어도 저장소의 정적 파일로 계속 제공한다 (기록 무손실)
    arc52 = state.get("v5_2_archive") or _static_archive("v5_2_archive")
    ret52 = arc52.get("retired_totals") or {}
    data["v5_2_archive"] = {
        "archived_at": arc52.get("archived_at"),
        "league": arc52.get("league"),
        "retired_totals": ret52,
        "retired_keys": [r.get("key") for r in (arc52.get("strategies") or [])
                         if r.get("decision") == "retired"],
    }
    data["v5_3_fix"] = state.get("v5_3_fix")
    data["v5_4_fix"] = state.get("v5_4_fix")
    data["v5_3_archive"] = {
        "archived_at": arc53.get("archived_at"),
        "version": arc53.get("version"),
        "period": arc53.get("period"),
        "league": arc53.get("league"),
        "retired_totals": retired53,
        "retired_keys": [r.get("key") for r in (arc53.get("strategies") or [])
                         if r.get("decision") == "retired"],
        "kept_keys": [r.get("key") for r in (arc53.get("strategies") or [])
                      if r.get("decision") != "retired"],
    }
    return data


@app.get("/")
def root():
    return RedirectResponse(url="/dashboard")


@app.get("/health")
def health():
    state = load_state()
    ws = stream.stats()
    strategies = state.get("strategies") or {}
    board = state.get("leaderboard") or []
    return {
        "status": "ok",
        "service": "sniper-bot",
        "version": state.get("version", "unknown"),
        "mode": state.get("mode"),
        "bot_status": state.get("status", "UNKNOWN"),
        "current_equity": state.get("current_equity", 0),
        "strategy_count": len(strategies),
        "strategies": {k: (strategies.get(k) or {}).get("current_equity") for k in STRATEGY_KEYS},
        "leader": board[0] if board else None,
        "ws_connected": ws["ws_connected"],
        "ws_ticks_per_sec": ws["ws_ticks_per_sec"],
        "candles_cached": _candle_cache.stats()["markets_cached"],
        "last_checked": state.get("last_checked_time", ""),
        "server_time": datetime.now(KST).isoformat(),
    }


@app.get("/api/status")
def api_status():
    return JSONResponse(content=_merged_status())


def _static_archive(key):
    """저장소에 함께 두는 정적 아카이브({key}.json)를 읽는다 — 없으면 빈 dict."""
    path = os.path.join(current_dir, f"{key}.json")
    if os.path.isfile(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            print(f"[Archive] static read failed ({key}): {e}")
    return {}


def _archive_response(filename, key):
    """정적 아카이브 파일이 있으면 그 파일을, 없으면 state의 아카이브 블록을 내려준다.

    v5.3까지 이 함수에 filename="" 로 호출하는 경로(v5_2_archive)가 있었는데,
    빈 경로는 `os.path.join(current_dir, "")` = 디렉터리라 open() 이 실패해 500이 났다.
    문자열이 비어 있으면 파일을 건너뛰고 state 블록을 쓴다.
    """
    state = load_state()
    if filename:
        path = os.path.join(current_dir, filename)
        if os.path.isfile(path):
            with open(path, "r", encoding="utf-8") as f:
                return JSONResponse(content=json.load(f))
    return JSONResponse(content=state.get(key) or {})


@app.get("/api/v1-archive")
def api_v1_archive():
    return _archive_response("v1_archive.json", "v1_archive")


@app.get("/api/v2-archive")
def api_v2_archive():
    return _archive_response("v2_archive.json", "v2_archive")


@app.get("/api/v5-2-archive")
def api_v52_archive():
    """v5.2 리그 아카이브 — 퇴출 alt_rs의 최종 성적표와 10계좌 진단 (v5.3 승계 시 생성).

    v5.4 승계에서 state 블록이 넘어오지 않은 배포본을 위해 저장소의 v5_2_archive.json을
    먼저 읽는다(같은 내용을 파일로도 보존). 파일이 없으면 state 블록을 쓴다.
    """
    return _archive_response("v5_2_archive.json", "v5_2_archive")


@app.get("/api/v5-3-archive")
def api_v53_archive():
    """v5.3 리그 아카이브 — 퇴출 6계좌(panic·10m·3m·vwap·pullback·tape)의 최종 성적표와
    4계좌 유지 근거 (v5.4 승계 시 생성)."""
    return _archive_response("", "v5_3_archive")


@app.get("/api/v4-archive")
def api_v4_archive():
    """v4.0 진단 아카이브 — 퇴출·재설계 전략의 최종 성적표와 사유 (v5.0 승계 시 생성)."""
    return _archive_response("v4_archive.json", "v4_archive")


@app.get("/api/ws")
def api_ws():
    return JSONResponse(content={"ws": stream.stats(), "candles": _candle_cache.stats()})


@app.get("/dashboard", response_class=HTMLResponse)
def get_dashboard():
    with open(os.path.join(current_dir, "dashboard.html"), "r", encoding="utf-8") as f:
        return f.read()


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run("main:app", host="0.0.0.0", port=port, reload=False)
