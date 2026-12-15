"""v5.2 「단타 전략 비교 리그 (정체 청산 철폐 + 목표 현실화·노이즈 차단)」 단위 검증.

검증 범위
  [1] 10전략 구조 (규칙 유지 3 / 재설계 4 / 신규 3, 퇴출 3, 시드 2,000만 원)
  [2] 체결 모델 — 업비트 호가단위·왕복 실비용·매수/매도 0.5틱(왕복 1틱)
  [3] ws_stream 스냅샷 신규 필드 (10분 레인지 · 박스 고점 · 대형 매수 체결)
  [4] v4.0 → v5.0 승계 (잔고·전적 보존 / 재설계 포지션 정리 / 퇴출 아카이브 / 신규 시드)
  [5] 진입 게이트 — 변동성 하한 · 비용 배수 · 1일 거래 상한 (대형주 차단)
  [6] 10전략 신호 (각 양성 + 경계 음성)
  [7] 청산 — 목표/손절/트레일링/시간초과 + 스프레드 반영
  [8] 재설계 승계 포지션 강제 정리 (RESET_EXIT)
  [9] BTC 필터 (9전략 차단 + 역추세 1전략 예외)
  [10] 리더보드 집계
  [11] 스테이블코인 전역 제외
  [12] Gist 폴백 상태 보호
  [13] 통합 사이클(틱) — 진입 → 청산 회계
  [14] v5.2 규칙 — 정체 청산 철폐 · 목표 현실화 · 3m/alt_rs 스팸 차단 · 30m/tape_sweep 유지
  [15] v5.1 → v5.2 무손실 승계 (잔고·전적·포지션·v5_fix 보존)

실행: python3 tests/test_v5_league.py
"""
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from collections import deque

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

import persistence  # noqa: E402
import sniper_engine as E  # noqa: E402
from ws_stream import UpbitTradeStream  # noqa: E402

KST = timezone(timedelta(hours=9))
TMP = os.path.join(HERE, "_test_state.json")

os.environ.pop("GIST_TOKEN", None)
os.environ.pop("GIST_ID", None)
if os.path.exists(TMP):
    os.remove(TMP)
persistence.STATE_FILE = TMP
persistence._state_cache = None
persistence._load_source = "local"

BULL = {"is_bearish": False, "btc_price": 92000000, "sma20": 91500000,
        "diff_pct": 0.55, "trend": "BULLISH"}
BEAR = {"is_bearish": True, "btc_price": 91000000, "sma20": 92000000,
        "diff_pct": -0.35, "trend": "BEARISH"}


class FakeStream:
    def __init__(self):
        self.snaps = {}
        self.price = {}
        self._names = {}
        self.extra = []
        self.top = []

    def markets(self):
        return list(self.snaps.keys())

    def names(self):
        return dict(self._names)

    def last_price(self, m):
        return self.price.get(m)

    def market_snapshot(self, m, now_ms=None, **kw):
        return self.snaps.get(m)

    def top_markets(self, n=10):
        return self.top[:n]

    def add_extra_markets(self, codes):
        self.extra = list(codes)


class FakeCandles:
    def __init__(self, data=None):
        self.data = data or {}

    def snapshot(self, market):
        return self.data.get(market)

    def stats(self):
        return {"enabled": True, "markets_cached": len(self.data)}


def snap(market="KRW-T", price=50_000.0, short_krw=40_000_000.0, surge=5.0, bid=0.8,
         chg=1.2, **kw):
    """전략 판정에 필요한 모든 필드를 갖춘 스냅샷 기본값 (가격 5만 원 → 1틱 10원)."""
    d = {
        "market": market, "last_price": price,
        "short_krw": short_krw, "short_bid_krw": short_krw * bid, "bid_ratio": bid,
        "krw_10s": short_krw / 1.5, "bid_ratio_10s": bid, "ticks_10s": 30,
        "base_krw": 100_000_000.0, "base_ticks": 300,
        "baseline_15s_krw": short_krw / max(surge, 1e-9), "surge_ratio": surge,
        "chg_3m_pct": chg, "low_3m": price * 0.99, "high_10m": price,
        "low_10m": price * 0.98, "high_10m_ex_short": price * 0.999,
        "ticks_10m": 240, "range_10m_pct": 2.0, "box_range_pct": 2.0,
        "max_bid_krw_10s": 1_000_000.0, "avg_tick_krw_3m": 400_000.0,
        "drawdown_from_high_pct": 0.0, "vwap_3m": price,
        "price_15s_ago": price * 0.995, "price_30s_ago": price * 0.99,
        "chg_15s_pct": 0.5, "coverage_sec": 180.0, "coverage_10m_sec": 600.0,
        "ticks_in_window": 400, "last_tick_age_sec": 0.2, "candles": None,
    }
    d.update(kw)
    return d


def fresh(btc=BULL, candles=None):
    state = E.new_league_state()
    persistence._state_cache = state
    persistence.save_state(state, remote=False)
    E._btc_cache["data"] = dict(btc)
    E._btc_cache["ts"] = time.time()
    E.set_candle_cache(FakeCandles(candles) if candles is not None else None)
    return state


def force_position(state, key, market="KRW-T", price=50_000.0):
    st = state["strategies"][key]
    st["position"] = {
        "market": market, "name": market.replace("KRW-", ""), "entry_price": price,
        "highest_price": price, "coin_qty": (st["cash_krw"] * (1 - E.FEE_RATE)) / price,
        "cost_krw": st["cash_krw"], "entry_time": E.fmt(E.kst_now()), "entry_ts_ms": E._now_ms(),
        "entry_type": "TEST", "strategy": key, "signal": "test", "last_price": price,
        "unrealized_pct": 0.0, "ref_price": price,
    }
    st["cash_krw"] = 0.0
    st["status"] = "IN_POSITION"
    return st


OK = 0
FAIL = 0
FAILED = []


def check(label, cond, detail=""):
    global OK, FAIL
    if cond:
        OK += 1
        print(f"  PASS  {label} {detail}")
    else:
        FAIL += 1
        FAILED.append(label)
        print(f"  FAIL  {label} {detail}")


def sig(key, s, state, top=(), btc_snap=None, bear=False):
    ctx = {"state": state, "top_markets": set(top), "btc": BEAR if bear else BULL, "bearish": bear,
           "btc_snap": btc_snap}
    s = dict(s)
    if s.get("candles") is None:
        s = E._attach_candles(s)
    stx = state["strategies"].get(key) or E.new_strategy(key)   # 퇴출 계좌도 정의는 남아 있다
    return E.SIGNAL_FNS[E.STRATEGIES[key]["kind"]](s, stx, ctx)


# ------------------------------------------------------------- [1] 구조
print("[1] 4전략 리그 구조 (v5.4)")
s = fresh()
check("version 5.4", s["version"] == "5.4", s["version"])
check("mode", s["mode"] == "four_strategy_league", s["mode"])
check("4 strategies", len(s["strategies"]) == 4, str(len(s["strategies"])))
check("keys", list(s["strategies"].keys()) == list(E.STRATEGY_KEYS), str(list(s["strategies"])))
check("각 200만 원 시드", all(s["strategies"][k]["cash_krw"] == 2_000_000 for k in E.STRATEGY_KEYS))
check("총 시드 800만 원", s["initial_capital"] == 8_000_000, str(s["initial_capital"]))
check("퇴출 6계좌는 리그에 없음",
      not set(E.RETIRED_V54) & set(E.STRATEGY_KEYS), str(E.RETIRED_V54))
check("퇴출 6계좌 진단 문구 존재", all(E.RETIRED_V54_DIAGNOSIS.get(k) for k in E.RETIRED_V54))
check("생존 4계좌 판단 근거 존재", all(E.V54_KEEP_DIAGNOSIS.get(k) for k in E.STRATEGY_KEYS))
check("퇴출 6계좌는 규칙표(retired)에 남는다",
      all(k in E.RULES_V4["retired"] and E.RULES_V4["retired"][k]["retired_in"] == "5.4"
          for k in E.RETIRED_V54))
check("v4.0·v5.3 퇴출 이력도 보존",
      all(k in E.RULES_V4["retired"] for k in E.RETIRED_KEYS + E.RETIRED_V53))
check("규칙표는 4계좌만", len(E.RULES_V4["strategies"]) == 4)
check("1회 진입 비중 40% 전 계좌", all(
    E.STRATEGIES[k]["params"]["max_position_pct"] == E.MAX_POSITION_PCT == 40.0
    for k in E.STRATEGY_KEYS))
check("1일 거래 상한 3회 · 1일 손실 한도 -1.0%", all(
    E.STRATEGIES[k]["params"]["max_trades_per_day"] == 3
    and E.STRATEGIES[k]["params"]["max_daily_loss_pct"] == 1.0 for k in E.STRATEGY_KEYS))
check("비용 상한: 대형주 계좌 0.15% · 알트 계좌 0.20%",
      E.STRATEGIES["30m"]["params"]["max_cost_pct"] == 0.15
      and E.STRATEGIES["confirmed_surge"]["params"]["max_cost_pct"] == 0.15
      and E.STRATEGIES["bb_squeeze"]["params"]["max_cost_pct"] == 0.20
      and E.STRATEGIES["box_breakout"]["params"]["max_cost_pct"] == 0.20)
check("추격 상한 전 계좌 +0.8%", all(
    (E.STRATEGIES[k]["params"].get("max_chg_pct")
     if E.STRATEGIES[k]["params"].get("max_chg_pct") is not None
     else E.STRATEGIES[k]["params"].get("max_chg_3m_pct")) == 0.8 for k in E.STRATEGY_KEYS))
check("목표 0.6~1.1% · 트레일 발동 < 목표", all(
    0.6 <= E.STRATEGIES[k]["params"]["target_pct"] <= 1.1
    and E.STRATEGIES[k]["params"]["trail_activation_pct"] < E.STRATEGIES[k]["params"]["target_pct"]
    for k in E.STRATEGY_KEYS))
check("보유 상한 10분(30m) · 8분(나머지)",
      [E.STRATEGIES[k]["params"]["max_hold_min"] for k in E.STRATEGY_KEYS] == [10, 8, 8, 8])
check("BTC 필터 예외 없음 (역추세 계좌 퇴출)", E.BTC_FILTER_EXEMPT == () and
      E.RULES_V4["btc_filter"]["exempt_strategies"] == [])
check("fill_model 왕복 0.10%", s["rules"]["fill_model"]["fee_round_trip_pct"] == 0.1)
check("보유 상한·비중·1일 예산이 규칙표에 노출",
      all(k in E.RULES_V4["cost_gates"] for k in ("hold_cap", "position_size", "daily_cap",
                                                  "daily_loss", "chase_cap", "max_cost_pct")))
check("퇴출 계좌는 정의만 남고 리그 계좌가 아니다 (신호 함수 재사용 가능)",
      all(k in E.STRATEGIES and k not in E.STRATEGY_KEYS for k in E.RETIRED_V54))

# ------------------------------------------------------------- [2] 체결 모델
print("[2] 체결 모델 — 업비트 호가단위 · 왕복 실비용 · 0.5틱")
check("tick 90,161,000원", E.tick_size(90_161_000) == 1000)
check("tick 50,000원", E.tick_size(50_000) == 10)
check("tick 1,324원", E.tick_size(1_324) == 5)
check("tick 128원", E.tick_size(128) == 1)
check("tick 93.8원", E.tick_size(93.8) == 0.1)
check("BTC 왕복비용 ≈ 0.101%", abs(E.cost_pct(90_161_000) - 0.101) < 0.005, f"{E.cost_pct(90_161_000):.3f}%")
check("128원 왕복비용 ≈ 0.881%", abs(E.cost_pct(128) - 0.881) < 0.01, f"{E.cost_pct(128):.3f}%")
check("수수료 0.10% 고정분", E.cost_pct(50_000) > 0.1)
check("fill_buy = 관측가+0.5틱", E.fill_buy(50_000) == 50_005.0, str(E.fill_buy(50_000)))
check("fill_sell = 관측가-0.5틱", E.fill_sell(50_000) == 49_995.0, str(E.fill_sell(50_000)))
check("fill_sell 하한", E.fill_sell(0.001) > 0)
check("왕복 호가 = 정확히 1틱", E.fill_buy(50_000) - E.fill_sell(50_000) == E.tick_size(50_000),
      f"{E.fill_buy(50_000) - E.fill_sell(50_000):.4f}원")
check("SPREAD_TICKS = 편도 0.5틱", E.SPREAD_TICKS == 0.5, str(E.SPREAD_TICKS))
check("왕복비용 = 수수료 0.10% + 1틱",
      abs(E.cost_pct(50_000) - (0.10 + E.tick_size(50_000) / 50_000 * 100)) < 1e-9,
      f"{E.cost_pct(50_000):.3f}%")

# ------------------------------------------------------------- [3] 스냅샷 신규 필드
print("[3] ws_stream 스냅샷 신규 필드 (10분 레인지 · 박스 고점 · 대형 매수)")
ws = UpbitTradeStream()
now_ms = int(time.time() * 1000)
rows = deque()
# 10분 전 ~ 20초 전: 100~102 사이 박스, 마지막 15초: 103으로 돌파 + 대형 매수 1건
for i in range(60):
    ts = now_ms - 590_000 + i * 9_000
    rows.append((ts, 100.0 + (i % 5) * 0.4, 1_000_000.0, i % 2 == 0))
rows.append((now_ms - 8_000, 103.0, 6_000_000.0, True))
rows.append((now_ms - 2_000, 103.2, 500_000.0, True))
ws._ticks["KRW-T"] = rows
sp = ws.market_snapshot("KRW-T", now_ms=now_ms)
check("low_10m 계산", sp["low_10m"] is not None and sp["low_10m"] <= 100.01, str(sp.get("low_10m")))
check("range_10m_pct 계산", 2.5 < sp["range_10m_pct"] < 3.5, f"{sp['range_10m_pct']:.2f}%")
check("box 고점 = 직전 15초 제외 최고", sp["high_10m_ex_short"] < 103.0,
      str(sp["high_10m_ex_short"]))
check("box_range_pct 계산", sp["box_range_pct"] is not None, f"{sp['box_range_pct']:.2f}%")
check("ticks_10m 계산", sp["ticks_10m"] >= 60, str(sp["ticks_10m"]))
check("max_bid_krw_10s = 대형 매수", sp["max_bid_krw_10s"] == 6_000_000.0,
      str(sp["max_bid_krw_10s"]))
check("avg_tick_krw_3m 존재", sp["avg_tick_krw_3m"] and sp["avg_tick_krw_3m"] > 0)
check("스테이블코인은 스냅샷 없음", ws.market_snapshot("KRW-USDT", now_ms=now_ms) is None)

# ------------------------------------------------------------- [4] v4 → v5.4 승계
print("[4] v4.0 → v5.4 승계 (보존 · 퇴출 아카이브 · 잔고 무손실)")
old = {
    "version": "4.0", "status": "IN_POSITION", "mode": "ten_strategy_league",
    "initialized_at": "2026-11-14 22:23:53", "initial_capital": 20_000_000,
    "current_equity": 18_674_530, "current_ret_pct": -6.63, "peak_equity": 20_500_000,
    "total_trades": 390, "wins": 160, "losses": 230, "total_realized_pnl": -1_304_527.37,
    "strategies": {},
}
seed_rows = {
    "3m": (23, 25, -52_211.86, 1_948_763, None),
    "10m": (17, 20, 27_515.74, 2_026_502, {"market": "KRW-ERA", "name": "칼데라",
                                           "entry_price": 100.0, "highest_price": 101.0,
                                           "coin_qty": 20_000.0, "cost_krw": 2_000_000,
                                           "entry_time": "2026-11-15 21:31:31",
                                           "entry_ts_ms": 1, "last_price": 100.5}),
    "30m": (7, 13, -93_894.84, 1_906_105, None),
    "panic_bounce": (19, 13, 39_930.08, 2_039_930, None),
    "pullback_reentry": (15, 23, -210_087.45, 1_789_018,
                         {"market": "KRW-SOPH", "name": "소파", "entry_price": 100.0,
                          "highest_price": 100.5, "coin_qty": 17_800.0, "cost_krw": 1_789_018,
                          "entry_time": "2026-11-15 21:37:22", "entry_ts_ms": 2,
                          "last_price": 100.2}),
    "vwap_breakout": (10, 20, -137_895.66, 1_850_095, {"market": "KRW-XLM", "name": "스텔라",
                                                       "entry_price": 50.0, "highest_price": 50.1,
                                                       "coin_qty": 37_000.0, "cost_krw": 1_850_095,
                                                       "entry_time": "2026-11-15 21:18:45",
                                                       "entry_ts_ms": 3, "last_price": 50.0}),
    "bb_squeeze": (10, 14, -29_048.38, 1_969_966,
                   {"market": "KRW-ONDO", "name": "온도", "entry_price": 700.0,
                    "highest_price": 701.0, "coin_qty": 2_814.0, "cost_krw": 1_969_966,
                    "entry_time": "2026-11-15 21:18:49", "entry_ts_ms": 4, "last_price": 700.0}),
    "rsi_oversold": (17, 35, -442_281.52, 1_556_940, None),
    "major_momentum": (15, 22, -285_109.82, 1_708_655, None),
    "streak_ignition": (27, 45, -121_443.64, 1_878_556, None),
}
for key, (w, l, pnl, eq, pos) in seed_rows.items():
    cap = 2_000_000.0
    old["strategies"][key] = {
        "key": key, "label": key, "name": key, "style": "test", "kind": "test",
        "initial_capital": cap, "cash_krw": 0.0 if pos else float(eq),
        "position": dict(pos) if pos else None, "cooldown_until": None,
        "symbol_cooldowns": {}, "total_realized_pnl": pnl, "total_trades": w + l,
        "wins": w, "losses": l, "current_equity": eq,
        "current_ret_pct": round((eq - cap) / cap * 100, 2), "peak_equity": cap,
        "max_drawdown_pct": 5.0, "entry": "v4 entry", "exit": "v4 exit",
        "status": "IN_POSITION" if pos else "WAITING_FOR_SIGNAL",
        "last_event": "v4 event",
        "recent_trades": [
            {"type": "BUY", "strategy": key, "market": "KRW-A", "name": "에이"},
            {"type": "SELL", "strategy": key, "market": "KRW-A", "name": "에이",
             "exit_time": "2026-11-15 20:00:00", "gain_pct": 0.0,
             "pnl_krw": -1900, "exit_kind": "TIME", "hold_min": 20.0},
            {"type": "SELL", "strategy": key, "market": "KRW-B", "name": "비",
             "exit_time": "2026-11-15 20:30:00", "gain_pct": -1.2,
             "pnl_krw": -24000, "exit_kind": "STOP_LOSS", "hold_min": 4.0},
        ],
    }
mig = E.migrate_from_v4(old)
check("승계 version 5.4", mig["version"] == "5.4", mig["version"])
check("살아남은 4계좌만 승계", list(mig["strategies"].keys()) == list(E.STRATEGY_KEYS),
      str(list(mig["strategies"])))
check("승계 잔고 보존 (30m·bb_squeeze)",
      [mig["strategies"][k]["current_equity"] for k in ("30m", "bb_squeeze")] == [1_906_105, 1_969_966],
      str([mig["strategies"][k]["current_equity"] for k in E.STRATEGY_KEYS]))
check("승계 전적 보존 (30m 20전)", mig["strategies"]["30m"]["total_trades"] == 20)
check("승계 실현손익 보존 (30m)", mig["strategies"]["30m"]["total_realized_pnl"] == -93_894.84)
check("승계 매매내역 라벨링",
      mig["strategies"]["30m"]["recent_trades"][-1]["strategy"] == "30m")
check("규칙이 바뀐 승계 포지션은 강제 정리 예약",
      mig["strategies"]["bb_squeeze"]["position"].get("force_exit_reason"))
check("신규 계좌는 200만 원 신규 시드",
      mig["strategies"]["confirmed_surge"]["cash_krw"] == 2_000_000
      and mig["strategies"]["confirmed_surge"]["total_trades"] == 0)
arc = mig.get("v4_archive") or {}
check("v4_archive 생성", isinstance(arc, dict) and arc.get("version") == "4.0")
ret_rows = [r for r in arc.get("strategies", []) if r["decision"] == "retired"]
check("v4 퇴출 3건 아카이브", len(ret_rows) == 3, str([r["key"] for r in ret_rows]))
check("아카이브 성적 (rsi -22.15%)",
      [r["ret_pct"] for r in ret_rows if r["key"] == "rsi_oversold"] == [-22.15],
      str([r["ret_pct"] for r in ret_rows]))
check("아카이브 청산사유 분포", ret_rows[0]["exit_kinds"].get("TIME") == 1,
      str(ret_rows[0]["exit_kinds"]))
check("아카이브 진단 문구", "설계 결함" in (ret_rows[0]["diagnosis"] or ""))
check("퇴출 합계",
      arc["retired_totals"]["count"] == 3
      and arc["retired_totals"]["final_equity"] == 1_556_940 + 1_708_655 + 1_878_556,
      str(arc["retired_totals"]))
check("migrated_from 요약",
      mig["migrated_from"]["retired_keys"] == list(E.RETIRED_KEYS)
      and mig["migrated_from"]["new_keys"] == list(E.NEW_KEYS))
check("아카이브는 라이브 시드에 미포함 (4계좌 800만)", mig["initial_capital"] == 8_000_000,
      str(mig["initial_capital"]))

# ------------------------------------------------------------- [5] 게이트
print("[5] 진입 게이트 — 변동성 · 비용 · 1일 상한")


def S(key):
    """활성 계좌 또는 퇴출 전략(정의만 남음)의 계좌 상태."""
    return mig["strategies"].get(key) or E.new_strategy(key)


st = mig["strategies"]
ok, why = E._market_gates(snap(range_10m_pct=0.3), S("pullback_reentry"))
check("대형주 레인지 0.3% → 차단", not ok and "변동성" in why, why)
ok, why = E._market_gates(snap(range_10m_pct=1.5), S("pullback_reentry"))
check("알트 레인지 1.5% → 통과", ok, why)
ok, why = E._market_gates(snap(price=128.0, range_10m_pct=1.5), S("pullback_reentry"))
check("128원 종목(왕복 0.88%) → 비용 게이트 차단", not ok and "실비용" in why, why)
ok, why = E._market_gates(snap(price=2_000.0, range_10m_pct=1.5), S("pullback_reentry"))
check("2,000원 종목(왕복 0.35%) → 비용 상한 0.25% 차단", not ok and "실비용" in why, why)
ok, why = E._market_gates(snap(price=50_000.0, range_10m_pct=1.5), S("pullback_reentry"))
check("5만 원 종목(1틱 0.02%) → 비용 통과", ok, why)
ok, why = E._market_gates(snap(range_10m_pct=0.5), S("tape_sweep"))
check("tape_sweep 하한 0.6% 차단", not ok)
check("30m 은 변동성 게이트 없음 (대형주 전략)", "min_range_10m_pct" not in st["30m"]["params"])
check("30m·confirmed 는 대형주라 변동성 게이트 없음",
      "min_range_10m_pct" not in st["30m"]["params"]
      and "min_range_10m_pct" not in st["confirmed_surge"]["params"])
check("퇴출 계좌 정의에도 비용 게이트 이력이 남아 있다",
      S("3m")["params"].get("cost_mult") == 5 and S("10m")["params"].get("cost_mult") == 5)
st["pullback_reentry"] = S("pullback_reentry")
st["pullback_reentry"]["rules_effective_from"] = None
st["pullback_reentry"]["recent_trades"] = [
    {"type": "SELL", "exit_time": E.fmt(E.kst_now()), "exit_kind": "TIME"}] * 12
check("1일 상한 도달 감지", E._trades_today(st["pullback_reentry"]) == 12,
      str(E._trades_today(st["pullback_reentry"])))
st["pullback_reentry"]["recent_trades"] = [
    {"type": "SELL", "exit_time": "2026-11-14 10:00:00", "exit_kind": "TIME"}]
check("어제 거래는 상한에 미포함", E._trades_today(st["pullback_reentry"]) == 0)
today = E.fmt(E.kst_now())[:10]
st["pullback_reentry"]["rules_effective_from"] = f"{today} 23:00:00"
st["pullback_reentry"]["recent_trades"] = [
    {"type": "SELL", "exit_time": f"{today} 22:00:00", "exit_kind": "TIME"}] * 12
check("규칙 적용 이전 거래는 예산에 미포함", E._trades_today(st["pullback_reentry"]) == 0)
st["pullback_reentry"]["recent_trades"] = [
    {"type": "SELL", "exit_time": f"{today} 23:30:00", "exit_kind": "TIME"}] * 3
check("규칙 적용 이후 거래만 카운트", E._trades_today(st["pullback_reentry"]) == 3)
check("승계 계좌는 규칙 적용 시점 기록",
      mig["strategies"]["bb_squeeze"].get("rules_effective_from") is not None)
check("활성 계좌 1일 상한은 3회 (v5.4)",
      all(st[k]["params"].get("max_trades_per_day") == 3 for k in E.STRATEGY_KEYS))

# ------------------------------------------------------------- [6] 신호
print("[6] 전략 신호 (양성 + 경계 음성) — 퇴출 계좌도 정의 검증")
s2 = fresh()
btc_flat = snap("KRW-BTC", price=90_000_000.0, chg=0.1, range_10m_pct=0.25)

ok, why, _ = sig("3m", snap(market="KRW-A", short_krw=9_000_000, surge=5.0, bid=0.85,
                            chg=1.0), s2)
check("3m 급등 포착 (800만↑ · BID 78%↑)", ok, why)
ok, why, _ = sig("3m", snap(market="KRW-A", short_krw=5_000_000, surge=5.0, bid=0.85,
                            chg=1.0), s2)
check("3m 500만은 문턱 미달", not ok and "15초 거래대금" in why, why)
ok, why, _ = sig("10m", snap(market="KRW-A", short_krw=5_000_000, surge=5.0), s2)
check("10m 문턱 미달", not ok and "15초 거래대금" in why, why)

ok, why, _ = sig("panic_bounce", snap(market="KRW-B", chg=-4.5, bid=0.8,
                                      price_15s_ago=50_000.0 * 0.99), s2)
check("panic_bounce -4.5% 투매 반등", ok, why)
ok, why, _ = sig("panic_bounce", snap(market="KRW-B", chg=-3.0, bid=0.8,
                                      price_15s_ago=50_000.0 * 0.99), s2)
check("panic_bounce 얕은 -3.0%는 차단 (v5.3)", not ok and "급락 아님" in why, why)
ok, why, _ = sig("panic_bounce", snap(market="KRW-B", chg=-1.0), s2)
check("panic_bounce 급락 아님", not ok)

ok, why, _ = sig("30m", snap(market="KRW-BTC", price=90_000_000.0, chg=0.1,
                             drawdown_from_high_pct=-0.6, range_10m_pct=0.3), s2,
                 top=("KRW-BTC", "KRW-ETH"))
check("30m 대형주 레인지 눌림", ok, why)
ok, why, _ = sig("30m", snap(market="KRW-ALT", drawdown_from_high_pct=-0.6), s2,
                 top=("KRW-BTC", "KRW-ETH"))
check("30m TOP10 아님", not ok and "TOP10" in why, why)
ok, why, _ = sig("30m", snap(market="KRW-BTC", price=90_000_000.0,
                             drawdown_from_high_pct=-2.0), s2, top=("KRW-BTC",))
check("30m 하락 과다(칼날) 차단", not ok, why)

ok, why, _ = sig("pullback_reentry", snap(market="KRW-A", chg=1.0, range_10m_pct=1.5,
                                          drawdown_from_high_pct=-1.4), s2)
check("눌림 재진입 조건 충족", ok, why)
ok, why, _ = sig("pullback_reentry", snap(market="KRW-A", chg=0.2, range_10m_pct=1.5,
                                          drawdown_from_high_pct=-1.4), s2)
check("눌림 재진입 상승 없음 차단", not ok and "3분 상승" in why, why)
ok, why, _ = sig("pullback_reentry", snap(market="KRW-A", chg=1.0, range_10m_pct=1.5,
                                          drawdown_from_high_pct=-0.3), s2)
check("눌림 부족 차단", not ok, why)

ok, why, _ = sig("vwap_breakout", snap(market="KRW-A", price=50_300.0, vwap_3m=50_000.0,
                                       range_10m_pct=1.5, surge=3.5,
                                       price_30s_ago=49_900.0), s2)
check("VWAP 돌파 조건 충족", ok, why)
ok, why, _ = sig("vwap_breakout", snap(market="KRW-A", price=50_300.0, range_10m_pct=1.5,
                                       surge=3.5, price_30s_ago=50_400.0, vwap_3m=50_000.0), s2)
check("VWAP 상단 이력 없음 차단", not ok, why)

candle_ok = {"age_sec": 20, "bb_upper": 50_500.0, "bb_mid": 49_900.0, "bb_lower": 49_300.0,
             "last_close": 50_100.0, "bw_rank": 0.1, "bandwidth_pct": 1.1, "vol_ratio": 2.5}
ok, why, _ = sig("bb_squeeze", snap(market="KRW-A", price=50_600.0, range_10m_pct=1.5,
                                    chg=0.6, candles=candle_ok), s2)
check("BB 수축 + 중심선 위 돌파", ok, why)
ok, why, _ = sig("bb_squeeze", snap(market="KRW-A", price=50_600.0, range_10m_pct=1.5,
                                    chg=0.6, candles=dict(candle_ok, last_close=49_000.0)), s2)
check("BB 중심선 아래(하락 국면) 차단", not ok and "중심선" in why, why)
ok, why, _ = sig("bb_squeeze", snap(market="KRW-A", price=50_600.0, range_10m_pct=1.5,
                                    chg=0.6, candles=dict(candle_ok, age_sec=200)), s2)
check("BB 캔들 지연 차단", not ok)

ok, why, _ = sig("box_breakout", snap(market="KRW-A", price=50_500.0, box_range_pct=0.9,
                                      high_10m_ex_short=50_300.0, low_10m=49_850.0,
                                      range_10m_pct=1.4, surge=3.5, bid=0.7,
                                      chg=0.5, chg_15s_pct=0.4), s2)
check("박스 돌파 조건 충족", ok, why)
ok, why, _ = sig("box_breakout", snap(market="KRW-A", price=50_500.0, box_range_pct=2.4,
                                      high_10m_ex_short=50_300.0, low_10m=49_100.0,
                                      range_10m_pct=2.5, surge=3.5, chg=0.5), s2)
check("박스 수축 아님 차단", not ok and "박스 폭" in why, why)
ok, why, _ = sig("box_breakout", snap(market="KRW-A", price=51_500.0, box_range_pct=0.9,
                                      high_10m_ex_short=50_300.0, low_10m=49_850.0,
                                      range_10m_pct=1.4, surge=3.5, chg=0.5,
                                      chg_15s_pct=1.8), s2)
check("박스 상단 급등 추격 차단", not ok and "추격" in why, why)

ok, why, _ = sig("confirmed_surge", snap(market="KRW-A", short_krw=20_000_000, surge=6.0,
                                         bid=0.9, chg=0.5), s2)
check("확인 급등 이중 확인 진입 (3분 +0.5%)", ok, why)
ok, why, _ = sig("confirmed_surge", snap(market="KRW-A", short_krw=20_000_000, surge=6.0,
                                         bid=0.9, chg=0.9), s2)
check("확인 급등 3분 +0.9%는 추격 상한(+0.8%) 차단 (v5.4)", not ok and "뒷북" in why, why)
ok, why, _ = sig("confirmed_surge", snap(market="KRW-A", short_krw=12_000_000, surge=6.0,
                                         bid=0.9, chg=0.5), s2)
check("확인 급등 1,200만은 문턱 미달", not ok and "15초 거래대금" in why, why)
ok, why, _ = sig("confirmed_surge", snap(market="KRW-A", short_krw=20_000_000, surge=6.0,
                                         bid=0.80, chg=0.5), s2)
check("확인 급등 BID 80% 차단", not ok and "매수비율" in why, why)
ok, why, _ = sig("confirmed_surge", snap(market="KRW-A", short_krw=20_000_000, surge=6.0,
                                         bid=0.9, chg=1.9), s2)
check("확인 급등 3분 +1.9%는 추격 금지", not ok and "뒷북" in why, why)

ok, why, _ = sig("tape_sweep", snap(market="KRW-A", range_10m_pct=1.2,
                                    max_bid_krw_10s=9_000_000.0, avg_tick_krw_3m=1_000_000.0,
                                    ticks_10s=12, chg_15s_pct=0.3), s2)
check("대형 매수 체결 스파이크", ok, why)
ok, why, _ = sig("tape_sweep", snap(market="KRW-A", range_10m_pct=1.2,
                                    max_bid_krw_10s=9_000_000.0, avg_tick_krw_3m=3_000_000.0,
                                    ticks_10s=12, chg_15s_pct=0.3), s2)
check("평균 대비 2배는 미달", not ok and "배수" in why, why)
ok, why, _ = sig("tape_sweep", snap(market="KRW-A", range_10m_pct=1.2,
                                    max_bid_krw_10s=9_000_000.0, avg_tick_krw_3m=1_000_000.0,
                                    ticks_10s=12, chg_15s_pct=0.0), s2)
check("체결 후 상승 미확인 차단", not ok, why)

# ------------------------------------------------------------- [7] 청산
print("[7] 청산 — 목표/손절/트레일링/시간초과 + 스프레드")
s3 = fresh()
fs = FakeStream()


def exit_case(key, price_now, minutes=1.0, entry=50_000.0, high=None):
    s3["strategies"].setdefault(key, E.new_strategy(key))   # 퇴출 계좌 정의도 검증
    stx = s3["strategies"][key]
    force_position(s3, key, market="KRW-T", price=entry)
    if high:
        stx["position"]["highest_price"] = high
    stx["position"]["entry_ts_ms"] = E._now_ms() - int(minutes * 60_000)
    fs.price["KRW-T"] = price_now
    fs.snaps["KRW-T"] = snap(market="KRW-T", price=price_now)
    return E._check_exit(stx, fs, E.kst_now())


hit = exit_case("pullback_reentry", 51_200.0)
check("목표 익절 트리거", hit and hit[2] == "TARGET", str(hit))
pnl, gain = E._close_position(s3["strategies"]["pullback_reentry"], hit[0], hit[1],
                              E.kst_now(), hit[2])
check("목표 체결가 = 목표가 -0.5틱 (스프레드 반영)",
      abs(gain - 1.69) < 0.02, f"{gain:.2f}%")
check("목표 익절 손익 > 0", pnl > 25_000, f"{pnl:,.0f}원")

hit = exit_case("pullback_reentry", 49_200.0)
check("손절 트리거", hit and hit[2] == "STOP_LOSS", str(hit))
pnl, gain = E._close_position(s3["strategies"]["pullback_reentry"], hit[0], hit[1],
                              E.kst_now(), hit[2])
check("손절 손실 ≈ -1.6% (관통 체결 + 스프레드)", -1.7 < gain < -1.2, f"{gain:.2f}%")
check("손절 후 쿨다운 설정", s3["strategies"]["pullback_reentry"]["cooldown_until"] is not None)

hit = exit_case("bb_squeeze", 50_500.0, high=50_800.0)
check("트레일링 트리거", hit and hit[2] == "TRAILING", str(hit))

hit = exit_case("tape_sweep", 50_050.0, minutes=9.0)
check("시간초과 트리거", hit and hit[2] == "TIME", str(hit))

hit = exit_case("3m", 49_750.0, minutes=13.0)
check("3m 12분 시간초과 (-0.5%는 정체 밖)", hit and hit[2] == "TIME", str(hit))

hit = exit_case("3m", 50_100.0, minutes=1.0)
check("보유 유지 (조건 미충족)", hit is None, str(hit))

# ------------------------------------------------------------- [8] 강제 정리
print("[8] 재설계 승계 포지션 강제 정리")
s4 = E.migrate_from_v4(old)
persistence._state_cache = s4
fs2 = FakeStream()
fs2.price["KRW-ONDO"] = 705.0
fs2.snaps["KRW-ONDO"] = snap(market="KRW-ONDO", price=705.0)
E.set_candle_cache(None)
E._btc_cache["data"] = dict(BULL)
E._btc_cache["ts"] = time.time()
E.run_sniper_tick(fs2)
bb = s4["strategies"]["bb_squeeze"]
check("재설계 포지션 정리됨", bb["position"] is None and bb["total_trades"] == 25,
      f"trades={bb['total_trades']}")
check("정리 청산 사유 기록", bb["recent_trades"][-1]["exit_kind"] == "RESET_EXIT",
      bb["recent_trades"][-1]["exit_kind"])
check("퇴출 계좌(10m)는 v5.4 리그로 승계되지 않는다", "10m" not in s4["strategies"],
      str(list(s4["strategies"])))

# ------------------------------------------------------------- [9] BTC 필터
print("[9] BTC 필터 (4전략 전부 차단 · 역추세 예외 없음)")
s5 = fresh(btc=BEAR)
persistence._state_cache = s5
fs3 = FakeStream()
fs3.snaps["KRW-ALT"] = snap(market="KRW-ALT", chg=-5.5, bid=0.9, range_10m_pct=2.0)
fs3.price["KRW-ALT"] = 50_000.0
E.set_candle_cache(None)
E._btc_cache["data"] = dict(BEAR)
E._btc_cache["ts"] = time.time()
E.run_sniper_tick(fs3)
blocked = [k for k in E.STRATEGY_KEYS
           if s5["strategies"][k]["status"] == "BTC_FILTER_BLOCKED"]
check("4전략 전부 차단", len(blocked) == 4, f"{len(blocked)}개: {blocked}")
check("BTC 하락장에서 신규 포지션 0", all(s5["strategies"][k]["position"] is None
                                          for k in E.STRATEGY_KEYS))
check("BTC 필터 예외 목록이 비었다", E.BTC_FILTER_EXEMPT == ())

# 퇴출한 panic_bounce의 약세장 강화 규칙은 정의에 남아 있다 (기록·재현용)
pb_state = E.new_strategy("panic_bounce")
ok, why, _ = E._sig_panic_bounce(
    snap(market="KRW-ALT", chg=-4.2, bid=0.95, price_15s_ago=50_000.0 * 0.99), pb_state,
    {"state": {"strategies": {}}, "top_markets": set(), "btc": BEAR, "bearish": True})
check("약세장 -4.2%는 정의상 차단 (-5.0% 요구)", not ok and "약세장" in why, why)
ok, why, _ = E._sig_panic_bounce(
    snap(market="KRW-ALT", chg=-5.5, bid=0.95, price_15s_ago=50_000.0 * 0.99), pb_state,
    {"state": {"strategies": {}}, "top_markets": set(), "btc": BEAR, "bearish": True})
check("약세장 -5.5% · BID 95%는 정의상 통과 (퇴출 전 규칙)", ok, why)

# ------------------------------------------------------------- [10] 집계
print("[10] 리더보드 · 집계")
agg = E._aggregate(s4, None)
board = agg["leaderboard"]
check("4행", len(board) == 4, str(len(board)))
check("정렬", [r["ret_pct"] for r in board] == sorted([r["ret_pct"] for r in board], reverse=True))
check("1위 = 최고 수익률", board[0]["ret_pct"] == max(r["ret_pct"] for r in board),
      f"{board[0]['key']} {board[0]['ret_pct']}%")
check("role 노출", all(r.get("role") in ("kept", "rebuilt", "new") for r in board),
      str(sorted({r.get("role") for r in board})))
check("합산 자산", agg["current_equity"] > 0 and agg["initial_capital"] == 8_000_000)
check("퇴출 계좌는 합산 제외",
      agg["total_trades"] == sum(s4["strategies"][k]["total_trades"] for k in E.STRATEGY_KEYS))
check("전략 수 표기", agg["mode"] == "four_strategy_league" and
      len(agg["strategy_order"]) == 4)

# ------------------------------------------------------------- [11] 스테이블코인
print("[11] 스테이블코인 전역 제외")
s6 = fresh()
persistence._state_cache = s6
fs4 = FakeStream()
fs4.snaps["KRW-USDT"] = snap(market="KRW-USDT", price=1_380.0, range_10m_pct=0.05)
fs4.price["KRW-USDT"] = 1_380.0
E._btc_cache["data"] = dict(BULL)
E._btc_cache["ts"] = time.time()
E.run_sniper_tick(fs4)
check("스테이블코인 진입 없음",
      all(s6["strategies"][k]["position"] is None for k in E.STRATEGY_KEYS))
check("market_filter 유지", E.is_excluded_market("KRW-USDC") and E.is_excluded_market("KRW-DAI"))
check("제외 목록이 rules에 노출", "KRW-USDT" in agg["rules"]["market_filter"]["excluded_markets"])

# ------------------------------------------------------------- [12] Gist 보호
print("[12] Gist 폴백 상태 보호")
E._ensure_guard["ts"] = 0.0
E.gist_enabled = lambda: True
E.last_load_source = lambda: "local"
res = E.run_sniper_tick(FakeStream())
check("STATE_SYNC_WAIT", res["status"] in ("STATE_SYNC_WAIT", "MIGRATION_WAIT"), res["status"])
E.gist_enabled = lambda: False
E.last_load_source = lambda: "local"

# ------------------------------------------------------------- [13] 통합 사이클
print("[13] 통합 사이클 회계 (40% 비중 · 목표 청산)")
s7 = fresh()
persistence._state_cache = s7
fs5 = FakeStream()
fs5.snaps["KRW-BIG"] = snap(market="KRW-BIG", price=50_000.0, short_krw=20_000_000.0,
                            surge=6.0, bid=0.85, chg=0.5, range_10m_pct=2.0)
fs5.price["KRW-BIG"] = 50_000.0
E.set_candle_cache(None)
E._btc_cache["data"] = dict(BULL)
E._btc_cache["ts"] = time.time()
r1 = E.run_sniper_tick(fs5)
cs = s7["strategies"]["confirmed_surge"]
check("확인 급등 진입", cs["position"] is not None,
      str(cs["position"] and cs["position"]["market"]))
entry = cs["position"]["entry_price"] if cs["position"] else 0
check("매수 체결가 = 50,005 (관측가+0.5틱)", entry == 50_005.0, str(entry))
check("투입은 계좌의 40% (800,000원)", abs(cs["position"]["cost_krw"] - 800_000.0) < 1.0,
      str(cs["position"] and cs["position"]["cost_krw"]))
check("나머지 60%는 현금 대기", abs(cs["cash_krw"] - 1_200_000.0) < 1.0, f"{cs['cash_krw']:,.0f}")
check("포지션에 비중·비용 기록",
      cs["position"]["position_pct"] == 40.0 and cs["position"]["cost_pct"] > 0.1,
      str(cs["position"] and (cs["position"]["position_pct"], cs["position"]["cost_pct"])))
fs5.price["KRW-BIG"] = 51_500.0
fs5.snaps["KRW-BIG"] = snap(market="KRW-BIG", price=51_500.0, range_10m_pct=2.0)
r2 = E.run_sniper_tick(fs5)
cs = s7["strategies"]["confirmed_surge"]
check("목표 청산", cs["position"] is None and cs["recent_trades"][-1]["type"] == "SELL",
      cs["recent_trades"][-1].get("exit_kind"))
check("목표 +1.0% → 스프레드 반영 0.98%", abs(cs["recent_trades"][-1]["gain_pct"] - 0.98) < 0.03,
      str(cs["recent_trades"][-1]["gain_pct"]))
check("승 기록", cs["wins"] == 1 and cs["losses"] == 0)
check("현금 복원 (40%만 투입했으므로 이익도 40% 기준)",
      2_005_000 < cs["cash_krw"] < 2_015_000, f"{cs['cash_krw']:,.0f}원")
check("청산 후 자산 = 현금 (포지션 없음)",
      cs["position"] is None and abs(cs["cash_krw"] - (2_000_000 + cs["total_realized_pnl"])) < 1.0,
      f"{cs['cash_krw']:,.0f} vs {2_000_000 + cs['total_realized_pnl']:,.0f}")

# ------------------------------------------------------------- [14] v5.4 규칙
print("[14] v5.4 규칙 — 비용·추격 상한 · 보유 단축 · 1일 예산 · 40% 비중")

# (1) 정체 청산(STAGNATION)은 여전히 없다
check("STAGNATION 파라미터 전면 제거",
      all("stagnation_min" not in E.STRATEGIES[k]["params"]
          and "stagnation_band_pct" not in E.STRATEGIES[k]["params"] for k in E.STRATEGY_KEYS))
check("rules 에 정체 청산 항목 없음 (보유 상한으로 대체)",
      "stagnation_exit" not in E.RULES_V4["cost_gates"]
      and "hold_cap" in E.RULES_V4["cost_gates"])

s8 = fresh()
fs6 = FakeStream()


def hold_case(key, gain_pct, minutes, entry=50_000.0):
    stx = s8["strategies"][key]
    stx["cash_krw"] = 2_000_000.0
    stx["cooldown_until"] = None
    force_position(s8, key, market="KRW-T", price=entry)
    stx["position"]["entry_ts_ms"] = E._now_ms() - int(minutes * 60_000)
    fs6.price["KRW-T"] = entry * (1 + gain_pct / 100.0)
    fs6.snaps["KRW-T"] = snap(market="KRW-T", price=fs6.price["KRW-T"])
    return E._check_exit(stx, fs6, E.kst_now())


hit = hold_case("30m", 0.10, 9.0)
check("30m 9분 → 아직 보유 (상한 10분)", hit is None, str(hit))
hit = hold_case("30m", 0.10, 10.5)
check("30m 10분 초과 → 시간초과", hit and hit[2] == "TIME", str(hit))
hit = hold_case("bb_squeeze", 0.10, 8.5)
check("bb_squeeze 8분 초과 → 시간초과 (v5.3 12분 → 8분)", hit and hit[2] == "TIME", str(hit))
hit = hold_case("box_breakout", 0.10, 7.5)
check("box_breakout 7.5분 → 아직 보유 (상한 8분)", hit is None, str(hit))
hit = hold_case("confirmed_surge", 0.10, 8.5)
check("confirmed_surge 8분 초과 → 시간초과 (v5.3 10분 → 8분)", hit and hit[2] == "TIME", str(hit))

# (2) 목표·트레일링·손절 밴드 (v5.4)
BANDS = {"30m": (0.60, 0.40, 0.18, -0.45), "bb_squeeze": (1.10, 0.65, 0.25, -0.90),
         "box_breakout": (1.00, 0.60, 0.22, -0.90), "confirmed_surge": (1.00, 0.60, 0.20, -0.80)}
for k, (tgt, act, drop, stop) in BANDS.items():
    p = E.STRATEGIES[k]["params"]
    check(f"{k} 목표 {tgt} · 트레일 {act}/{drop} · 손절 {stop}",
          p["target_pct"] == tgt and p["trail_activation_pct"] == act
          and p["trail_drop_pct"] == drop and p["stop_pct"] == stop,
          str({kk: p[kk] for kk in ("target_pct", "trail_activation_pct", "trail_drop_pct",
                                    "stop_pct")}))
    check(f"{k} 트레일 발동 < 목표 (수익 확정 구조)", p["trail_activation_pct"] < p["target_pct"])

# (3) 비용 상한 — 대형주 계좌 0.15% / 알트 계좌 0.20%
ok, why = E._market_gates(snap(price=5_000.0, range_10m_pct=1.5, chg=0.20), S("30m"))
check("30m 5,000원(왕복 0.20%) → 비용 상한 0.15% 차단", not ok and "실비용" in why, why)
ok, why = E._market_gates(snap(price=25_000.0, range_10m_pct=1.5, chg=0.20), S("30m"))
check("30m 25,000원(왕복 0.14%) → 통과", ok, why)
ok, why = E._market_gates(snap(price=4_000.0, range_10m_pct=1.5, chg=0.20), S("bb_squeeze"))
check("bb_squeeze 4,000원(왕복 0.225%) → 상한 0.20% 차단", not ok and "실비용" in why, why)
ok, why = E._market_gates(snap(price=10_000.0, range_10m_pct=1.5, chg=0.20), S("bb_squeeze"))
check("bb_squeeze 10,000원(왕복 0.15%) → 통과", ok, why)
ok, why = E._market_gates(snap(price=2_000.0, range_10m_pct=1.5, chg=0.20), S("box_breakout"))
check("box_breakout 2,000원(왕복 0.35%) → 차단", not ok and "실비용" in why, why)

# (4) 추격 상한 +0.8%
ok, why = E._market_gates(snap(range_10m_pct=1.5, chg=0.9), S("bb_squeeze"))
check("3분 +0.9% → 추격 상한(+0.8%) 차단", not ok and "뒷북" in why, why)
ok, why = E._market_gates(snap(range_10m_pct=1.5, chg=0.7), S("bb_squeeze"))
check("3분 +0.7% → 통과", ok, why)
ok, why, _ = sig("confirmed_surge", snap(market="KRW-A", short_krw=20_000_000, surge=6.0,
                                         bid=0.9, chg=0.85), fresh())
check("confirmed_surge 3분 +0.85% → 차단", not ok and "뒷북" in why, why)

# (5) 1일 거래 상한 3회 · 1일 손실 한도 -1.0% — 틱 루프에서 실제로 멈추는지
s9 = fresh()
persistence._state_cache = s9
fs7 = FakeStream()
fs7.snaps["KRW-BIG"] = snap(market="KRW-BIG", price=50_000.0, short_krw=20_000_000.0,
                            surge=6.0, bid=0.85, chg=0.5, range_10m_pct=2.0)
fs7.price["KRW-BIG"] = 50_000.0
E.set_candle_cache(None)
E._btc_cache["data"] = dict(BULL)
E._btc_cache["ts"] = time.time()
today = E.fmt(E.kst_now())[:10]
st9 = s9["strategies"]["confirmed_surge"]
st9["rules_effective_from"] = f"{today} 00:00:00"
st9["recent_trades"] = [{"type": "SELL", "strategy": "confirmed_surge", "market": "KRW-X",
                         "exit_time": f"{today} 01:0{i}:00", "exit_kind": "TIME",
                         "gain_pct": -0.3, "pnl_krw": -3000} for i in range(3)]
E.run_sniper_tick(fs7)
check("1일 3회 소진 → DAILY_CAP", st9["status"] == "DAILY_CAP" and st9["position"] is None,
      str(st9["status"]))

s10 = fresh()
persistence._state_cache = s10
st10 = s10["strategies"]["confirmed_surge"]
st10["rules_effective_from"] = f"{today} 00:00:00"
st10["day_start_date"] = today
st10["day_start_equity"] = 2_000_000.0
st10["cash_krw"] = 1_970_000.0          # -1.5% (한도 -1.0%)
E.run_sniper_tick(fs7)
check("1일 -1.5% → DAILY_LOSS_STOP", st10["status"] == "DAILY_LOSS_STOP" and st10["position"] is None,
      str(st10["status"]))

s11 = fresh()
persistence._state_cache = s11
st11 = s11["strategies"]["confirmed_surge"]
st11["rules_effective_from"] = f"{today} 00:00:00"
st11["day_start_date"] = today
st11["day_start_equity"] = 2_000_000.0
st11["cash_krw"] = 1_990_000.0          # -0.5% (한도 미달)
E.run_sniper_tick(fs7)
check("1일 -0.5%는 정지 아님 (한도 -1.0%)", st11["status"] != "DAILY_LOSS_STOP",
      str(st11["status"]))

# (6) 보유 상한 · 비중이 계좌 상태에 반영된다
check("승계 계좌 파라미터도 코드 정의를 따른다",
      s11["strategies"]["box_breakout"]["params"]["max_hold_min"] == 8
      and s11["strategies"]["box_breakout"]["params"]["max_position_pct"] == 40.0)

# ------------------------------------------------------------- [15] v5.3 → v5.4
print("[15] v5.3 → v5.4 무손실 승계 (하위 6계좌 퇴출 · 아카이브 보존)")

# 12-15 10:41 라이브 Gist state.json 실제 잔고·전적
V53_BAL = {"30m": 1_361_697, "bb_squeeze": 1_220_042, "box_breakout": 1_364_605,
           "confirmed_surge": 1_347_181, "3m": 852_174, "10m": 745_301,
           "panic_bounce": 571_295, "pullback_reentry": 1_047_527,
           "vwap_breakout": 1_084_687, "tape_sweep": 1_302_115}
V53_TR = {"30m": 187, "bb_squeeze": 162, "box_breakout": 147, "confirmed_surge": 121,
          "3m": 271, "10m": 379, "panic_bounce": 288, "pullback_reentry": 196,
          "vwap_breakout": 194, "tape_sweep": 152}
LIVE_TOTAL = sum(V53_BAL.values())
check("표본 잔고 합 = 라이브 10,896,624원", LIVE_TOTAL == 10_896_624, str(LIVE_TOTAL))

v53 = {"version": "5.3", "mode": "ten_strategy_league",
       "initialized_at": "2026-11-15 22:08:48",
       "initial_capital": 20_000_000, "current_equity": LIVE_TOTAL, "current_ret_pct": -45.52,
       "peak_equity": 20_000_000, "max_drawdown_pct": 45.52,
       "total_trades": sum(V53_TR.values()),
       "wins": 798, "losses": 1299, "total_realized_pnl": -9_103_375.83,
       "v4_archive": {"version": "4.0", "retired_totals": {"count": 3, "final_equity": 5_219_340,
                                                          "initial_capital": 6_000_000,
                                                          "ret_pct": -13.01}},
       "migrated_from": {"version": "4.0", "at": "2026-11-15 22:08:48", "carried_trades": 230},
       "v5_fix": {"from_version": "5.0", "to_version": "5.1", "at": "2026-11-16 20:21:00"},
       "v5_2_fix": {"from_version": "5.1", "to_version": "5.2", "at": "2026-11-17 06:50:00"},
       "v5_3_fix": {"from_version": "5.2", "to_version": "5.3", "at": "2026-12-01 09:55:55",
                    "retired_keys": ["alt_rs"], "inherited_keys": ["confirmed_surge"],
                    "carried_trades": 1245, "carried_equity": 13_374_096},
       "strategy_order": list(V53_BAL.keys()), "strategies": {}}
for k, bal in V53_BAL.items():
    v53["strategies"][k] = {
        "key": k, "label": E.STRATEGIES[k]["label"], "name": E.STRATEGIES[k]["name"],
        "kind": E.STRATEGIES[k]["kind"], "initial_capital": 2_000_000.0, "cash_krw": float(bal),
        "position": None, "cooldown_until": None, "symbol_cooldowns": {},
        "total_realized_pnl": float(bal - 2_000_000), "total_trades": V53_TR[k],
        "wins": 0, "losses": V53_TR[k], "current_equity": float(bal),
        "peak_equity": 2_000_000.0, "max_drawdown_pct": 50.0,
        "params": {k2: v2 for k2, v2 in E.STRATEGIES[k]["params"].items()},
        "entry": "v5.3 entry", "exit": "v5.3 exit",
        "rules_effective_from": "2026-12-01 09:55:55", "status": "BTC_FILTER_BLOCKED",
        "recent_trades": [{"type": "SELL", "strategy": k, "market": "KRW-X",
                           "exit_time": "2026-12-14 22:00:00", "exit_kind": "TIME",
                           "gain_pct": -0.3, "pnl_krw": -3000}],
    }
# v5.3 코드 정의와 다른 파라미터로 되돌려 '규칙이 바뀐 계좌'를 만든다
v53["strategies"]["30m"]["params"]["target_pct"] = 0.75
v53["strategies"]["bb_squeeze"]["params"]["max_hold_min"] = 12

m54 = E.migrate_from_v5(v53)
check("v5.4 버전 기록", m54["version"] == "5.4", m54["version"])
check("4계좌만 남는다", list(m54["strategies"].keys()) == list(E.STRATEGY_KEYS)
      and m54["strategy_order"] == list(E.STRATEGY_KEYS))
check("4계좌 잔고 무손실",
      [m54["strategies"][k]["cash_krw"] for k in E.STRATEGY_KEYS]
      == [float(V53_BAL[k]) for k in E.STRATEGY_KEYS],
      str([m54["strategies"][k]["cash_krw"] for k in E.STRATEGY_KEYS]))
check("4계좌 전적 무손실",
      [m54["strategies"][k]["total_trades"] for k in E.STRATEGY_KEYS]
      == [V53_TR[k] for k in E.STRATEGY_KEYS])
check("4계좌 실현손익 무손실",
      [round(m54["strategies"][k]["total_realized_pnl"]) for k in E.STRATEGY_KEYS]
      == [V53_BAL[k] - 2_000_000 for k in E.STRATEGY_KEYS])
check("퇴출 6계좌는 리그에 없다", not set(E.RETIRED_V54) & set(m54["strategies"]))

arc5 = m54.get("v5_3_archive") or {}
ret5 = [r for r in (arc5.get("strategies") or []) if r["decision"] == "retired"]
check("v5_3_archive 생성 (10계좌 성적표)", len(arc5.get("strategies") or []) == 10,
      str(len(arc5.get("strategies") or [])))
check("퇴출 6계좌 보존", sorted(r["key"] for r in ret5) == sorted(E.RETIRED_V54),
      str(sorted(r["key"] for r in ret5)))
check("퇴출 6계좌 잔고 보존 (5,603,099원)",
      arc5["retired_totals"]["final_equity"] == 5_603_099, str(arc5["retired_totals"]))
check("퇴출 6계좌 손익 표기 (-53.31%)",
      arc5["retired_totals"]["ret_pct"] == round((5_603_099 - 12_000_000) / 12_000_000 * 100, 2),
      str(arc5["retired_totals"]["ret_pct"]))
check("퇴출 계좌 성적표에 진단 문구",
      all(r.get("diagnosis") for r in ret5))
check("유지 4계좌는 kept 로 성적표에 남는다",
      sorted(r["key"] for r in arc5["strategies"] if r["decision"] == "kept")
      == sorted(E.STRATEGY_KEYS))
check("아카이브 리그 성적 보존",
      (arc5.get("league") or {}).get("final_equity") == LIVE_TOTAL
      and (arc5.get("league") or {}).get("ret_pct") == -45.52)
check("v4_archive · v5_fix · v5_2_fix · v5_3_fix 이력 보존",
      ((m54.get("v4_archive") or {}).get("retired_totals") or {}).get("count") == 3
      and (m54.get("v5_fix") or {}).get("to_version") == "5.1"
      and (m54.get("v5_2_fix") or {}).get("to_version") == "5.2"
      and (m54.get("v5_3_fix") or {}).get("to_version") == "5.3")
fix = m54.get("v5_4_fix") or {}
check("v5_4_fix 승계 기록",
      fix.get("from_version") == "5.3" and fix.get("to_version") == "5.4"
      and sorted(fix.get("retired_keys")) == sorted(E.RETIRED_V54)
      and fix.get("carried_equity") == 5_293_525
      and fix.get("retired_equity") == 5_603_099,
      str({k: fix.get(k) for k in ("carried_equity", "retired_equity", "retired_keys")}))
check("총자산 불변 (라이브 + 아카이브 = 10,896,624원)",
      fix.get("carried_equity", 0) + fix.get("retired_equity", 0) == LIVE_TOTAL,
      str(fix.get("carried_equity", 0) + fix.get("retired_equity", 0)))
check("규칙이 바뀐 4계좌는 예산 시계 리셋",
      set(fix.get("rules_changed_keys") or []) == set(E.STRATEGY_KEYS)
      and all(m54["strategies"][k]["rules_effective_from"] != "2026-12-01 09:55:55"
              for k in E.STRATEGY_KEYS))
check("파라미터 교체 (30m 목표 0.60 · 보유 10분)",
      m54["strategies"]["30m"]["params"]["target_pct"] == 0.60
      and m54["strategies"]["30m"]["params"]["max_hold_min"] == 10)
check("파라미터 교체 (bb 보유 12 → 8분 · 비용 0.20%)",
      m54["strategies"]["bb_squeeze"]["params"]["max_hold_min"] == 8
      and m54["strategies"]["bb_squeeze"]["params"]["max_cost_pct"] == 0.20)
check("매매내역 유지", m54["strategies"]["30m"]["recent_trades"][-1]["exit_kind"] == "TIME")
check("최고점·최대낙폭 보존",
      m54["peak_equity"] == 20_000_000 and m54["max_drawdown_pct"] == 45.52)
check("1일 손실 예산 기준 자산 기록",
      all(m54["strategies"][k]["day_start_equity"] == float(V53_BAL[k]) for k in E.STRATEGY_KEYS))

# ensure_league_state 경로 (Gist 대신 로컬 v5.3 파일로 확인)
E.gist_enabled = lambda: False
E.last_load_source = lambda: "local"
persistence._state_cache = None
persistence.save_state(json.loads(json.dumps(v53)), remote=False)
ens = E.ensure_league_state()
check("ensure: v5.3 파일 → v5.4 승계", ens["version"] == "5.4", str(ens.get("version")))
check("ensure: 4계좌 잔고 합 5,293,525원",
      sum(float(ens["strategies"][k]["cash_krw"]) for k in E.STRATEGY_KEYS) == 5_293_525,
      str(sum(float(ens["strategies"][k]["cash_krw"]) for k in E.STRATEGY_KEYS)))
check("ensure: 퇴출 6계좌는 아카이브로",
      (ens.get("v5_3_archive") or {}).get("retired_totals", {}).get("count") == 6)
check("ensure: v5_4_fix 기록", (ens.get("v5_4_fix") or {}).get("from_version") == "5.3")

# ------------------------------------------------------------- [15b] v5.4 리플레이
print("[15b] v5.3 실거래 200청산 리플레이 — v5.4 게이트·비중 효과")

here = os.path.dirname(os.path.abspath(__file__))
FIX = json.load(open(os.path.join(here, "fixtures", "v53_exits.json"), encoding="utf-8"))
EXITS = FIX["exits"]
check("리플레이 표본 200청산", len(EXITS) == 200, str(len(EXITS)))
check("표본이 라이브 10계좌 전부 포함", set(e["strategy"] for e in EXITS) == set(V53_BAL))
check("표본 손익 합 -741,350원", sum(e["pnl"] for e in EXITS) == -741_350,
      str(sum(e["pnl"] for e in EXITS)))
check("표본 시간초과 124건(62%)",
      sum(1 for e in EXITS if e["exit_kind"] == "TIME") == 124)
check("표본 필드는 시장 데이터뿐 (허용 키 화이트리스트)",
      set(FIX.keys()) == {"source", "generated_at", "note", "window", "totals", "exits"}
      and all(set(e.keys()) == {"strategy", "market", "entry_price", "exit_price", "entry_time",
                                "exit_time", "exit_kind", "gain", "pnl", "hold", "cost", "surge",
                                "bid", "chg3", "short", "notional"} for e in EXITS))
check("표본 종목은 KRW 마켓 코드뿐 · 이메일·전화번호 필드 없음",
      all(str(e["market"]).startswith("KRW-") for e in EXITS)
      and not any("@" in json.dumps(e, ensure_ascii=False) for e in EXITS))


def _blocked(e, p):
    cost = e.get("cost") or 0.0
    if p.get("max_cost_pct") and cost > p["max_cost_pct"]:
        return "cost_abs"
    tgt = float(p.get("target_pct") or 0.0)
    if p.get("cost_mult") and tgt and cost * p["cost_mult"] > tgt:
        return "cost_mult"
    cap = p.get("max_chg_pct") if p.get("max_chg_pct") is not None else p.get("max_chg_3m_pct")
    if cap is not None and e.get("chg3") is not None and e["chg3"] > cap:
        return "chase"
    tg = p.get("trend_guard_chg_3m_pct")
    if tg is not None and (e.get("chg3") is None or e["chg3"] < tg):
        return "trend"
    if p.get("min_surge_ratio") and (e.get("surge") or 0) < p["min_surge_ratio"]:
        return "surge"
    if p.get("min_bid_ratio") and (e.get("bid") or 0) < p["min_bid_ratio"]:
        return "bid"
    return None


def _replay(mode):
    if mode == "v53":
        keys, size, daily_loss = list(V53_BAL.keys()), 1.0, 2.0
        seed = 20_000_000
    else:
        keys, size, daily_loss = list(E.STRATEGY_KEYS), E.MAX_POSITION_PCT / 100.0, 1.0
        seed = 8_000_000
    eq = {k: 2_000_000.0 for k in keys}
    day, dstart = {}, {}
    n, pnl_tot = {"taken": 0}, 0.0
    for e in sorted(EXITS, key=lambda x: (x["exit_time"], x["strategy"])):
        k = e["strategy"]
        if k not in keys:
            n["retired"] = n.get("retired", 0) + 1
            continue
        p = E.STRATEGIES[k]["params"]
        b = _blocked(e, p)
        if b:
            n[b] = n.get(b, 0) + 1
            continue
        d = e["exit_time"][:10]
        if p.get("max_trades_per_day") and day.get((k, d), 0) >= p["max_trades_per_day"]:
            n["cap"] = n.get("cap", 0) + 1
            continue
        base = dstart.setdefault((k, d), eq[k])
        if (eq[k] - base) / base * 100 <= -daily_loss:
            n["dayloss"] = n.get("dayloss", 0) + 1
            continue
        day[(k, d)] = day.get((k, d), 0) + 1
        eq[k] *= (1 + size * e["pnl"] / e["notional"])
        pnl_tot += e["pnl"] * size
        n["taken"] += 1
    return sum(eq.values()), n, pnl_tot, seed


base_total, base_n, base_pnl, base_seed = _replay("v53")
v54_total, v54_n, v54_pnl, v54_seed = _replay("v54")
base_pct = (base_total / base_seed - 1) * 100
v54_pct = (v54_total / v54_seed - 1) * 100
check("v5.3 규칙 재적용 = -5.42%", round(base_pct, 2) == -5.42, f"{base_pct:.2f}%")
check("v5.3 거래 146건", base_n["taken"] == 146, str(base_n))
check("v5.4 는 퇴출 6계좌 120건을 제외한다", v54_n.get("retired") == 120, str(v54_n))
check("v5.4 거래 수 5분의 1 이하 (26건)", v54_n["taken"] <= 30, str(v54_n["taken"]))
check("v5.4 손실 폭이 v5.3의 20% 미만",
      abs(v54_pct) < abs(base_pct) * 0.2, f"{base_pct:.2f}% → {v54_pct:.2f}%")
check("v5.4 리플레이 명목 손익 -50,000원 이내", v54_pnl > -50_000, f"{v54_pnl:+.0f}원")
check("정직한 결론: v5.4 도 여전히 음수", v54_pct < 0 and v54_total < v54_seed,
      f"{v54_pct:+.2f}%")
print(f"    리플레이: v5.3 {base_pct:+.2f}% ({base_n['taken']}건, {base_pnl:+,.0f}원) → "
      f"v5.4 {v54_pct:+.2f}% ({v54_n['taken']}건, {v54_pnl:+,.0f}원) {v54_n}")


# ------------------------------------------------------------- [15c] 아카이브 API
print("[15c] 아카이브 엔드포인트 (빈 파일명 → 디렉터리 open 500 회귀)")
try:
    import main as MAIN
    arc53_resp = MAIN._archive_response("", "v5_3_archive")
    arc53_body = json.loads(bytes(arc53_resp.body))
    check("v5.3 아카이브 응답이 state 블록을 돌려준다",
          arc53_body.get("version") == "5.3" and len(arc53_body.get("strategies") or []) == 10,
          str(arc53_body.get("version")))
    arc4_body = json.loads(bytes(MAIN._archive_response("", "v4_archive").body))
    check("v4.0 아카이브도 같은 경로로 응답", "retired_totals" in arc4_body)
    arc52_body = json.loads(bytes(MAIN._archive_response("v5_2_archive.json",
                                                         "v5_2_archive").body))
    check("v5.2 아카이브는 저장소 파일로 계속 제공 (10계좌 성적표)",
          arc52_body.get("version") == "5.2" and len(arc52_body.get("strategies") or []) == 10,
          str(arc52_body.get("version")))
    check("v5.2 아카이브 퇴출 기록도 보존 (alt_rs -21.33%)",
          (arc52_body.get("retired_totals") or {}).get("ret_pct") == -21.33,
          str((arc52_body.get("retired_totals") or {}).get("ret_pct")))
    v1_body = json.loads(bytes(MAIN._archive_response("v1_archive.json", "v1_archive").body))
    check("정적 파일 아카이브(v1)는 파일을 읽는다", isinstance(v1_body, dict) and v1_body)
except ImportError as e:      # fastapi 미설치 환경에서는 이 절만 건너뛴다
    print(f"  SKIP  아카이브 API (main import 불가: {e})")

# ------------------------------------------------------------- [16] Gist 압축
print("[16] Gist 업로드 gzip 압축 (Render 대역폭 절감)")


class _FakeResp:
    def __init__(self, body=b"{}"):
        self._body = body

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


captured = {"calls": 0}
_real_urlopen = persistence.urllib.request.urlopen


def _fake_urlopen(req, timeout=None):
    captured["calls"] += 1
    captured["url"] = req.full_url
    captured["data"] = req.data
    return _FakeResp()


big = json.loads(json.dumps(ens))
plain_payload = json.dumps({"files": {"state.json": {
    "content": json.dumps(big, indent=2, ensure_ascii=False)}}}, ensure_ascii=False).encode("utf-8")
persistence.urllib.request.urlopen = _fake_urlopen
os.environ["GIST_TOKEN"] = "test-token"
os.environ["GIST_ID"] = "test-gist"
persistence._last_sync_ts = 0.0
try:
    sent_ok = persistence.save_state(big, force_remote=True)
    first_calls = captured["calls"]
    throttled_ok = persistence.save_state(big, remote=True)   # 300초 안 → 원격 저장 안 함
except Exception as _e:  # noqa: BLE001
    sent_ok, throttled_ok, first_calls = f"EXC {_e}", None, -1
finally:
    persistence.urllib.request.urlopen = _real_urlopen
    os.environ.pop("GIST_TOKEN", None)
    os.environ.pop("GIST_ID", None)
    persistence._last_sync_ts = 0.0

sent = json.loads(captured["data"].decode("utf-8"))["files"]["state.json"]["content"]
check("gzip: 업로드 성공", sent_ok is True)
check("gzip: GZB64 접두사", sent.startswith(persistence.GIST_COMPRESS_PREFIX))
check("gzip: 왕복 복원 일치", persistence._decode_gist_content(sent) == big)
check("gzip: 업로드 본문 25% 이하",
      len(captured["data"]) < len(plain_payload) * 0.25,
      f"{len(captured['data'])}B / 평문 {len(plain_payload)}B")
check("gzip: 동기화 간격 300초", persistence.GIST_SYNC_MIN_INTERVAL == 300.0,
      str(persistence.GIST_SYNC_MIN_INTERVAL))
check("gzip: 300초 안 재전송 억제", throttled_ok is False and captured["calls"] == first_calls,
      f"calls {captured['calls']}")
check("gzip: 예전 평문 상태 하위 호환",
      persistence._decode_gist_content(json.dumps(big, indent=2, ensure_ascii=False)) == big)


print()
print(f"총 {OK + FAIL}개 검사 · PASS {OK} · FAIL {FAIL}")
if FAILED:
    print("실패:", FAILED)
sys.exit(1 if FAIL else 0)
