"""v5.4 리플레이 — v5.3 라이브 200청산에 v5.4 게이트·비중을 적용해 손실 폭 변화를 계산한다.

표본: tests/fixtures/v53_exits.json (12-09 17:47 ~ 12-15 04:20, 10계좌 최근 20청산씩 200건)
재현 범위: 진입 게이트(비용·추격·추세·거래대금·매수우위) · 퇴출 계좌 제외 ·
           1일 거래 상한 · 1일 손실 한도 · 40% 고정 비중.
재현 불가: 청산 규칙 변경(목표·트레일링·보유 상한 축소)은 틱 로그가 없어 반영하지 못한다.
           따라서 v5.4 수치는 보수적 추정치다.

실행: python3 replay_v54.py
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import sniper_engine as E  # noqa: E402

V53_KEYS = ("3m", "10m", "30m", "panic_bounce", "pullback_reentry", "vwap_breakout",
            "bb_squeeze", "box_breakout", "confirmed_surge", "tape_sweep")


def load_exits():
    path = os.path.join(HERE, "tests", "fixtures", "v53_exits.json")
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def blocked(exit_row, params):
    """엔진 `_market_gates` / `_sig_surge` 와 같은 규칙 (기록된 진입 피처만으로 판정)."""
    cost = exit_row.get("cost") or 0.0
    if params.get("max_cost_pct") and cost > params["max_cost_pct"]:
        return "cost_abs"
    tgt = float(params.get("target_pct") or 0.0)
    if params.get("cost_mult") and tgt and cost * params["cost_mult"] > tgt:
        return "cost_mult"
    cap = params.get("max_chg_pct")
    if cap is None:
        cap = params.get("max_chg_3m_pct")
    chg = exit_row.get("chg3")
    if cap is not None and chg is not None and chg > cap:
        return "chase"
    tg = params.get("trend_guard_chg_3m_pct")
    if tg is not None and (chg is None or chg < tg):
        return "trend"
    if params.get("min_surge_ratio") and (exit_row.get("surge") or 0) < params["min_surge_ratio"]:
        return "surge"
    if params.get("min_bid_ratio") and (exit_row.get("bid") or 0) < params["min_bid_ratio"]:
        return "bid"
    if params.get("min_short_krw") and (exit_row.get("short") or 0) < params["min_short_krw"]:
        return "short_krw"
    return None


def replay(exits, keys, size_pct, daily_loss_pct, seed):
    equity = {k: 2_000_000.0 for k in keys}
    day_count, day_start = {}, {}
    taken, skipped, pnl_krw = 0, {}, 0.0
    for e in exits:
        key = e["strategy"]
        if key not in keys:
            skipped["retired"] = skipped.get("retired", 0) + 1
            continue
        params = E.STRATEGIES[key]["params"]
        reason = blocked(e, params)
        if reason:
            skipped[reason] = skipped.get(reason, 0) + 1
            continue
        day = e["exit_time"][:10]
        cap = params.get("max_trades_per_day")
        if cap and day_count.get((key, day), 0) >= cap:
            skipped["daily_cap"] = skipped.get("daily_cap", 0) + 1
            continue
        base = day_start.setdefault((key, day), equity[key])
        if (equity[key] - base) / base * 100.0 <= -daily_loss_pct:
            skipped["daily_loss_stop"] = skipped.get("daily_loss_stop", 0) + 1
            continue
        day_count[(key, day)] = day_count.get((key, day), 0) + 1
        ratio = e["pnl"] / e["notional"]
        equity[key] *= (1 + size_pct * ratio)
        pnl_krw += e["pnl"] * size_pct
        taken += 1
    total = sum(equity.values())
    return {"seed": seed, "equity": total, "ret_pct": (total / seed - 1) * 100.0,
            "taken": taken, "skipped": skipped, "pnl_krw": pnl_krw}


def main():
    doc = load_exits()
    exits = sorted(doc["exits"], key=lambda x: (x["exit_time"], x["strategy"]))
    print(f"표본: {len(exits)}청산 · {doc['window']['from']} ~ {doc['window']['to']}")
    print(f"실제 누적 손익: {sum(e['pnl'] for e in exits):+,}원 "
          f"(시간초과 {sum(1 for e in exits if e['exit_kind'] == 'TIME')}건)")
    print()

    base = replay(exits, V53_KEYS, 1.0, 2.0, 20_000_000)
    v54 = replay(exits, E.STRATEGY_KEYS, E.MAX_POSITION_PCT / 100.0, 1.0, 8_000_000)
    print(f"{'구분':<34}{'거래':>6}{'합계 손익':>14}{'통합 수익률':>12}")
    print("-" * 66)
    print(f"{'v5.3 규칙 (10계좌 · 전액 베팅)':<34}{base['taken']:>6}"
          f"{base['pnl_krw']:>+13,.0f}원{base['ret_pct']:>+11.2f}%")
    print(f"{'v5.4 규칙 (4계좌 · 40% 비중)':<34}{v54['taken']:>6}"
          f"{v54['pnl_krw']:>+13,.0f}원{v54['ret_pct']:>+11.2f}%")
    print("-" * 66)
    print("v5.4 게이트 제외 사유:", v54["skipped"])
    print()
    print("정직한 결론: v5.4는 손실 폭을 줄이지만 부호를 바꾸지 못한다 — "
          "진입 신호에 왕복 비용을 넘는 우위가 없다는 v5.3의 진단이 유지된다.")


if __name__ == "__main__":
    main()
