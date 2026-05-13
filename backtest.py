"""
김프 헷징거래 백테스트 v3
- 바이낸스 페이지네이션으로 최대 1년치 데이터 수집
- 환율 히스토리 포함 (frankfurter.app)
- 커맨드라인 파라미터 정상 작동

실행:
    python3 backtest.py                          # 기본 (180일, 진입 -0.5%, 청산 0.5%)
    python3 backtest.py --days 365               # 1년치
    python3 backtest.py --entry 0.3 --exit 0.8   # 진입/청산 기준 변경
    python3 backtest.py --entry -0.5 --exit 0.5 --stop -3.0  # 손절도 변경

필수 설치:
    pip3 install pandas requests numpy
"""

import argparse
import time
import sys
import requests
import numpy as np
import pandas as pd
from datetime import datetime, timezone, timedelta

# ── 기본 설정 ─────────────────────────────────────────
TRADE_KRW       = 100_000_000
KIMP_MA_PERIOD  = 5
SLOPE_WINDOW    = 5
SLOPE_MAX_ENTRY = 999     # 기울기 필터 사실상 비활성화
COINONE_FEE_PCT = 0.02
BINANCE_FEE_PCT = 0.05


# ══════════════════════════════════════════════════════
# 데이터 수집
# ══════════════════════════════════════════════════════

def fetch_binance_ohlcv(interval: str, days: int) -> pd.DataFrame:
    print(f"  바이낸스 BTCUSDT {interval}봉 수집 중...")
    interval_hours = {"1h": 1, "4h": 4, "1d": 24}.get(interval, 1)
    total_needed   = days * 24 // interval_hours
    all_data       = []
    end_time       = None

    while len(all_data) < total_needed:
        params = {"symbol": "BTCUSDT", "interval": interval, "limit": 1000}
        if end_time:
            params["endTime"] = end_time
        r = requests.get("https://api.binance.com/api/v3/klines", params=params, timeout=10)
        r.raise_for_status()
        batch = r.json()
        if not batch:
            break
        all_data = batch + all_data
        end_time = batch[0][0] - 1
        time.sleep(0.2)
        if len(batch) < 1000:
            break

    df = pd.DataFrame(all_data, columns=[
        "open_time","open","high","low","close","volume",
        "close_time","quote_vol","trades","taker_buy_base","taker_buy_quote","ignore"
    ])
    df["ts"]    = pd.to_datetime(df["open_time"], unit="ms", utc=True)
    df["close"] = df["close"].astype(float)
    df = df[["ts","close"]].set_index("ts").sort_index()
    df = df[~df.index.duplicated(keep="last")]
    cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=days)
    df = df[df.index >= cutoff]
    print(f"  -> {len(df)}개 ({df.index[0].strftime('%Y-%m-%d')} ~ {df.index[-1].strftime('%Y-%m-%d')})")
    return df


def fetch_upbit_ohlcv(interval: str, days: int) -> pd.DataFrame:
    print(f"  업비트 KRW-BTC {interval}봉 수집 중...")
    url    = ("https://api.upbit.com/v1/candles/days" if interval == "1d"
              else "https://api.upbit.com/v1/candles/minutes/60" if interval == "1h"
              else "https://api.upbit.com/v1/candles/minutes/240")
    cutoff   = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=days)
    all_data = []
    to       = None

    while True:
        params = {"market": "KRW-BTC", "count": 200}
        if to:
            params["to"] = to
        r = requests.get(url, params=params, headers={"Accept": "application/json"}, timeout=10)
        r.raise_for_status()
        batch = r.json()
        if not batch:
            break
        all_data.extend(batch)
        last_ts = pd.Timestamp(batch[-1]["candle_date_time_utc"], tz="UTC")
        if last_ts < cutoff:
            break
        to = batch[-1]["candle_date_time_utc"]
        time.sleep(0.1)
        if len(batch) < 200:
            break

    df = pd.DataFrame(all_data)
    df["ts"]    = pd.to_datetime(df["candle_date_time_utc"], utc=True)
    df["close"] = df["trade_price"].astype(float)
    df = df[["ts","close"]].set_index("ts").sort_index()
    df = df[~df.index.duplicated(keep="last")]
    df = df[df.index >= cutoff]
    print(f"  -> {len(df)}개 ({df.index[0].strftime('%Y-%m-%d')} ~ {df.index[-1].strftime('%Y-%m-%d')})")
    return df


def fetch_usdkrw_history(days: int):
    print("  USD/KRW 환율 히스토리 수집 중...")
    start = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    end   = datetime.now().strftime("%Y-%m-%d")
    try:
        r = requests.get(
            f"https://api.frankfurter.app/{start}..{end}",
            params={"from": "USD", "to": "KRW"}, timeout=10
        )
        r.raise_for_status()
        data   = r.json()["rates"]
        rates  = {pd.Timestamp(k, tz="UTC"): v["KRW"] for k, v in data.items()}
        series = pd.Series(rates).sort_index()
        idx    = pd.date_range(series.index[0], series.index[-1], freq="1h", tz="UTC")
        series = series.reindex(idx, method="ffill")
        print(f"  -> {len(series)}개 환율 데이터")
        return series
    except Exception as e:
        print(f"  환율 히스토리 실패 ({e}) — 현재 환율 고정값 사용")
        try:
            r    = requests.get("https://api.exchangerate-api.com/v4/latest/USD", timeout=5)
            rate = float(r.json()["rates"]["KRW"])
        except Exception:
            rate = 1380.0
        print(f"  -> 고정 환율: {rate:.1f}")
        return rate


def build_dataframe(upbit_df, binance_df, usdkrw) -> pd.DataFrame:
    merged = upbit_df.join(binance_df, how="inner", lsuffix="_krw", rsuffix="_usd")
    merged.columns = ["krw", "usd"]
    if isinstance(usdkrw, pd.Series):
        merged = merged.join(usdkrw.rename("usdkrw"), how="left")
        merged["usdkrw"] = merged["usdkrw"].ffill().bfill()
    else:
        merged["usdkrw"] = usdkrw
    merged["kimp"] = (merged["krw"] / (merged["usd"] * merged["usdkrw"]) - 1) * 100
    return merged.dropna()


# ══════════════════════════════════════════════════════
# 백테스트 엔진
# ══════════════════════════════════════════════════════

def run_backtest(df: pd.DataFrame, entry_kimp: float, exit_kimp: float,
                 stop_kimp: float, max_slots: int = 2) -> dict:
    """
    멀티 포지션 지원.
    max_slots: 동시 최대 포지션 수.
    포지션당 투자금 = TRADE_KRW / max_slots
    """
    kimp     = df["kimp"]
    ma       = kimp.rolling(KIMP_MA_PERIOD).mean()
    slot_krw = TRADE_KRW / max_slots

    positions = []   # 현재 보유 포지션 리스트
    trades    = []
    total_pnl = 0.0

    for i in range(len(kimp)):
        k      = kimp.iloc[i]
        ma_val = ma.iloc[i]
        p_krw  = df["krw"].iloc[i]
        p_usd  = df["usd"].iloc[i]
        p_rate = df["usdkrw"].iloc[i]
        idx    = kimp.index[i]

        if pd.isna(ma_val):
            continue

        # ── 기존 포지션 청산 확인 ──────────────────────
        remaining = []
        for pos in positions:
            if k <= stop_kimp:
                pnl = _calc_pnl(pos["e_krw"], p_krw, pos["e_usd"], p_usd,
                                pos["e_rate"], p_rate, slot_krw)
                trades.append(_trade(pos["entry_idx"], idx, pos["e_kimp"], k, pnl, "손절"))
                total_pnl += pnl["net"]
            elif ma_val >= exit_kimp:
                pnl = _calc_pnl(pos["e_krw"], p_krw, pos["e_usd"], p_usd,
                                pos["e_rate"], p_rate, slot_krw)
                trades.append(_trade(pos["entry_idx"], idx, pos["e_kimp"], k, pnl, "목표"))
                total_pnl += pnl["net"]
            else:
                remaining.append(pos)
        positions = remaining

        # ── 신규 진입 확인 ─────────────────────────────
        if len(positions) < max_slots and ma_val <= entry_kimp:
            positions.append({
                "entry_idx": idx,
                "e_kimp":    k,
                "e_krw":     p_krw,
                "e_usd":     p_usd,
                "e_rate":    p_rate,
            })

    # ── 미청산 포지션 강제 종료 ────────────────────────
    p_krw  = df["krw"].iloc[-1]
    p_usd  = df["usd"].iloc[-1]
    p_rate = df["usdkrw"].iloc[-1]
    for pos in positions:
        pnl = _calc_pnl(pos["e_krw"], p_krw, pos["e_usd"], p_usd,
                        pos["e_rate"], p_rate, slot_krw)
        trades.append(_trade(pos["entry_idx"], kimp.index[-1],
                             pos["e_kimp"], kimp.iloc[-1], pnl, "미청산(강제)"))
        total_pnl += pnl["net"]

    return {"trades": trades, "total_pnl": total_pnl}


def _calc_pnl(e_krw, x_krw, e_usd, x_usd, e_rate, x_rate, slot_krw=None):
    if slot_krw is None:
        slot_krw = TRADE_KRW
    qty       = slot_krw / e_krw
    spot      = (x_krw - e_krw) * qty
    short     = (e_usd - x_usd) * qty * x_rate
    fee       = slot_krw * (COINONE_FEE_PCT / 100) * 2
    fee      += (e_usd * qty * e_rate) * (BINANCE_FEE_PCT / 100) * 2
    gross     = spot + short
    net       = gross - fee
    return {"net": net, "roi": net / slot_krw * 100}


def _trade(entry_idx, exit_idx, e_kimp, x_kimp, pnl, t):
    return {
        "entry_time": entry_idx, "exit_time": exit_idx,
        "entry_kimp": e_kimp, "exit_kimp": x_kimp,
        "type": t, "net_pnl": pnl["net"], "roi_pct": pnl["roi"],
        "hold_hours": (exit_idx - entry_idx).total_seconds() / 3600,
    }


# ══════════════════════════════════════════════════════
# 결과 출력
# ══════════════════════════════════════════════════════

def print_results(result, days, interval, entry_kimp, exit_kimp, stop_kimp, kimp_stats, max_slots=1):
    trades    = result["trades"]
    total_pnl = result["total_pnl"]

    print(f"\n{'='*65}")
    print(f"  백테스트 결과 | 최근 {days}일 | {interval}봉 | 투자금 {TRADE_KRW:,}원")
    print(f"  진입: MA{KIMP_MA_PERIOD} ≤ {entry_kimp}% | 청산: MA{KIMP_MA_PERIOD} ≥ {exit_kimp}% | 손절: {stop_kimp}%")
    print(f"  수수료: 코인원 {COINONE_FEE_PCT}% / 바이낸스 {BINANCE_FEE_PCT}% | 동시 포지션: {max_slots}개 (포지션당 {TRADE_KRW//max_slots:,}원)")
    print(f"  김프 범위: {kimp_stats['min']:.2f}% ~ {kimp_stats['max']:.2f}% | 평균: {kimp_stats['mean']:.2f}%")
    print(f"{'='*65}")

    if not trades:
        print("  거래 없음 — 진입 조건 미충족")
        return

    df   = pd.DataFrame(trades)
    win  = df[df["net_pnl"] > 0]
    lose = df[df["net_pnl"] <= 0]
    stop = df[df["type"] == "손절"]

    print(f"\n  총 거래 수:      {len(df)}회")
    print(f"  수익 거래:       {len(win)}회 ({len(win)/len(df)*100:.0f}%)")
    print(f"  손실 거래:       {len(lose)}회 ({len(lose)/len(df)*100:.0f}%)")
    print(f"  손절:            {len(stop)}회")
    print(f"\n  총 순손익:       {total_pnl:+,.0f}원")
    print(f"  총 수익률:       {total_pnl/TRADE_KRW*100:+.2f}%")
    print(f"  평균 거래 손익:  {df['net_pnl'].mean():+,.0f}원")
    print(f"  최대 단일 수익:  {df['net_pnl'].max():+,.0f}원")
    print(f"  최대 단일 손실:  {df['net_pnl'].min():+,.0f}원")
    print(f"  평균 보유 시간:  {df['hold_hours'].mean():.1f}시간")

    print(f"\n  {'진입시각':<20} {'청산시각':<20} {'진입김프':>8} {'청산김프':>8} {'손익':>12} {'유형'}")
    print(f"  {'-'*80}")
    for _, row in df.iterrows():
        e = row["entry_time"].strftime("%m/%d %H:%M")
        x = row["exit_time"].strftime("%m/%d %H:%M")
        print(f"  {e:<20} {x:<20} {row['entry_kimp']:>+7.2f}% {row['exit_kimp']:>+7.2f}% {row['net_pnl']:>+12,.0f}원 {row['type']}")

    print(f"\n  ⚠️  슬리피지 미반영 | 펀딩비 미포함 (실제 수익은 더 높을 수 있음)")
    print(f"{'='*65}\n")


# ══════════════════════════════════════════════════════
# 메인
# ══════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="김프 헷징 백테스트")
    parser.add_argument("--days",     type=int,   default=180,  help="백테스트 기간 (일)")
    parser.add_argument("--interval", type=str,   default="1h", help="캔들 간격 (1h/4h/1d)")
    parser.add_argument("--entry",    type=float, default=0.5, help="진입 MA 김프 기준 (%)")
    parser.add_argument("--exit",     type=float, default=1.0,  help="청산 MA 김프 기준 (%)")
    parser.add_argument("--stop",     type=float, default=-5.0, help="손절 김프 기준 (%)")
    parser.add_argument("--slots",    type=int,   default=2,    help="동시 최대 포지션 수 (기본 2)")
    args = parser.parse_args()

    # 파라미터를 로컬 변수로 받음 (전역변수 문제 없음)
    entry_kimp = args.entry
    exit_kimp  = args.exit
    stop_kimp  = args.stop
    max_slots  = args.slots

    print(f"\n데이터 수집 중... ({args.days}일, {args.interval}봉)")
    print(f"진입: {entry_kimp}% | 청산: {exit_kimp}% | 손절: {stop_kimp}%\n")

    try:
        binance_df = fetch_binance_ohlcv(args.interval, args.days)
        upbit_df   = fetch_upbit_ohlcv(args.interval, args.days)
        usdkrw     = fetch_usdkrw_history(args.days)
    except Exception as e:
        print(f"\n❌ 데이터 수집 실패: {e}")
        sys.exit(1)

    print("\n김프 시계열 구성 중...")
    df = build_dataframe(upbit_df, binance_df, usdkrw)
    kimp_stats = {
        "min":  df["kimp"].min(),
        "max":  df["kimp"].max(),
        "mean": df["kimp"].mean(),
    }
    print(f"  -> {len(df)}개 | 범위: {kimp_stats['min']:.2f}% ~ {kimp_stats['max']:.2f}% | 평균: {kimp_stats['mean']:.2f}%")

    print("\n백테스트 실행 중...")
    result = run_backtest(df, entry_kimp, exit_kimp, stop_kimp, max_slots)
    print_results(result, args.days, args.interval, entry_kimp, exit_kimp, stop_kimp, kimp_stats, max_slots)


if __name__ == "__main__":
    main()
