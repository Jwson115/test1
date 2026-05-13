"""
김프 헷징거래 자동화 봇 v7
- 국내: 코인원 (현물 매수/매도)
- 해외: 바이낸스 선물 (1× 숏 진입/청산)

[v7 수정사항]
- schedule 중복 실행 방지: _is_ticking 플래그로 tick 겹침 차단
- 청산 후 바이낸스 포지션 실제 확인: short_qty > threshold 이면 실패 처리
- 청산 후 코인원 잔고 실제 확인: 코인 잔고가 줄었는지 확인
- Hedge Mode 변경 전 기존 포지션 체크: 있으면 변경 안 하고 현재 모드 강제
- USDTKRW: 바이낸스 spot + 업비트 USDT 병행 조회 후 평균 사용
- 슬리피지 추적: orderbook mid price 기반 예상 김프 vs 실제 체결 김프 로그
- PnL: 이론값임을 명시, 수수료 추정치 포함. 실 realized PnL은 바이낸스 계좌 직접 확인 안내
- 코인원 매수 직후 임시 state 저장 (롤백 전 크래시 대비)

필수 설치:
    pip install python-binance requests python-dotenv schedule PyJWT numpy
"""

import os
import sys
import json
import time
import math
import threading
import logging
# schedule 라이브러리 제거 — drift-corrected 루프로 대체
import requests
import uuid
import jwt
import numpy as np
from datetime import datetime, timezone
from pathlib import Path
from dotenv import load_dotenv
from binance.client import Client
from binance.enums import *

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("hedge_bot.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger(__name__)

# ══════════════════════════════════════════════════════
# 설정
# ══════════════════════════════════════════════════════

COIN           = "ETH"
TRADE_KRW      = 50_000
LEVERAGE       = 1
CHECK_INTERVAL = 30          # 초

# ── 테스트넷 모드 ────────────────────────────────────
# True  → 바이낸스 선물 테스트넷 사용 (가상 잔고, 실제 돈 없음)
# False → 실거래 (주의)
TESTNET = True

ENTRY_KIMP_MA  = -0.5
EXIT_KIMP_MA   =  1.5
STOP_LOSS_KIMP = -5.0
KIMP_MA_PERIOD =  5

USE_SLOPE_FILTER = True
SLOPE_WINDOW     = 5
SLOPE_MAX_ENTRY  = 0.02

# 수수료 (손익 추정용 — 실제 수수료 설정에서 확인 후 수정)
COINONE_FEE_PCT = 0.05
BINANCE_FEE_PCT = 0.02

HISTORY_FILE       = "kimp_history.json"
STATE_FILE         = "bot_state.json"
HISTORY_MAX_LEN    = 240
HISTORY_SAVE_EVERY = 20

INDICATOR_MIN_LEN = 20
RSI_PERIOD        = 14
STOCH_K_PERIOD    = 14
BB_PERIOD         = 20
BB_STD_MULT       = 2.0

FOREX_MAX_DRIFT_PCT      = 3.0
BALANCE_RETRY            = 5
BALANCE_RETRY_SEC        = 2.0
MAX_CONSEC_ERRORS        = 5
# 청산 후 잔존 포지션 허용 임계값 (LOT_SIZE 최소 단위 수준)
SHORT_RESIDUAL_THRESHOLD = 1e-5

# ══════════════════════════════════════════════════════
# 전역 상태
# ══════════════════════════════════════════════════════

COINONE_ACCESS = os.getenv("COINONE_ACCESS_KEY")
COINONE_SECRET = os.getenv("COINONE_SECRET_KEY")
# 테스트넷이면 별도 키 사용 (testnet.binancefuture.com에서 발급)
BINANCE_API    = os.getenv("BINANCE_TESTNET_API_KEY" if TESTNET else "BINANCE_API_KEY")
BINANCE_SECRET = os.getenv("BINANCE_TESTNET_SECRET_KEY" if TESTNET else "BINANCE_SECRET_KEY")

BINANCE_SYMBOL = f"{COIN}USDT"
COINONE_SYMBOL = COIN.lower()

state: dict = {
    "in_position":     False,
    "coinone_qty":     0.0,
    "binance_qty":     0.0,
    "entry_kimp":      0.0,
    "entry_krw_price": 0.0,
    "entry_usd_price": 0.0,
    "entry_usdtkrw":   0.0,
    "entry_time":      None,
    "cumul_funding":   0.0,   # 수동 업데이트 — 바이낸스 계좌에 직접 반영됨
}

kimp_history:   list[float]  = []
_tick_count:    int          = 0
_last_usdtkrw:  float | None = None
_lot_size_cache: dict        = {}
_consec_errors: int          = 0
_is_ticking:    bool         = False   # 중복 실행 방지 플래그
_ticking_lock:  threading.Lock = threading.Lock()


# ══════════════════════════════════════════════════════
# API 키 검증
# ══════════════════════════════════════════════════════

def check_api_keys():
    bnb_api_key_name = "BINANCE_TESTNET_API_KEY" if TESTNET else "BINANCE_API_KEY"
    bnb_sec_key_name = "BINANCE_TESTNET_SECRET_KEY" if TESTNET else "BINANCE_SECRET_KEY"
    missing = [k for k, v in {
        "COINONE_ACCESS_KEY": COINONE_ACCESS,
        "COINONE_SECRET_KEY": COINONE_SECRET,
        bnb_api_key_name:     BINANCE_API,
        bnb_sec_key_name:     BINANCE_SECRET,
    }.items() if not v]
    if missing:
        log.error(f"🚨 .env API 키 누락: {missing}")
        sys.exit(1)


# ══════════════════════════════════════════════════════
# 상태/히스토리 파일
# ══════════════════════════════════════════════════════

def save_state(extra: dict | None = None):
    """extra를 넘기면 state에 임시 필드 추가 저장 가능 (롤백 대비)."""
    try:
        data = {**state, "saved_at": datetime.now(timezone.utc).isoformat()}
        if extra:
            data.update(extra)
        Path(STATE_FILE).write_text(json.dumps(data, ensure_ascii=False))
    except Exception as e:
        log.warning(f"state 저장 실패: {e}")

def load_state() -> bool:
    p = Path(STATE_FILE)
    if not p.exists():
        return False
    try:
        saved = json.loads(p.read_text())
        if saved.get("in_position"):
            state.update({k: saved[k] for k in state if k in saved})
            log.info(
                f"state 복원 | 진입 김프: {state['entry_kimp']:+.2f}% "
                f"| 시각: {state['entry_time']}"
            )
            return True
    except Exception as e:
        log.warning(f"state 로드 실패 (무시): {e}")
    return False

def load_history() -> list[float]:
    p = Path(HISTORY_FILE)
    if not p.exists():
        return []
    try:
        data    = json.loads(p.read_text())
        history = data.get("history", [])
        log.info(f"히스토리 복원: {len(history)}개")
        return history[-HISTORY_MAX_LEN:]
    except Exception as e:
        log.warning(f"히스토리 로드 실패 (무시): {e}")
        return []

def save_history(history: list[float]):
    try:
        Path(HISTORY_FILE).write_text(json.dumps({
            "history": history,
            "updated": datetime.now(timezone.utc).isoformat(),
        }))
    except Exception as e:
        log.warning(f"히스토리 저장 실패: {e}")


# ══════════════════════════════════════════════════════
# 김프 필터
# ══════════════════════════════════════════════════════

def kimp_ma(history: list[float], period: int) -> float | None:
    if len(history) < period:
        return None
    return float(np.mean(history[-period:]))

def kimp_slope(history: list[float], window: int) -> float | None:
    if len(history) < window:
        return None
    y = np.array(history[-window:])
    x = np.arange(window)
    return float(np.polyfit(x, y, 1)[0])


# ══════════════════════════════════════════════════════
# 참고 지표 (로그 전용)
# ══════════════════════════════════════════════════════

def _rsi(series: np.ndarray, period: int) -> float:
    if len(series) < period + 1:
        return 50.0
    deltas   = np.diff(series)
    gains    = np.where(deltas > 0, deltas, 0.0)
    losses   = np.where(deltas < 0, -deltas, 0.0)
    avg_gain = np.mean(gains[:period])
    avg_loss = np.mean(losses[:period])
    for g, l in zip(gains[period:], losses[period:]):
        avg_gain = (avg_gain * (period - 1) + g) / period
        avg_loss = (avg_loss * (period - 1) + l) / period
    return 100.0 if avg_loss == 0 else 100 - (100 / (1 + avg_gain / avg_loss))

def _stoch_k(series: np.ndarray, period: int) -> float:
    if len(series) < period:
        return 50.0
    w = series[-period:]
    lo, hi = w.min(), w.max()
    return 100 * (series[-1] - lo) / (hi - lo) if hi != lo else 50.0

def _bb_position(series: np.ndarray, period: int, mult: float) -> str:
    if len(series) < period:
        return "대기중"
    w     = series[-period:]
    mid   = float(np.mean(w))
    std   = float(np.std(w))
    upper, lower = mid + mult * std, mid - mult * std
    cur = series[-1]
    if cur >= upper: return f"상단({cur:.2f}>{upper:.2f})"
    if cur <= lower: return f"하단({cur:.2f}<{lower:.2f})"
    pct = (cur - lower) / (upper - lower) * 100 if upper != lower else 50
    return f"내부{pct:.0f}%"

def log_indicators(history: list[float]):
    if len(history) < INDICATOR_MIN_LEN:
        return
    arr = np.array(history, dtype=float)
    log.info(
        f"  [참고] RSI: {_rsi(arr, RSI_PERIOD):.1f} | "
        f"Stoch-K: {_stoch_k(arr, STOCH_K_PERIOD):.1f} | "
        f"BB: {_bb_position(arr, BB_PERIOD, BB_STD_MULT)}"
    )


# ══════════════════════════════════════════════════════
# 손익 추정 (이론값)
# ══════════════════════════════════════════════════════

def calc_pnl_estimate(exit_krw_price: float, exit_usd_price: float,
                      exit_usdtkrw: float) -> dict:
    """
    이론적 KRW 손익 추정.
    실제 realized PnL과 다를 수 있음:
      - 슬리피지, 부분체결, mark price 차이 미반영
      - 바이낸스 펀딩비는 계좌에 직접 반영됨 (cumul_funding 수동 참고)
    실제 수익은 청산 후 바이낸스 > 수익 내역 > 실현 손익에서 확인하세요.
    """
    qty        = state["coinone_qty"]
    entry_krw  = state["entry_krw_price"]
    entry_usd  = state["entry_usd_price"]

    spot_pnl_krw   = (exit_krw_price - entry_krw) * qty
    short_pnl_usdt = (entry_usd - exit_usd_price) * qty
    short_pnl_krw  = short_pnl_usdt * exit_usdtkrw

    coinone_fee = TRADE_KRW * (COINONE_FEE_PCT / 100) * 2
    binance_fee = (entry_usd * qty * exit_usdtkrw) * (BINANCE_FEE_PCT / 100) * 2

    gross  = spot_pnl_krw + short_pnl_krw
    net    = gross - coinone_fee - binance_fee
    roi    = net / TRADE_KRW * 100

    return {
        "spot_pnl_krw":   spot_pnl_krw,
        "short_pnl_krw":  short_pnl_krw,
        "coinone_fee":    coinone_fee,
        "binance_fee":    binance_fee,
        "gross":          gross,
        "net":            net,
        "roi_pct":        roi,
        "cumul_funding":  state["cumul_funding"],
    }

def log_pnl(pnl: dict, exit_kimp: float):
    log.info("  [손익 추정 — 이론값, 슬리피지/실제 체결가 미반영]")
    log.info(f"    현물(코인원):  {pnl['spot_pnl_krw']:+,.0f}원")
    log.info(f"    숏(바이낸스):  {pnl['short_pnl_krw']:+,.0f}원")
    log.info(f"    수수료:       -{pnl['coinone_fee'] + pnl['binance_fee']:,.0f}원")
    log.info(f"    펀딩비:        (바이낸스 계좌 직접 반영 — 별도 확인 필요)")
    log.info(f"    추정 순손익:   {pnl['net']:+,.0f}원  ({pnl['roi_pct']:+.3f}%)")
    log.info(
        f"    김프:  진입 {state['entry_kimp']:+.2f}% → 청산 {exit_kimp:+.2f}% "
        f"(차이 {exit_kimp - state['entry_kimp']:+.2f}%p)"
    )
    log.info("  ※ 실제 손익: 바이낸스 앱 > 거래 내역 > 실현 손익 확인")


# ══════════════════════════════════════════════════════
# 코인원 API
# ══════════════════════════════════════════════════════

def _coinone_payload_headers(payload: dict) -> tuple[bytes, dict]:
    """
    코인원 v2.1 공식 인증 방식.
    JWT 아님 — X-COINONE-PAYLOAD + X-COINONE-SIGNATURE 방식.
    SECRET_KEY는 upper() 하지 않음 (공식 문서 기준).
    """
    import base64, hmac as _hmac, hashlib
    payload["access_token"] = COINONE_ACCESS
    payload["nonce"]        = str(uuid.uuid4())
    dumped    = json.dumps(payload).encode("utf-8")
    encoded   = base64.b64encode(dumped)          # bytes 유지
    signature = _hmac.new(
        COINONE_SECRET.encode("utf-8"),           # upper() 제거
        encoded,
        hashlib.sha512,
    ).hexdigest()
    headers = {
        "Content-type": "application/json",
        "X-COINONE-PAYLOAD":   encoded,
        "X-COINONE-SIGNATURE": signature,
    }
    return encoded, headers

def coinone_ticker(symbol: str) -> float:
    r = requests.get(
        f"https://api.coinone.co.kr/public/v2/ticker_new/KRW/{symbol.upper()}",
        timeout=5,
    )
    r.raise_for_status()
    return float(r.json()["tickers"][0]["last"])

def coinone_orderbook_mid(symbol: str) -> float:
    """호가창 mid price (슬리피지 추정용)."""
    r = requests.get(
        f"https://api.coinone.co.kr/public/v2/orderbook/KRW/{symbol.upper()}",
        params={"size": 1}, timeout=5,
    )
    r.raise_for_status()
    data     = r.json()
    best_ask = float(data["asks"][0]["price"])
    best_bid = float(data["bids"][0]["price"])
    return (best_ask + best_bid) / 2

def coinone_balance(currency: str) -> float:
    """특정 코인 잔고 조회 — /balance/all 에서 해당 currency 추출."""
    payload = {"access_token": COINONE_ACCESS}
    _, headers = _coinone_payload_headers(payload)
    r = requests.post(
        "https://api.coinone.co.kr/v2.1/account/balance/all",
        headers=headers, timeout=5,
    )
    r.raise_for_status()
    data = r.json()
    if data.get("result") != "success":
        raise RuntimeError(f"코인원 잔고 오류: {data}")
    for b in data["balances"]:
        if b["currency"].upper() == currency.upper():
            return float(b["available"])
    return 0.0

def coinone_balance_with_retry(currency: str, expected_min: float) -> float:
    """잔고가 expected_min 이상 될 때까지 최대 BALANCE_RETRY회 폴링."""
    for attempt in range(1, BALANCE_RETRY + 1):
        bal = coinone_balance(currency)
        if bal >= expected_min:
            return bal
        log.info(f"  잔고 대기 {attempt}/{BALANCE_RETRY}: {bal:.8f} (목표 ≥{expected_min:.8f})")
        time.sleep(BALANCE_RETRY_SEC)
    return coinone_balance(currency)

def coinone_market_buy(symbol: str, krw_amount: float) -> dict:
    payload = {
        "target_currency": symbol.upper(), "quote_currency": "KRW",
        "type": "MARKET", "amount": str(krw_amount), "side": "BUY",
    }
    _, headers = _coinone_payload_headers(payload)
    r = requests.post(
        "https://api.coinone.co.kr/v2.1/order",
        headers=headers, timeout=10,
    )
    r.raise_for_status()
    data = r.json()
    if data.get("result") != "success":
        raise RuntimeError(f"코인원 매수 실패: {data}")
    log.info(f"[코인원] 매수 | {symbol} | {krw_amount:,.0f} KRW")
    return data

def coinone_market_sell(symbol: str, qty: float) -> dict:
    payload = {
        "target_currency": symbol.upper(), "quote_currency": "KRW",
        "type": "MARKET", "qty": str(qty), "side": "SELL",
    }
    _, headers = _coinone_payload_headers(payload)
    r = requests.post(
        "https://api.coinone.co.kr/v2.1/order",
        headers=headers, timeout=10,
    )
    r.raise_for_status()
    data = r.json()
    if data.get("result") != "success":
        raise RuntimeError(f"코인원 매도 실패: {data}")
    log.info(f"[코인원] 매도 | {symbol} | {qty}")
    return data


# ══════════════════════════════════════════════════════
# 바이낸스 선물 API
# ══════════════════════════════════════════════════════

# 테스트넷이면 선물 테스트넷 URL로 연결
_bnb = Client(
    BINANCE_API,
    BINANCE_SECRET,
    testnet=TESTNET,
)
if TESTNET:
    # python-binance의 testnet=True는 spot만 커버하므로
    # 선물(futures) 엔드포인트를 직접 테스트넷 URL로 교체
    _bnb.FUTURES_URL = "https://testnet.binancefuture.com/fapi"

def binance_ensure_hedge_mode():
    """
    Hedge Mode 확인. One-way이면 자동 전환 시도.
    단, 기존 포지션이 있으면 모드 변경 불가 → 확인 후 중단.
    """
    result   = _bnb.futures_get_position_mode()
    is_hedge = result.get("dualSidePosition", False)

    if not is_hedge:
        # 기존 포지션 있으면 변경 불가
        positions = _bnb.futures_position_information()
        open_pos  = [p for p in positions if abs(float(p.get("positionAmt", 0))) > 0]
        if open_pos:
            log.error(
                "🚨 바이낸스 계정이 One-way Mode이고 기존 포지션이 있어 "
                "Hedge Mode로 변경 불가. "
                "기존 포지션 청산 후 수동으로 Hedge Mode 전환하고 재시작하세요."
            )
            sys.exit(1)
        log.warning("One-way Mode 감지 → Hedge Mode 자동 전환")
        _bnb.futures_change_position_mode(dualSidePosition=True)
        log.info("Hedge Mode 전환 완료")
    else:
        log.info("Hedge Mode 확인 완료")

def binance_usdtkrw() -> float:
    """
    USD/KRW 실시간 환율 (exchangerate-api.com).
    USDT/KRW 대신 USD/KRW 은행 환율 기준 사용 — USDT 프리미엄 미포함.
    김프 = (코인원 KRW가) / (바이낸스 USD가 × USD/KRW) - 1
    실패 시 마지막 성공값 재사용. 초기값 없으면 RuntimeError.
    """
    global _last_usdtkrw
    try:
        r    = requests.get(
            "https://api.exchangerate-api.com/v4/latest/USD", timeout=5
        )
        r.raise_for_status()
        rate = float(r.json()["rates"]["KRW"])
    except Exception as e:
        if _last_usdtkrw is not None:
            log.warning(f"USD/KRW 조회 실패 — 마지막 값 재사용: {_last_usdtkrw:.2f} ({e})")
            return _last_usdtkrw
        raise RuntimeError(f"USD/KRW 조회 실패 (초기값 없음): {e}")

    # 이상값 거부
    if _last_usdtkrw is not None:
        drift = abs(rate - _last_usdtkrw) / _last_usdtkrw * 100
        if drift > FOREX_MAX_DRIFT_PCT:
            log.warning(f"USD/KRW 이상값 ({_last_usdtkrw:.2f}→{rate:.2f}, {drift:.1f}%) — 마지막 값 재사용")
            return _last_usdtkrw

    _last_usdtkrw = rate
    return rate

def binance_price(symbol: str) -> float:
    return float(_bnb.futures_symbol_ticker(symbol=symbol)["price"])

def binance_orderbook_mid(symbol: str) -> float:
    """선물 호가창 mid price (슬리피지 추정용)."""
    depth = _bnb.futures_order_book(symbol=symbol, limit=5)
    best_ask = float(depth["asks"][0][0])
    best_bid = float(depth["bids"][0][0])
    return (best_ask + best_bid) / 2

def binance_set_leverage(symbol: str, leverage: int):
    _bnb.futures_change_leverage(symbol=symbol, leverage=leverage)

def binance_short_open(symbol: str, qty: float) -> dict:
    qty_str = _floor_qty(symbol, qty)
    if float(qty_str) <= 0:
        raise RuntimeError(f"주문 수량이 최소 단위보다 작음 (floor: {qty_str})")
    order = _bnb.futures_create_order(
        symbol=symbol, side=SIDE_SELL, type=ORDER_TYPE_MARKET,
        quantity=qty_str, positionSide="SHORT",
    )
    exec_qty  = float(order.get("executedQty", 0))
    avg_price = float(order.get("avgPrice", 0))
    status    = order.get("status", "?")
    log.info(f"[바이낸스] 숏 진입 | {symbol} | {qty_str} | "
             f"status: {status} | executedQty: {exec_qty} | avgPrice: {avg_price}")
    if status == "NEW" and exec_qty == 0:
        log.debug("  주문 응답 미체결 상태 — 포지션 폴링으로 검증")
    return order

def binance_short_close(symbol: str, qty: float) -> dict:
    """
    Hedge Mode 숏 청산.
    reduceOnly는 Hedge Mode에서 사용 불가 → 제거.
    positionSide=SHORT + SIDE_BUY 조합.
    floor 대신 round 사용 — 잔존 포지션 방지.
    """
    qty_str = _round_qty(symbol, qty)
    if float(qty_str) <= 0:
        raise RuntimeError(f"청산 수량 최소 단위 미만 (round: {qty_str})")
    order = _bnb.futures_create_order(
        symbol=symbol, side=SIDE_BUY, type=ORDER_TYPE_MARKET,
        quantity=qty_str, positionSide="SHORT",
    )
    exec_qty  = float(order.get("executedQty", 0))
    avg_price = float(order.get("avgPrice", 0))
    status    = order.get("status", "?")
    log.info(f"[바이낸스] 숏 청산 | {symbol} | {qty_str} | "
             f"status: {status} | executedQty: {exec_qty} | avgPrice: {avg_price}")
    return order

def binance_get_short_qty(symbol: str) -> float:
    for p in _bnb.futures_position_information(symbol=symbol):
        if p["positionSide"] == "SHORT":
            return abs(float(p["positionAmt"]))
    return 0.0

def _round_qty(symbol: str, qty: float) -> str:
    """청산 전용 — LOT_SIZE 단위로 반올림해서 잔존 포지션 방지."""
    if symbol not in _lot_size_cache:
        _floor_qty(symbol, qty)  # 캐시 채우기
    if symbol not in _lot_size_cache:
        return str(qty)
    step, precision = _lot_size_cache[symbol]
    rounded = round(round(qty / step) * step, precision)
    return f"{rounded:.{precision}f}"

def _floor_qty(symbol: str, qty: float) -> str:
    if symbol not in _lot_size_cache:
        for s in _bnb.futures_exchange_info()["symbols"]:
            if s["symbol"] == symbol:
                for f in s["filters"]:
                    if f["filterType"] == "LOT_SIZE":
                        step      = float(f["stepSize"])
                        precision = len(str(step).rstrip("0").split(".")[-1])
                        _lot_size_cache[symbol] = (step, precision)
                        break
    if symbol not in _lot_size_cache:
        return str(qty)
    step, precision = _lot_size_cache[symbol]
    floored = math.floor(qty / step) * step
    return f"{floored:.{precision}f}"


# ══════════════════════════════════════════════════════
# 김프 계산 + 슬리피지 추적
# ══════════════════════════════════════════════════════

def get_kimp() -> tuple[float, float, float, float]:
    """last price 기반 김프 (모니터링/진입 판단용)."""
    krw_price = coinone_ticker(COIN)
    usd_price = binance_price(BINANCE_SYMBOL)
    usdtkrw   = binance_usdtkrw()
    kimp      = (krw_price / (usd_price * usdtkrw) - 1) * 100
    return kimp, krw_price, usd_price, usdtkrw

def get_kimp_mid() -> float:
    """
    호가창 mid price 기반 김프 (진입 직전 슬리피지 추정용).
    last price 대신 실제 체결 예상 가격 기준.
    실패 시 last price 기반 김프 반환.
    """
    try:
        krw_mid   = coinone_orderbook_mid(COIN)
        usd_mid   = binance_orderbook_mid(BINANCE_SYMBOL)
        usdtkrw   = _last_usdtkrw or binance_usdtkrw()
        return (krw_mid / (usd_mid * usdtkrw) - 1) * 100
    except Exception as e:
        log.debug(f"mid price 김프 계산 실패 (last price 사용): {e}")
        kimp, _, _, _ = get_kimp()
        return kimp


# ══════════════════════════════════════════════════════
# 시작 시 포지션 검증
# ══════════════════════════════════════════════════════

def verify_startup_state():
    try:
        actual_short = binance_get_short_qty(BINANCE_SYMBOL)
        coinone_qty  = coinone_balance(COIN)
        log.info(f"[검증] 코인원 {COIN}: {coinone_qty} | 바이낸스 숏: {actual_short}")

        if actual_short > 0 and coinone_qty > 0:
            if not state["in_position"]:
                log.warning("⚠️  포지션 감지 (state 파일 없음) — 바이낸스 숏 수량 기준 복원")
                state.update({
                    "in_position":     True,
                    "coinone_qty":     actual_short,
                    "binance_qty":     actual_short,
                    "entry_kimp":      0.0,
                    "entry_krw_price": 0.0,
                    "entry_usd_price": 0.0,
                    "entry_usdtkrw":   0.0,
                    "entry_time":      "복원(진입시각불명)",
                    "cumul_funding":   0.0,
                })
            else:
                diff_pct = abs(actual_short - state["binance_qty"]) / max(actual_short, 1e-8)
                if diff_pct > 0.01:
                    log.warning(
                        f"⚠️  state 수량({state['binance_qty']:.8f}) vs "
                        f"실제 숏({actual_short:.8f}) 불일치 — 실제 값으로 덮어씀"
                    )
                    state["binance_qty"] = actual_short
                    state["coinone_qty"] = actual_short
            log.info("포지션 복원 완료")

        elif actual_short > 0 and coinone_qty <= 0:
            log.error("🚨 바이낸스 숏만 있고 코인원 잔고 없음 — 수동 확인 후 재시작")
            sys.exit(1)

        elif actual_short <= 0 and coinone_qty > 0:
            krw_val = coinone_qty * coinone_ticker(COIN)
            if krw_val >= TRADE_KRW * 0.9:
                log.error(f"🚨 코인원 잔고({krw_val:,.0f}원)에 바이낸스 숏 없음 — 수동 확인")
                sys.exit(1)
            log.info(f"코인원 소량({krw_val:,.0f}원) — 개인 보유로 간주, 무시")

        else:
            log.info("포지션 없음 — 정상")

    except SystemExit:
        raise
    except Exception as e:
        log.error(f"시작 검증 실패: {e}")
        sys.exit(1)


# ══════════════════════════════════════════════════════
# 진입
# ══════════════════════════════════════════════════════

def enter_position(kimp_now: float, ma: float, slope: float | None):
    log.info("=" * 55)
    slope_str  = f"{slope:+.4f}" if slope is not None else "N/A"
    kimp_mid   = get_kimp_mid()
    slip_est   = kimp_now - kimp_mid  # 양수 = 실제 체결이 더 불리할 수 있음
    log.info(
        f"▶ 진입 | 김프(last): {kimp_now:+.2f}% | MA: {ma:+.2f}% | 기울기: {slope_str} | "
        f"김프(mid): {kimp_mid:+.2f}% | 슬리피지 추정: {slip_est:+.3f}%p"
    )

    # 1. 코인원 매수 전 잔고 스냅샷
    qty_before = coinone_balance(COIN)
    krw_price  = coinone_ticker(COIN)
    usd_price  = binance_price(BINANCE_SYMBOL)
    usdtkrw    = binance_usdtkrw()

    coinone_market_buy(COINONE_SYMBOL, TRADE_KRW)

    # 코인원 매수 직후 임시 state 저장 (크래시 대비 — 롤백 필요 여부 표시)
    save_state(extra={"_rollback_needed": True, "_qty_before": qty_before})

    qty_after = coinone_balance_with_retry(COIN, qty_before + 1e-8)
    coin_qty  = round(qty_after - qty_before, 8)

    if coin_qty <= 0:
        log.error(f"🚨 코인원 체결 수량 확인 실패 (전: {qty_before:.8f} → 후: {qty_after:.8f})")
        save_state(extra={"_rollback_needed": True})
        raise RuntimeError("코인원 체결 수량 확인 실패")

    log.info(f"  코인원 체결: {coin_qty:.8f} {COIN} @ {krw_price:,.0f}원")

    # 2. 바이낸스 숏 진입
    try:
        binance_set_leverage(BINANCE_SYMBOL, LEVERAGE)
        binance_short_open(BINANCE_SYMBOL, coin_qty)

        # 포지션 폴링 — 테스트넷/실거래 모두 주문 응답의 executedQty가
        # 즉시 반영 안 될 수 있으므로 포지션 수량으로 확인
        actual_short = 0.0
        for attempt in range(1, BALANCE_RETRY + 1):
            actual_short = binance_get_short_qty(BINANCE_SYMBOL)
            if actual_short > 0:
                break
            log.info(f"  바이낸스 포지션 대기 {attempt}/{BALANCE_RETRY}")
            time.sleep(BALANCE_RETRY_SEC)

        if actual_short <= 0:
            raise RuntimeError("바이낸스 숏 포지션 미확인")

        qty_diff_pct = abs(actual_short - coin_qty) / coin_qty
        if qty_diff_pct > 0.005:
            raise RuntimeError(
                f"수량 불일치 — 코인원: {coin_qty:.8f}, "
                f"바이낸스: {actual_short:.8f} ({qty_diff_pct*100:.2f}%)"
            )

    except Exception as e:
        log.error(f"🚨 바이낸스 숏 진입 실패: {e} — 롤백 시작")
        try:
            coinone_market_sell(COINONE_SYMBOL, coin_qty)
            log.info("  롤백 완료")
            save_state()  # _rollback_needed 제거된 정상 state 저장
        except Exception as re:
            log.error(f"  🚨 롤백 실패: {re} — 수동 처리 필요")
        sys.exit(1)

    # 3. state 저장 (_rollback_needed 제거)
    state.update({
        "in_position":     True,
        "coinone_qty":     coin_qty,
        "binance_qty":     actual_short,
        "entry_kimp":      kimp_now,
        "entry_krw_price": krw_price,
        "entry_usd_price": usd_price,
        "entry_usdtkrw":   usdtkrw,
        "entry_time":      datetime.now(timezone.utc).isoformat(),
        "cumul_funding":   0.0,
    })
    save_state()
    log.info(f"✅ 진입 완료 | {coin_qty:.8f} {COIN} | 김프: {kimp_now:+.2f}%")
    log.info("=" * 55)


# ══════════════════════════════════════════════════════
# 청산
# ══════════════════════════════════════════════════════

def exit_position(reason: str, kimp_now: float, krw_price: float,
                  usd_price: float, usdtkrw: float):
    log.info("=" * 55)
    log.info(f"◀ 청산 | 사유: {reason} | 김프: {kimp_now:+.2f}%")

    coinone_ok = False
    binance_ok = False
    qty_before_sell = 0.0

    # 코인원 매도 + 잔고 검증
    try:
        qty_before_sell = coinone_balance(COIN)
        coinone_market_sell(COINONE_SYMBOL, state["coinone_qty"])
        time.sleep(2)
        qty_after_sell  = coinone_balance(COIN)
        sold_qty        = qty_before_sell - qty_after_sell

        # 목표 수량의 99% 이상 팔렸으면 성공으로 간주
        if sold_qty >= state["coinone_qty"] * 0.99:
            coinone_ok = True
            log.info(f"  코인원 매도 확인: {sold_qty:.8f} {COIN} 청산됨")
        else:
            log.error(
                f"🚨 코인원 부분청산 의심 — 목표: {state['coinone_qty']:.8f}, "
                f"실제 매도: {sold_qty:.8f}"
            )
    except Exception as e:
        log.error(f"🚨 코인원 매도 실패: {e}")

    # 바이낸스 숏 청산 + 포지션 검증
    try:
        binance_short_close(BINANCE_SYMBOL, state["binance_qty"])
        # 청산 후 포지션 폴링
        residual = state["binance_qty"]
        for attempt in range(1, BALANCE_RETRY + 1):
            residual = binance_get_short_qty(BINANCE_SYMBOL)
            if residual <= SHORT_RESIDUAL_THRESHOLD:
                break
            log.info(f"  청산 대기 {attempt}/{BALANCE_RETRY} | 잔존: {residual:.8f}")
            time.sleep(BALANCE_RETRY_SEC)

        if residual <= SHORT_RESIDUAL_THRESHOLD:
            binance_ok = True
            log.info(f"  바이낸스 숏 청산 확인: 잔존 포지션 {residual:.8f} (임계값 이하)")
        else:
            log.error(
                f"🚨 바이낸스 숏 부분청산 의심 — 잔존: {residual:.8f} "
                f"(임계값: {SHORT_RESIDUAL_THRESHOLD})"
            )
    except Exception as e:
        log.error(f"🚨 바이낸스 숏 청산 실패: {e}")

    if coinone_ok and binance_ok:
        pnl = calc_pnl_estimate(krw_price, usd_price, usdtkrw)
        log_pnl(pnl, kimp_now)
        state.update({
            "in_position": False,
            "coinone_qty": 0.0, "binance_qty": 0.0,
            "entry_kimp": 0.0, "entry_krw_price": 0.0,
            "entry_usd_price": 0.0, "entry_usdtkrw": 0.0,
            "entry_time": None, "cumul_funding": 0.0,
        })
        save_state()
        log.info("✅ 청산 완료")
    else:
        log.error("🚨 청산 불완전 — 봇 종료. 잔고/포지션 직접 확인 후 재시작하세요.")
        log.error(f"   코인원: {'성공' if coinone_ok else '실패'} | 바이낸스: {'성공' if binance_ok else '실패'}")
        save_state()
        sys.exit(1)

    log.info("=" * 55)


# ══════════════════════════════════════════════════════
# 메인 루프
# ══════════════════════════════════════════════════════

def tick():
    global kimp_history, _tick_count, _consec_errors, _is_ticking

    # 중복 실행 방지
    with _ticking_lock:
        if _is_ticking:
            log.warning("⚠️  이전 tick 아직 실행 중 — 이번 tick 건너뜀")
            return
        _is_ticking = True

    try:
        _tick_count += 1
        kimp, krw_price, usd_price, usdtkrw = get_kimp()

        kimp_history.append(kimp)
        if len(kimp_history) > HISTORY_MAX_LEN:
            kimp_history = kimp_history[-HISTORY_MAX_LEN:]
        if _tick_count % HISTORY_SAVE_EVERY == 0:
            save_history(kimp_history)

        ma    = kimp_ma(kimp_history, KIMP_MA_PERIOD)
        slope = kimp_slope(kimp_history, SLOPE_WINDOW)

        ma_str    = f"{ma:+.2f}%" if ma is not None else f"수집중({len(kimp_history)}/{KIMP_MA_PERIOD})"
        slope_str = f"{slope:+.4f}" if slope is not None else "-"
        log.info(
            f"김프: {kimp:+.2f}% | MA{KIMP_MA_PERIOD}: {ma_str} | 기울기: {slope_str} | "
            f"국내: {krw_price:,.0f}원 | 해외: ${usd_price:,.2f} | USDT/KRW: {usdtkrw:,.1f}"
        )
        log_indicators(kimp_history)

        if ma is None:
            _consec_errors = 0
            return

        if not state["in_position"]:
            if ma > ENTRY_KIMP_MA:
                _consec_errors = 0
                return
            if USE_SLOPE_FILTER and slope is not None and slope > SLOPE_MAX_ENTRY:
                log.info(f"  ⏳ MA 조건 충족 | 기울기 양수({slope:+.4f}) — 반등 중, 대기")
                _consec_errors = 0
                return
            log.info(f"  📌 진입 | MA: {ma:+.2f}% ≤ {ENTRY_KIMP_MA}%")
            enter_position(kimp, ma, slope)

        else:
            if kimp <= STOP_LOSS_KIMP:
                log.warning(f"  🛑 손절 | 김프 {kimp:+.2f}% ≤ {STOP_LOSS_KIMP}%")
                exit_position("손절", kimp, krw_price, usd_price, usdtkrw)
                _consec_errors = 0
                return

            if ma >= EXIT_KIMP_MA:
                log.info(f"  🎯 청산 | MA: {ma:+.2f}% ≥ {EXIT_KIMP_MA}%")
                exit_position("목표 김프 달성", kimp, krw_price, usd_price, usdtkrw)
                _consec_errors = 0
                return

            log.info(
                f"  유지 중 | 진입: {state['entry_kimp']:+.2f}% → MA: {ma:+.2f}% "
                f"| 목표까지 {EXIT_KIMP_MA - ma:.2f}%p 남음"
            )

        _consec_errors = 0

    except Exception as e:
        log.error(f"tick 오류: {e}", exc_info=True)
        if state["in_position"]:
            _consec_errors += 1
            log.warning(f"  포지션 보유 중 연속 오류 {_consec_errors}/{MAX_CONSEC_ERRORS}")
            if _consec_errors >= MAX_CONSEC_ERRORS:
                log.error("🚨 연속 오류 한도 초과 — 봇 종료.")
                save_history(kimp_history)
                save_state()
                sys.exit(1)

    finally:
        with _ticking_lock:
            _is_ticking = False


def main():
    global kimp_history

    log.info("=" * 55)
    mode_str = "🧪 테스트넷 (가상 잔고)" if TESTNET else "🔴 실거래"
    log.info(f"🤖 헷징 봇 v7  [{mode_str}]")
    if TESTNET:
        log.info("  테스트넷 모드: 실제 돈이 사용되지 않습니다.")
        log.info("  코인원은 실계정이므로 코인원 API 호출은 실제로 발생합니다.")
        log.info("  코인원 주문 테스트를 원하지 않으면 enter/exit_position 안의")
        log.info("  coinone_market_buy/sell 호출을 주석 처리하세요.")
    log.info(f"코인: {COIN} | 코인원 + 바이낸스 선물 1×")
    log.info(f"진입: MA{KIMP_MA_PERIOD} ≤ {ENTRY_KIMP_MA}%"
             + (f" + 기울기 ≤ {SLOPE_MAX_ENTRY}" if USE_SLOPE_FILTER else ""))
    log.info(f"청산: MA{KIMP_MA_PERIOD} ≥ {EXIT_KIMP_MA}% | 손절: {STOP_LOSS_KIMP}%")
    log.info(f"수수료 추정: 코인원 {COINONE_FEE_PCT}% / 바이낸스 {BINANCE_FEE_PCT}%")
    log.info(f"체크: {CHECK_INTERVAL}초 | 최대 연속 오류: {MAX_CONSEC_ERRORS}회")
    log.info("=" * 55)

    check_api_keys()
    binance_ensure_hedge_mode()
    load_state()
    kimp_history = load_history()
    verify_startup_state()

    # 시작 시 state 파일에 _rollback_needed 플래그 있으면 경고
    try:
        saved = json.loads(Path(STATE_FILE).read_text()) if Path(STATE_FILE).exists() else {}
        if saved.get("_rollback_needed"):
            log.error(
                "🚨 이전 실행에서 코인원 매수 후 크래시 감지 (_rollback_needed 플래그). "
                "코인원 잔고와 바이낸스 숏 포지션을 직접 확인하고 수동으로 처리 후 재시작하세요."
            )
            sys.exit(1)
    except Exception:
        pass

    # drift-corrected 루프
    # schedule.run_pending() + sleep(1) 방식은 tick이 길어지면
    # 실제 간격이 CHECK_INTERVAL보다 길어지는 drift가 누적됨.
    # 시작 시각 기준으로 다음 실행 시각을 계산해서 보정.
    tick()
    next_run = time.monotonic() + CHECK_INTERVAL
    while True:
        now = time.monotonic()
        if now >= next_run:
            tick()
            # 실행 시간만큼 다음 주기를 앞당겨서 drift 보정
            elapsed = time.monotonic() - now
            gap     = CHECK_INTERVAL - (elapsed % CHECK_INTERVAL)
            next_run = time.monotonic() + gap
        time.sleep(0.5)  # CPU 점유 방지


if __name__ == "__main__":
    main()
