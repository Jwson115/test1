"""
바이낸스 선물 테스트넷 기능 검증 스크립트
testnet.binancefuture.com API 키 필요

실행:
    python test_binance.py              # 전체 테스트
    python test_binance.py hedge_mode   # 특정 테스트만
    python test_binance.py short_open short_close

테스트 항목:
    connectivity   — 테스트넷 연결 + 잔고 확인
    hedge_mode     — Hedge Mode 확인/설정
    leverage       — 레버리지 설정
    floor_qty      — LOT_SIZE 단위 내림 계산
    short_open     — 숏 진입 + 체결 검증
    short_close    — 숏 청산 + 잔존 포지션 확인
    full_cycle     — 진입 → 청산 전체 사이클
"""

import os
import sys
import math
import time
import json
import logging
from dotenv import load_dotenv
from binance.client import Client
from binance.enums import *
from binance.exceptions import BinanceAPIException



load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# ── 설정 ──────────────────────────────────────────────
SYMBOL       = "BTCUSDT"
TEST_QTY_USD = 100          # 테스트 주문 금액 (USDT) — 작게 설정
LEVERAGE     = 1

TESTNET_API    = "rRuNNKciOUMPs0UplA2QMMpjXP3nCLzXy5KcPNz4jED2zSaGLaEZhWdxqKN9OyW1"
TESTNET_SECRET = "CB9c7VCWWoLkd5sy65Ze6c4D9tBvD0njR6E0dMlJtiFbDvVofV0E4G9wGtKVMwYj"



# ── 색상 출력 헬퍼 ────────────────────────────────────
GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
RESET  = "\033[0m"

def ok(msg):   log.info(f"{GREEN}  ✅ {msg}{RESET}")
def fail(msg): log.error(f"{RED}  ❌ {msg}{RESET}")
def warn(msg): log.warning(f"{YELLOW}  ⚠️  {msg}{RESET}")
def section(name): log.info(f"\n{'='*50}\n  테스트: {name}\n{'='*50}")

# ══════════════════════════════════════════════════════
# 클라이언트 초기화
# ══════════════════════════════════════════════════════

def make_client() -> Client:
    if not TESTNET_API or not TESTNET_SECRET:
        fail(".env에 BINANCE_TESTNET_API_KEY / BINANCE_TESTNET_SECRET_KEY 없음")
        sys.exit(1)

    client = Client(TESTNET_API, TESTNET_SECRET, testnet=True)
    # 선물 테스트넷 URL 교체 (python-binance의 testnet=True는 spot 기준)
    client.FUTURES_URL = "https://testnet.binancefuture.com/fapi"
    return client

# ══════════════════════════════════════════════════════
# 유틸
# ══════════════════════════════════════════════════════

def get_lot_size(client: Client, symbol: str) -> tuple[float, int]:
    """LOT_SIZE stepSize와 소수점 자리수 반환."""
    info = client.futures_exchange_info()
    for s in info["symbols"]:
        if s["symbol"] == symbol:
            for f in s["filters"]:
                if f["filterType"] == "LOT_SIZE":
                    step      = float(f["stepSize"])
                    precision = len(str(step).rstrip("0").split(".")[-1])
                    return step, precision
    raise RuntimeError(f"LOT_SIZE 필터를 찾을 수 없음: {symbol}")

def floor_qty(qty: float, step: float, precision: int) -> str:
    floored = math.floor(qty / step) * step
    return f"{floored:.{precision}f}"

def get_short_qty(client: Client, symbol: str) -> float:
    for p in client.futures_position_information(symbol=symbol):
        if p["positionSide"] == "SHORT":
            return abs(float(p["positionAmt"]))
    return 0.0

def get_futures_balance(client: Client, asset: str = "USDT") -> float:
    for b in client.futures_account_balance():
        if b["asset"] == asset:
            return float(b["availableBalance"])
    return 0.0

# ══════════════════════════════════════════════════════
# 테스트 함수들
# ══════════════════════════════════════════════════════

def test_connectivity(client: Client) -> bool:
    section("connectivity — 연결 및 잔고 확인")
    try:
        # 서버 시간
        server_time = client.futures_time()
        ok(f"서버 연결 성공 | 서버 시각: {server_time['serverTime']}")

        # USDT 잔고
        bal = get_futures_balance(client, "USDT")
        ok(f"USDT 잔고: {bal:,.2f}")
        if bal < TEST_QTY_USD:
            warn(f"잔고({bal:.2f})가 테스트 주문금({TEST_QTY_USD})보다 적음")

        # 현재가
        ticker = client.futures_symbol_ticker(symbol=SYMBOL)
        price  = float(ticker["price"])
        ok(f"현재가: ${price:,.2f}")
        return True

    except BinanceAPIException as e:
        fail(f"연결 실패: {e.status_code} — {e.message}")
        return False
    except Exception as e:
        fail(f"예외: {e}")
        return False


def test_hedge_mode(client: Client) -> bool:
    section("hedge_mode — Hedge Mode 확인/설정")
    try:
        result   = client.futures_get_position_mode()
        is_hedge = result.get("dualSidePosition", False)
        ok(f"현재 포지션 모드: {'Hedge Mode' if is_hedge else 'One-way Mode'}")

        if not is_hedge:
            warn("One-way Mode → Hedge Mode로 전환 시도")
            # 기존 포지션 있으면 전환 불가
            positions = client.futures_position_information()
            open_pos  = [p for p in positions if abs(float(p.get("positionAmt", 0))) > 0]
            if open_pos:
                fail(f"기존 포지션 있어 모드 변경 불가: {[p['symbol'] for p in open_pos]}")
                return False
            client.futures_change_position_mode(dualSidePosition=True)
            result2 = client.futures_get_position_mode()
            if result2.get("dualSidePosition"):
                ok("Hedge Mode 전환 성공")
            else:
                fail("Hedge Mode 전환 실패")
                return False
        else:
            ok("이미 Hedge Mode — 변경 불필요")
        return True

    except BinanceAPIException as e:
        fail(f"API 오류: {e.status_code} — {e.message}")
        return False
    except Exception as e:
        fail(f"예외: {e}")
        return False


def test_leverage(client: Client) -> bool:
    section("leverage — 레버리지 설정")
    try:
        result = client.futures_change_leverage(symbol=SYMBOL, leverage=LEVERAGE)
        ok(f"레버리지 설정 완료: {result['leverage']}× (심볼: {result['symbol']})")

        # 현재 레버리지 확인
        positions = client.futures_position_information(symbol=SYMBOL)
        for p in positions:
            if p["positionSide"] == "SHORT":
                lev = int(p.get("leverage", 0))
                if lev == LEVERAGE:
                    ok(f"레버리지 검증 완료: SHORT 포지션 {lev}×")
                else:
                    warn(f"레버리지 불일치 — 설정: {LEVERAGE}×, 실제: {lev}×")
        return True

    except BinanceAPIException as e:
        fail(f"API 오류: {e.status_code} — {e.message}")
        return False
    except Exception as e:
        fail(f"예외: {e}")
        return False


def test_floor_qty(client: Client) -> bool:
    section("floor_qty — LOT_SIZE 수량 계산")
    try:
        step, precision = get_lot_size(client, SYMBOL)
        ok(f"LOT_SIZE stepSize: {step} | precision: {precision}")

        # 테스트 케이스
        price    = float(client.futures_symbol_ticker(symbol=SYMBOL)["price"])
        raw_qty  = TEST_QTY_USD / price
        qty_str  = floor_qty(raw_qty, step, precision)
        qty_f    = float(qty_str)

        ok(f"원시 수량: {raw_qty:.8f}")
        ok(f"내림 수량: {qty_str}")

        if qty_f <= 0:
            fail(f"내림 후 수량이 0 이하 — TEST_QTY_USD({TEST_QTY_USD})를 늘려야 함")
            return False

        ok(f"수량 유효: {qty_f} > 0")

        # 0 케이스 테스트 (최소 단위보다 작은 값)
        tiny_qty = floor_qty(step * 0.1, step, precision)
        if float(tiny_qty) <= 0:
            ok(f"최소 단위 미만 수량 → 0으로 내림 확인됨 ({tiny_qty})")
        return True

    except Exception as e:
        fail(f"예외: {e}")
        return False


def test_short_open(client: Client) -> bool:
    section("short_open — 숏 진입 + 체결 검증")
    try:
        price        = float(client.futures_symbol_ticker(symbol=SYMBOL)["price"])
        step, prec   = get_lot_size(client, SYMBOL)
        raw_qty      = TEST_QTY_USD / price
        qty_str      = floor_qty(raw_qty, step, prec)

        if float(qty_str) <= 0:
            fail(f"주문 수량 0 — TEST_QTY_USD를 늘리세요 (현재 {TEST_QTY_USD} USDT)")
            return False

        log.info(f"  숏 진입 시도: {qty_str} {SYMBOL} (약 ${TEST_QTY_USD})")

        order = client.futures_create_order(
            symbol=SYMBOL,
            side=SIDE_SELL,
            type=ORDER_TYPE_MARKET,
            quantity=qty_str,
            positionSide="SHORT",
        )

        # ── 주문 응답 검증 ──────────────────────────────
        order_id    = order.get("orderId")
        status      = order.get("status")
        exec_qty    = float(order.get("executedQty", 0))
        avg_price   = float(order.get("avgPrice", 0))
        cum_quote   = float(order.get("cumQuote", 0))

        ok(f"주문 제출 성공 | orderId: {order_id} | status: {status}")
        ok(f"체결 수량: {exec_qty} (요청: {qty_str})")
        ok(f"평균 체결가: ${avg_price:,.2f}")
        ok(f"총 체결 금액: ${cum_quote:,.4f}")

        # 부분체결 확인
        requested = float(qty_str)
        if exec_qty < requested * 0.995:
            warn(f"부분체결 의심 — 요청: {requested}, 체결: {exec_qty}")
        else:
            ok("완전 체결 확인")

        # 상태가 FILLED인지 확인
        if status != "FILLED":
            warn(f"상태가 FILLED가 아님: {status}")

        # 포지션 수량 재확인
        time.sleep(1)
        actual = get_short_qty(client, SYMBOL)
        ok(f"포지션 확인: {actual} SHORT")

        diff_pct = abs(actual - exec_qty) / exec_qty * 100 if exec_qty > 0 else 100
        if diff_pct > 0.5:
            warn(f"체결 수량 vs 포지션 불일치: {diff_pct:.2f}%")
        else:
            ok(f"수량 일치 확인 (차이: {diff_pct:.3f}%)")

        return True

    except BinanceAPIException as e:
        fail(f"API 오류: {e.status_code} — {e.message}")
        log.error(f"  응답: {e.response.text if hasattr(e, 'response') else 'N/A'}")
        return False
    except Exception as e:
        fail(f"예외: {e}")
        return False


def test_short_close(client: Client) -> bool:
    section("short_close — 숏 청산 + 잔존 포지션 확인")
    try:
        current_short = get_short_qty(client, SYMBOL)
        if current_short <= 0:
            warn("청산할 숏 포지션 없음 — short_open 먼저 실행하세요")
            return False

        step, prec = get_lot_size(client, SYMBOL)
        qty_str    = floor_qty(current_short, step, prec)

        if float(qty_str) <= 0:
            fail(f"청산 수량이 LOT_SIZE보다 작음: {current_short}")
            return False

        log.info(f"  숏 청산 시도: {qty_str} (보유: {current_short})")

        order = client.futures_create_order(
            symbol=SYMBOL,
            side=SIDE_BUY,
            type=ORDER_TYPE_MARKET,
            quantity=qty_str,
            positionSide="SHORT",
            # reduceOnly 제거 — Hedge Mode에서 사용 불가
        )

        order_id  = order.get("orderId")
        status    = order.get("status")
        exec_qty  = float(order.get("executedQty", 0))
        avg_price = float(order.get("avgPrice", 0))

        ok(f"청산 주문 제출 | orderId: {order_id} | status: {status}")
        ok(f"체결 수량: {exec_qty} | 평균가: ${avg_price:,.2f}")

        if status != "FILLED":
            warn(f"상태 FILLED 아님: {status}")

        # 잔존 포지션 확인
        time.sleep(1)
        residual = get_short_qty(client, SYMBOL)
        THRESHOLD = 1e-5

        if residual <= THRESHOLD:
            ok(f"청산 완료 — 잔존 포지션: {residual} (임계값 이하)")
        else:
            fail(f"부분청산 의심 — 잔존: {residual} (임계값 {THRESHOLD} 초과)")
            return False

        return True

    except BinanceAPIException as e:
        fail(f"API 오류: {e.status_code} — {e.message}")
        return False
    except Exception as e:
        fail(f"예외: {e}")
        return False


def test_full_cycle(client: Client) -> bool:
    section("full_cycle — 진입 → 청산 전체 사이클")
    log.info("  (이 테스트는 short_open + short_close를 순서대로 실행합니다)")

    open_ok  = test_short_open(client)
    if not open_ok:
        fail("진입 실패 — 청산 건너뜀")
        return False

    log.info("  2초 대기 후 청산...")
    time.sleep(2)

    close_ok = test_short_close(client)
    if close_ok:
        ok("전체 사이클 완료")
    else:
        fail("청산 실패 — 포지션 수동 확인 필요")
    return close_ok


# ══════════════════════════════════════════════════════
# 테스트 실행기
# ══════════════════════════════════════════════════════

TESTS = {
    "connectivity": test_connectivity,
    "hedge_mode":   test_hedge_mode,
    "leverage":     test_leverage,
    "floor_qty":    test_floor_qty,
    "short_open":   test_short_open,
    "short_close":  test_short_close,
    "full_cycle":   test_full_cycle,
}

# short_open/close는 전체 실행 시 full_cycle로 대체
DEFAULT_ORDER = [
    "connectivity",
    "hedge_mode",
    "leverage",
    "floor_qty",
    "full_cycle",
]


def run(names: list[str], client: Client):
    results = {}
    for name in names:
        fn = TESTS.get(name)
        if fn is None:
            warn(f"알 수 없는 테스트: {name}")
            results[name] = None
            continue
        try:
            results[name] = fn(client)
        except Exception as e:
            fail(f"{name} 예외: {e}")
            results[name] = False

    # 결과 요약
    log.info(f"\n{'='*50}")
    log.info("  결과 요약")
    log.info(f"{'='*50}")
    passed = sum(1 for v in results.values() if v is True)
    failed = sum(1 for v in results.values() if v is False)
    for name, result in results.items():
        icon = "✅" if result else ("❌" if result is False else "⚠️")
        log.info(f"  {icon}  {name}")
    log.info(f"\n  통과: {passed} / 실패: {failed} / 전체: {len(results)}")

    if failed > 0:
        sys.exit(1)


def main():
    client = make_client()

    if len(sys.argv) > 1:
        # 명령줄 인자로 특정 테스트 지정
        requested = sys.argv[1:]
        unknown   = [n for n in requested if n not in TESTS]
        if unknown:
            log.error(f"알 수 없는 테스트: {unknown}")
            log.info(f"사용 가능: {list(TESTS.keys())}")
            sys.exit(1)
        run(requested, client)
    else:
        # 기본 순서로 전체 실행
        run(DEFAULT_ORDER, client)


if __name__ == "__main__":
    main()
