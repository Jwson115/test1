"""
코인원 API 기능 검증 스크립트

테스트 항목:
    readonly   — API 연결, 잔고, 시세, 호가창 (돈 안 씀)
    buy_sell   — 최소 금액(5,000원) 실매수 → 실매도 사이클
    full_cycle — readonly + buy_sell 순서대로

실행:
    python3 test_coinone.py              # readonly만 (기본)
    python3 test_coinone.py buy_sell     # 실주문 포함
    python3 test_coinone.py full_cycle   # 전체

주의:
    buy_sell은 실계정 실거래입니다.
    5,000원 + 수수료(약 5원) 수준이지만 실제 체결됩니다.
"""

import os
import sys
import uuid
import time
import json
import json
import logging
import requests
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# ── 설정 ──────────────────────────────────────────────
COIN          = "BTC"
TEST_KRW      = 6000         # 최소 5000원 + 여유
RETRY_COUNT   = 5
RETRY_SEC     = 2.0

# API 키 직접 입력
COINONE_ACCESS = os.getenv("COINONE_ACCESS_KEY", "여기에_ACCESS_KEY")
COINONE_SECRET = os.getenv("COINONE_SECRET_KEY", "여기에_SECRET_KEY")

# ── 출력 헬퍼 ─────────────────────────────────────────
GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
RESET  = "\033[0m"

def ok(msg):      log.info(f"{GREEN}  ✅ {msg}{RESET}")
def fail(msg):    log.error(f"{RED}  ❌ {msg}{RESET}")
def warn(msg):    log.warning(f"{YELLOW}  ⚠️  {msg}{RESET}")
def section(name): log.info(f"\n{'='*50}\n  테스트: {name}\n{'='*50}")


# ══════════════════════════════════════════════════════
# 코인원 API
# ══════════════════════════════════════════════════════

def _coinone_headers(payload: dict) -> dict:
    """코인원 v2.1 공식 인증 — X-COINONE-PAYLOAD + X-COINONE-SIGNATURE."""
    import base64, hmac as _hmac, hashlib
    payload["access_token"] = COINONE_ACCESS
    payload["nonce"]        = str(uuid.uuid4())
    dumped    = json.dumps(payload).encode("utf-8")
    encoded   = base64.b64encode(dumped)
    signature = _hmac.new(
        COINONE_SECRET.encode("utf-8"),
        encoded,
        hashlib.sha512,
    ).hexdigest()
    return {
        "Content-type":        "application/json",
        "X-COINONE-PAYLOAD":   encoded,
        "X-COINONE-SIGNATURE": signature,
    }

def get_ticker(symbol: str) -> dict:
    r = requests.get(
        f"https://api.coinone.co.kr/public/v2/ticker_new/KRW/{symbol.upper()}",
        timeout=5,
    )
    r.raise_for_status()
    return r.json()["tickers"][0]

def get_orderbook(symbol: str) -> dict:
    r = requests.get(
        f"https://api.coinone.co.kr/public/v2/orderbook/KRW/{symbol.upper()}",
        params={"size": 5}, timeout=5,
    )
    r.raise_for_status()
    return r.json()

def get_balance(currency: str) -> float:
    """전체 잔고 조회 후 해당 currency 추출."""
    payload = {"access_token": COINONE_ACCESS}
    headers = _coinone_headers(payload)
    r = requests.post(
        "https://api.coinone.co.kr/v2.1/account/balance/all",
        headers=headers, timeout=5,
    )
    r.raise_for_status()
    data = r.json()
    if data.get("result") != "success":
        raise RuntimeError(f"잔고 조회 실패: {data}")
    for b in data["balances"]:
        if b["currency"].upper() == currency.upper():
            return float(b["available"])
    return 0.0

def get_balance_with_retry(currency: str, expected_min: float) -> float:
    for attempt in range(1, RETRY_COUNT + 1):
        bal = get_balance(currency)
        if bal >= expected_min:
            return bal
        log.info(f"  잔고 대기 {attempt}/{RETRY_COUNT}: {bal:.8f} (목표 ≥{expected_min:.8f})")
        time.sleep(RETRY_SEC)
    return get_balance(currency)

def market_buy(symbol: str, krw_amount: float) -> dict:
    payload = {
        "target_currency": symbol.upper(), "quote_currency": "KRW",
        "type": "MARKET", "amount": str(krw_amount), "side": "BUY",
    }
    headers = _coinone_headers(payload)
    r = requests.post(
        "https://api.coinone.co.kr/v2.1/order",
        headers=headers, timeout=10,
    )
    r.raise_for_status()
    data = r.json()
    if data.get("result") != "success":
        raise RuntimeError(f"매수 실패: {data}")
    return data

def market_sell(symbol: str, qty: float) -> dict:
    payload = {
        "target_currency": symbol.upper(), "quote_currency": "KRW",
        "type": "MARKET", "qty": str(qty), "side": "SELL",
    }
    headers = _coinone_headers(payload)
    r = requests.post(
        "https://api.coinone.co.kr/v2.1/order",
        headers=headers, timeout=10,
    )
    r.raise_for_status()
    data = r.json()
    if data.get("result") != "success":
        raise RuntimeError(f"매도 실패: {data}")
    return data


# ══════════════════════════════════════════════════════
# 테스트 함수
# ══════════════════════════════════════════════════════

def test_readonly(dummy=None) -> bool:
    section("readonly — 연결 / 잔고 / 시세 / 호가창 (실주문 없음)")
    all_ok = True
    try:
        # 1. 시세 조회
        ticker = get_ticker(COIN)
        price  = float(ticker["last"])
        ok(f"시세 조회 | {COIN}/KRW: {price:,.0f}원")
        ok(f"  24h 고가: {float(ticker['high']):,.0f} | 저가: {float(ticker['low']):,.0f} | 거래량: {float(ticker['volume']):.4f}")
    except Exception as e:
        fail(f"시세 조회 실패: {e}")
        all_ok = False

    try:
        # 2. 호가창 조회 + mid price 계산
        ob       = get_orderbook(COIN)
        best_ask = float(ob["asks"][0]["price"])
        best_bid = float(ob["bids"][0]["price"])
        mid      = (best_ask + best_bid) / 2
        spread   = best_ask - best_bid
        ok(f"호가창 | ask: {best_ask:,.0f} | bid: {best_bid:,.0f} | mid: {mid:,.0f} | spread: {spread:,.0f}원")
    except Exception as e:
        fail(f"호가창 조회 실패: {e}")
        all_ok = False

    try:
        # 3. KRW 잔고
        krw = get_balance("KRW")
        ok(f"KRW 잔고: {krw:,.0f}원")
        if krw < TEST_KRW:
            warn(f"잔고({krw:,.0f}원)가 테스트 금액({TEST_KRW:,}원)보다 적음 — buy_sell 테스트 불가")
    except Exception as e:
        fail(f"KRW 잔고 조회 실패: {e}")
        all_ok = False

    try:
        # 4. BTC 잔고
        btc = get_balance(COIN)
        ok(f"{COIN} 잔고: {btc:.8f}")
    except Exception as e:
        fail(f"{COIN} 잔고 조회 실패: {e}")
        all_ok = False

    return all_ok


def test_buy_sell(dummy=None) -> bool:
    section(f"buy_sell — 실매수({TEST_KRW:,}원) → 실매도 사이클 ⚠️  실거래")
    warn("실계정 실거래 테스트입니다. 계속하려면 Enter, 취소는 Ctrl+C")
    try:
        input()
    except KeyboardInterrupt:
        warn("취소됨")
        return False

    try:
        # 1. 매수 전 잔고 스냅샷
        krw_before = get_balance("KRW")
        btc_before = get_balance(COIN)
        ok(f"매수 전 | KRW: {krw_before:,.0f}원 | {COIN}: {btc_before:.8f}")

        if krw_before < TEST_KRW:
            fail(f"KRW 잔고 부족: {krw_before:,.0f}원 < {TEST_KRW:,}원")
            return False

        # 2. 시장가 매수
        log.info(f"  시장가 매수 시도: {TEST_KRW:,}원")
        buy_result = market_buy(COIN, TEST_KRW)
        ok(f"매수 주문 제출 | result: {buy_result.get('result')}")

        # 3. 잔고 폴링 (체결 대기)
        btc_after = get_balance_with_retry(COIN, btc_before + 1e-8)
        btc_bought = round(btc_after - btc_before, 8)

        if btc_bought <= 0:
            fail(f"매수 후 잔고 증가 없음 (전: {btc_before:.8f} → 후: {btc_after:.8f})")
            return False

        # 4. 체결 수량 및 실제 체결가 계산
        krw_after   = get_balance("KRW")
        krw_spent   = krw_before - krw_after
        avg_price   = krw_spent / btc_bought if btc_bought > 0 else 0
        ok(f"매수 체결 | 수량: {btc_bought:.8f} {COIN} | 사용금: {krw_spent:,.0f}원 | 평균가: {avg_price:,.0f}원")

        # 슬리피지 확인
        ticker    = get_ticker(COIN)
        last_price = float(ticker["last"])
        slip_pct  = (avg_price - last_price) / last_price * 100
        if abs(slip_pct) > 0.1:
            warn(f"슬리피지: {slip_pct:+.3f}% (last price 대비)")
        else:
            ok(f"슬리피지 정상: {slip_pct:+.3f}%")

        # 5. 즉시 시장가 매도
        log.info(f"  시장가 매도 시도: {btc_bought:.8f} {COIN}")
        sell_result = market_sell(COIN, btc_bought)
        ok(f"매도 주문 제출 | result: {sell_result.get('result')}")

        # 6. 매도 후 잔고 확인
        time.sleep(RETRY_SEC)
        btc_final = get_balance(COIN)
        krw_final = get_balance("KRW")
        btc_sold  = btc_after - btc_final
        krw_recv  = krw_final - krw_after

        ok(f"매도 체결 | 수량: {btc_sold:.8f} {COIN} | 수령금: {krw_recv:,.0f}원")

        # 7. 전체 손익 (수수료 포함)
        net = krw_final - krw_before
        ok(f"왕복 손익: {net:+,.0f}원 (수수료 포함)")
        if btc_sold < btc_bought * 0.99:
            warn(f"매도 미완료 의심 — 매수: {btc_bought:.8f}, 매도: {btc_sold:.8f}")
        else:
            ok("매수/매도 수량 일치 확인")

        return True

    except KeyboardInterrupt:
        warn("테스트 중단 — BTC 잔고 확인 후 수동 매도 필요할 수 있음")
        return False
    except Exception as e:
        fail(f"예외: {e}")
        return False


def test_full_cycle(dummy=None) -> bool:
    section("full_cycle — readonly + buy_sell 순서대로")
    r1 = test_readonly()
    r2 = test_buy_sell()
    if r1 and r2:
        ok("전체 사이클 완료")
    return r1 and r2


# ══════════════════════════════════════════════════════
# 실행기
# ══════════════════════════════════════════════════════

TESTS = {
    "readonly":   test_readonly,
    "buy_sell":   test_buy_sell,
    "full_cycle": test_full_cycle,
}

DEFAULT = ["readonly"]   # 기본은 읽기 전용만


def run(names: list[str]):
    results = {}
    for name in names:
        fn = TESTS.get(name)
        if fn is None:
            warn(f"알 수 없는 테스트: {name} | 사용 가능: {list(TESTS.keys())}")
            results[name] = None
            continue
        try:
            results[name] = fn()
        except Exception as e:
            fail(f"{name} 예외: {e}")
            results[name] = False

    log.info(f"\n{'='*50}\n  결과 요약\n{'='*50}")
    passed = sum(1 for v in results.values() if v is True)
    failed = sum(1 for v in results.values() if v is False)
    for name, result in results.items():
        icon = "✅" if result else ("❌" if result is False else "⚠️")
        log.info(f"  {icon}  {name}")
    log.info(f"\n  통과: {passed} / 실패: {failed} / 전체: {len(results)}")

    if failed > 0:
        sys.exit(1)


def main():
    if not COINONE_ACCESS or COINONE_ACCESS == "여기에_ACCESS_KEY":
        fail("COINONE_ACCESS_KEY가 설정되지 않음")
        log.info("  파일 상단 COINONE_ACCESS / COINONE_SECRET에 키를 직접 입력하거나")
        log.info("  .env 파일에 COINONE_ACCESS_KEY / COINONE_SECRET_KEY를 설정하세요")
        sys.exit(1)

    requested = sys.argv[1:] if len(sys.argv) > 1 else DEFAULT
    unknown   = [n for n in requested if n not in TESTS]
    if unknown:
        fail(f"알 수 없는 테스트: {unknown}")
        log.info(f"사용 가능: {list(TESTS.keys())}")
        sys.exit(1)

    run(requested)


if __name__ == "__main__":
    main()
