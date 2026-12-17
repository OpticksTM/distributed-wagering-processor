"""Simula carteiras e apostas com dados fictícios na API local do desafio."""

import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4


def request(base, path, method="GET", payload=None, key=None):
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    if key:
        headers["Idempotency-Key"] = key
    body = json.dumps(payload).encode() if payload is not None else None
    req = Request(base + path, data=body, method=method, headers=headers)
    try:
        with urlopen(req, timeout=10) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)


def expect(status, expected, body):
    if status != expected:
        raise SystemExit(f"Esperado HTTP {expected}, recebido HTTP {status} {body}")
    return body


def open_wallet(base):
    status, body = request(base, "/wallets", "POST", {
        "playerId": str(uuid4()),
        "initialBalance": {"amount": "100.00", "currency": "BRL"},
    })
    return expect(status, 201, body)


def wager(wallet, amount, kind="BET", reference=None):
    payload = {
        "providerId": "terminal-demo",
        "externalTransactionId": str(uuid4()),
        "walletId": wallet["id"],
        "playerId": wallet["playerId"],
        "roundId": wallet["id"],
        "gameId": "demo-game",
        "kind": kind,
        "money": {"amount": amount, "currency": "BRL"},
    }
    if reference:
        payload["referenceExternalTransactionId"] = reference
    return payload


def submit(base, payload):
    key = f"{payload['providerId']}:{payload['externalTransactionId']}"
    return request(base, "/wagering/transactions", "POST", payload, key)


def verify_balance(base, wallet, amount, count):
    status, body = request(base, f"/wallets/{wallet['id']}/reconciliation", "POST")
    result = expect(status, 200, body)
    expected = (True, amount, amount, count)
    actual = (
        result["consistent"], result["storedBalance"]["amount"],
        result["calculatedBalance"]["amount"], result["checkedEntries"],
    )
    if actual != expected:
        raise SystemExit(f"Reconciliação inesperada {result}")
    print(f"  Reconciliação OK · saldo e ledger em R$ {amount} · {count} lançamentos")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url", help="URL base da API, por exemplo http://127.0.0.1:32782")
    base = parser.parse_args().url.rstrip("/")
    status, body = request(base, "/health/ready")
    expect(status, 200, body)

    wallet = open_wallet(base)
    print(f"Carteira fictícia {wallet['id']} · saldo inicial de R$ {wallet['balance']['amount']}")
    bet = wager(wallet, "25.00")
    status, body = submit(base, bet)
    first = expect(status, 201, body)
    status, body = submit(base, bet)
    replay = expect(status, 200, body)
    if not replay["idempotentReplay"] or replay["transactionId"] != first["transactionId"]:
        raise SystemExit(f"Replay inesperado {replay}")
    print(f"  Aposta de R$ 25.00 aprovada · saldo de R$ {first['balance']['amount']}")
    print(f"  Reenvio reconhecido como replay · saldo de R$ {replay['balance']['amount']}")
    status, body = submit(base, {**bet, "money": {"amount": "26.00", "currency": "BRL"}})
    expect(status, 409, body)
    print("  Mesma chave com valor diferente · HTTP 409")
    verify_balance(base, wallet, "75.00", 2)

    original = wager(wallet, "10.00")
    refund = wager(wallet, "10.00", "REFUND", original["externalTransactionId"])
    status, body = submit(base, refund)
    pending = expect(status, 202, body)
    print(f"  Estorno chegou antes da aposta · {pending['status']}")
    status, body = submit(base, original)
    expect(status, 201, body)
    deadline = monotonic() + 12
    state = pending["status"]
    while monotonic() < deadline:
        status, body = request(base, f"/wagering/transactions/{pending['transactionId']}")
        state = expect(status, 200, body)["status"]
        if state == "PROCESSED":
            print("  Aposta de referência aplicada · worker processou o estorno")
            break
        sleep(0.25)
    else:
        raise SystemExit(f"Estorno não liquidado dentro do prazo. Último estado {state}")
    verify_balance(base, wallet, "75.00", 4)

    hot = open_wallet(base)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(submit, base, wager(hot, "80.00")) for _ in range(2)]
        replies = dict(future.result() for future in futures)
    if set(replies) != {201, 422} or replies[422]["failureCode"] != "INSUFFICIENT_FUNDS":
        raise SystemExit(f"Resultado inesperado para as apostas concorrentes {replies}")
    print("Duas apostas simultâneas de R$ 80.00 em carteira de R$ 100.00")
    print("  Uma aprovada e uma rejeitada por saldo insuficiente")
    verify_balance(base, hot, "20.00", 2)

    status, body = request(base, f"/wallets/{wallet['id']}/ledger")
    ledger = expect(status, 200, body)["entries"]
    print("Extrato da primeira carteira, em ordem do lançamento mais recente")
    for row in ledger:
        print(f"  {row['direction']:6} R$ {row['money']['amount']} → saldo R$ {row['balanceAfter']['amount']}")


if __name__ == "__main__":
    main()
