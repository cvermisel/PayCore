import hashlib
import hmac
import json
from decimal import Decimal

import httpx
import pytest
from fastapi.testclient import TestClient

import main


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("MASTER_API_KEY", "test-api-key")
    monkeypatch.setenv("PUSH_WEBHOOK_SECRET", "test-push-secret")
    monkeypatch.setenv("WEBHOOK_SIGNING_SECRET", "test-signing-secret")
    monkeypatch.delenv("DATABASE_URL", raising=False)
    with TestClient(main.app) as test_client:
        yield test_client


def create_invoice(client, **overrides):
    payload = {
        "project_name": "Demo",
        "external_user_id": "user-7",
        "title": "Order",
        "base_amount": 199,
    }
    payload.update(overrides)
    response = client.post(
        "/api/v1/invoices", headers={"X-Api-Key": "test-api-key"}, json=payload
    )
    assert response.status_code == 200
    return response.json()


def test_invoice_amounts_are_unique(client):
    first = create_invoice(client)
    second = create_invoice(client)
    assert Decimal(str(first["exact_amount"])) != Decimal(str(second["exact_amount"]))
    assert Decimal(str(first["exact_amount"])) - 199 in {
        Decimal(i) / 100 for i in range(1, 100)
    }


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Поступление 199.17 RUB", Decimal("199.17")),
        ("Зачислено 1 299,17 ₽", Decimal("1299.17")),
        ("No amount here", None),
    ],
)
def test_yoomoney_push_amount_parsing(text, expected):
    assert main.parse_push_amount(text) == expected


def test_status_polling_approves_matching_invoice(client):
    invoice = create_invoice(client)
    push = client.post(
        "/webhook/yoomoney-push",
        headers={"X-Push-Secret": "test-push-secret"},
        json={"text": f"Поступление {invoice['exact_amount']} ₽"},
    )
    assert push.status_code == 200
    status = client.get(f"/api/v1/invoices/{invoice['invoice_id']}/status")
    assert status.json()["status"] == "approved"


@pytest.mark.parametrize(
    "location", ["query", "json", "form", "webhook_header", "push_header"]
)
def test_push_accepts_secret_from_any_supported_location(client, location):
    invoice = create_invoice(client)
    text = f"Поступление {invoice['exact_amount']} ₽"
    url = "/webhook/yoomoney-push"
    if location == "query":
        response = client.post(
            url, params={"secret": "test-push-secret"}, json={"text": text}
        )
    elif location == "json":
        response = client.post(
            url, json={"secret": "test-push-secret", "text": text}
        )
    elif location == "form":
        response = client.post(
            url, data={"secret": "test-push-secret", "text": text}
        )
    else:
        header_name = (
            "X-Webhook-Secret" if location == "webhook_header" else "X-Push-Secret"
        )
        response = client.post(
            url, headers={header_name: "test-push-secret"}, json={"text": text}
        )
    assert response.status_code == 200
    assert response.json()["invoice_id"] == invoice["invoice_id"]


def test_push_delivers_signed_webhook(client, monkeypatch):
    delivered = {}

    class FakeAsyncClient:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def post(self, url, *, content, headers):
            delivered.update(url=url, body=content, headers=headers)
            return httpx.Response(200, request=httpx.Request("POST", url))

    monkeypatch.setattr(main.httpx, "AsyncClient", FakeAsyncClient)
    invoice = create_invoice(
        client, webhook_url="https://merchant.example/webhook"
    )
    response = client.post(
        "/webhook/yoomoney-push",
        headers={"X-Push-Secret": "test-push-secret"},
        json={"text": f"Поступление {invoice['exact_amount']} ₽"},
    )
    assert response.status_code == 200
    payload = json.loads(delivered["body"])
    expected = hmac.new(
        b"test-signing-secret", delivered["body"], hashlib.sha256
    ).hexdigest()
    assert payload["invoice_id"] == invoice["invoice_id"]
    assert payload["exact_amount"] == invoice["exact_amount"]
    assert payload["status"] == "approved"
    assert delivered["url"] == "https://merchant.example/webhook"
    assert delivered["headers"]["X-PayCore-Signature"] == f"sha256={expected}"
