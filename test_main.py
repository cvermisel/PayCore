import hashlib
import hmac
import json
import logging
from datetime import timedelta
from decimal import Decimal
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from fastapi.testclient import TestClient

import main

NOTIFICATION_SECRET = "test-yoomoney-secret"


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("MASTER_API_KEY", "test-api-key")
    monkeypatch.setenv("YOOMONEY_NOTIFICATION_SECRET", f" {NOTIFICATION_SECRET} ")
    monkeypatch.setenv("YOOMONEY_WALLET", "410000000000000")
    monkeypatch.setenv("WEBHOOK_SIGNING_SECRET", "test-signing-secret")
    monkeypatch.setenv("PUBLIC_BASE_URL", "https://pay.example")
    monkeypatch.delenv("DATABASE_URL", raising=False)
    with TestClient(main.app) as test_client:
        yield test_client


def create_invoice(client, **overrides):
    payload = {
        "project_name": "Demo",
        "external_user_id": "user-7",
        "title": "Подписка WorkScope Pro (30 дней)",
        "base_amount": 199,
    }
    payload.update(overrides)
    response = client.post(
        "/api/v1/invoices", headers={"X-Api-Key": "test-api-key"}, json=payload
    )
    assert response.status_code == 200
    return response.json()


def notification_fields(invoice_id="", amount="199.17", **overrides):
    fields = {
        "notification_type": "p2p-incoming",
        "operation_id": "test-operation-123",
        "amount": amount,
        "currency": "643",
        "datetime": "2027-01-01T00:00:00Z",
        "sender": "410000000000000",
        "codepro": "false",
        "label": invoice_id,
        "unaccepted": "false",
    }
    fields.update(overrides)
    return sign_notification(fields)


def sign_notification(fields):
    signature_payload = "&".join(
        fields.get(key, "")
        for key in (
            "notification_type",
            "operation_id",
            "amount",
            "currency",
            "datetime",
            "sender",
            "codepro",
        )
    )
    signature_payload += f"&{NOTIFICATION_SECRET}&{fields.get('label', '')}"
    fields["sha1_hash"] = hashlib.sha1(signature_payload.encode()).hexdigest()
    return fields


def send_notification(client, fields):
    return client.post("/webhook/yoomoney-official", data=fields)


def test_invoice_amounts_are_unique(client):
    first = create_invoice(client)
    second = create_invoice(client)
    assert Decimal(str(first["exact_amount"])) != Decimal(str(second["exact_amount"]))
    assert Decimal(str(first["exact_amount"])) - 199 in {
        Decimal(i) / 100 for i in range(1, 100)
    }


def test_yoomoney_notification_validates_sha1_signature(client):
    invoice = create_invoice(client)
    fields = notification_fields(invoice["invoice_id"], "1.00")
    response = send_notification(client, fields)
    assert response.status_code == 200
    status = client.get(f"/api/v1/invoices/{invoice['invoice_id']}/status")
    assert status.json()["status"] == "approved"

    fields["sha1_hash"] = "0" * 40
    assert send_notification(client, fields).status_code == 403


def test_yoomoney_notification_accepts_sign_field(client):
    invoice = create_invoice(client)
    fields = notification_fields(invoice["invoice_id"], "1.00")
    fields["sign"] = fields.pop("sha1_hash")
    response = send_notification(client, fields)
    assert response.status_code == 200
    status = client.get(f"/api/v1/invoices/{invoice['invoice_id']}/status")
    assert status.json()["status"] == "approved"


def test_yoomoney_notification_matches_by_amount_without_label(client):
    invoice = create_invoice(client)
    response = send_notification(
        client, notification_fields("unknown-invoice", str(invoice["exact_amount"]))
    )
    assert response.status_code == 200
    status = client.get(f"/api/v1/invoices/{invoice['invoice_id']}/status")
    assert status.json()["status"] == "approved"


def test_signed_empty_label_test_ping_returns_ok(client):
    response = send_notification(client, notification_fields())
    assert response.status_code == 200
    assert response.json() == {"ok": True}


def test_test_notification_returns_ok_without_approving_invoice(client, monkeypatch):
    invoice = create_invoice(client)
    fields = notification_fields(invoice["invoice_id"], str(invoice["exact_amount"]))
    fields["test_notification"] = "true"
    fields["sha1_hash"] = "not-a-real-signature"
    monkeypatch.delenv("YOOMONEY_NOTIFICATION_SECRET")

    response = send_notification(client, fields)

    assert response.status_code == 200
    status = client.get(f"/api/v1/invoices/{invoice['invoice_id']}/status")
    assert status.json()["status"] == "pending"


def test_missing_optional_notification_fields_are_empty_strings(client):
    fields = notification_fields()
    for name in ("sender", "codepro", "label"):
        fields.pop(name)
    response = send_notification(client, sign_notification(fields))
    assert response.status_code == 200


def test_invalid_signature_logs_diagnostics_without_secret(client, caplog):
    fields = notification_fields("PAY-LOGTEST", "123.45")
    computed_hash = fields["sha1_hash"]
    fields["sha1_hash"] = "invalid-signature"

    with caplog.at_level(logging.WARNING):
        response = send_notification(client, fields)

    assert response.status_code == 403
    assert "notification_type='p2p-incoming'" in caplog.text
    assert "label='PAY-LOGTEST'" in caplog.text
    assert "amount='123.45'" in caplog.text
    assert "received_sha1_hash='invalid-signature'" in caplog.text
    assert f"computed_sha1_hash='{computed_hash}'" in caplog.text
    assert "form_keys=" in caplog.text
    assert NOTIFICATION_SECRET not in caplog.text


@pytest.mark.parametrize(
    "held_fields", [{"codepro": "true"}, {"unaccepted": "true"}]
)
def test_held_payment_does_not_approve_invoice(client, held_fields):
    invoice = create_invoice(client)
    response = send_notification(
        client,
        notification_fields(
            invoice["invoice_id"], str(invoice["exact_amount"]), **held_fields
        ),
    )
    assert response.status_code == 200
    status = client.get(f"/api/v1/invoices/{invoice['invoice_id']}/status")
    assert status.json()["status"] == "pending"


def test_checkout_is_single_card_payment_with_expiration(client):
    invoice = create_invoice(client)
    response = client.get(f"/pay/{invoice['invoice_id']}")
    assert response.status_code == 200
    page = response.text
    assert "PayCore" in page
    assert "Подписка WorkScope Pro (30 дней)" in page
    assert "💳 Оплатить" in page
    assert "rgba(17,24,39,.78)" in page
    assert "backdrop-filter:blur(20px)" in page
    assert "linear-gradient(135deg,#3b82f6,#6366f1)" in page
    assert 'aria-label="МИР"' in page
    assert 'aria-label="Visa"' in page
    assert 'aria-label="Mastercard"' in page
    assert "Защищённое соединение ЮMoney" in page
    assert 'id="pay-button" class="primary" type="button"' in page
    assert "window.Telegram?.WebApp?.openLink(quickpayUrl)" in page
    assert "window.location.href=quickpayUrl" in page
    assert "Банковская карта" not in page
    assert "СБП" not in page
    assert "Телефон" not in page
    quickpay = urlparse(
        page.split('data-quickpay-url="', 1)[1]
        .split('"', 1)[0]
        .replace("&amp;", "&")
    )
    query = parse_qs(quickpay.query)
    assert quickpay.scheme == "https"
    assert quickpay.netloc == "yoomoney.ru"
    assert quickpay.path == "/quickpay/confirm"
    assert query["receiver"] == ["410000000000000"]
    assert query["quickpay-form"] == ["button"]
    assert query["paymentType"] == ["AC"]
    assert query["sum"] == [format(Decimal(invoice["exact_amount"]), ".2f")]
    assert query["label"] == [invoice["invoice_id"]]
    assert query["successURL"] == [
        f"https://pay.example/pay/{invoice['invoice_id']}"
    ]


def test_invoice_expires_after_30_minutes_and_cannot_be_paid(client):
    invoice = create_invoice(client)
    row = client.app.state.store.invoices[invoice["invoice_id"]]
    row["created_at"] -= timedelta(minutes=30, seconds=1)

    status = client.get(f"/api/v1/invoices/{invoice['invoice_id']}/status")
    assert status.json()["status"] == "expired"
    page = client.get(f"/pay/{invoice['invoice_id']}")
    assert "⌛ Время счёта истекло — создайте новый счёт в боте" in page.text
    assert "id=\"pay-button\"" not in page.text

    response = send_notification(
        client, notification_fields(invoice["invoice_id"], str(invoice["exact_amount"]))
    )
    assert response.status_code == 200
    assert client.app.state.store.invoices[invoice["invoice_id"]]["status"] == "expired"


def test_official_notification_delivers_signed_merchant_webhook(client, monkeypatch):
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
    invoice = create_invoice(client, webhook_url="https://merchant.example/webhook")
    response = send_notification(
        client, notification_fields(invoice["invoice_id"], str(invoice["exact_amount"]))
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
