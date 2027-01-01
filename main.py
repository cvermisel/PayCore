import asyncio
import hashlib
import hmac
import html
import json
import logging
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Optional
from urllib.parse import parse_qs, urlencode

import asyncpg
import httpx
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)
INVOICE_TTL = timedelta(minutes=30)
AMOUNT_RESERVATION_TTL = INVOICE_TTL


class InvoiceInput(BaseModel):
    project_name: str = Field(min_length=1, max_length=200)
    external_user_id: str = Field(min_length=1, max_length=200)
    title: str = Field(min_length=1, max_length=500)
    base_amount: int = Field(gt=0, le=99_999_999)
    webhook_url: Optional[str] = None


def _invoice_id() -> str:
    return f"PAY-{secrets.token_hex(4).upper()}"


def _new_amounts(base_amount: int, occupied: set[Decimal]) -> list[Decimal]:
    candidates = [
        Decimal(base_amount) + Decimal(kopecks) / Decimal(100)
        for kopecks in range(1, 100)
    ]
    secrets.SystemRandom().shuffle(candidates)
    return [amount for amount in candidates if amount not in occupied]


class MemoryStore:
    def __init__(self) -> None:
        self.invoices: dict[str, dict[str, Any]] = {}
        self.lock = asyncio.Lock()

    async def create_invoice(self, data: InvoiceInput) -> dict[str, Any]:
        async with self.lock:
            now = datetime.now(timezone.utc)
            occupied = set()
            for row in self.invoices.values():
                if row["status"] == "pending" and row["created_at"] <= now - INVOICE_TTL:
                    row["status"] = "expired"
                elif (
                    row["status"] == "pending"
                    and row["created_at"] > now - AMOUNT_RESERVATION_TTL
                ):
                    occupied.add(row["exact_amount"])
            amounts = _new_amounts(data.base_amount, occupied)
            if not amounts:
                raise HTTPException(status_code=409, detail="No unique amounts available")
            invoice_id = _invoice_id()
            while invoice_id in self.invoices:
                invoice_id = _invoice_id()
            row = data.model_dump()
            row.update(
                invoice_id=invoice_id,
                exact_amount=amounts[0],
                status="pending",
                created_at=now,
            )
            self.invoices[invoice_id] = row
            return row.copy()

    async def get_status(self, invoice_id: str) -> Optional[dict[str, Any]]:
        async with self.lock:
            row = self.invoices.get(invoice_id)
            if row is None:
                return None
            if row["status"] == "pending" and row["created_at"] <= datetime.now(
                timezone.utc
            ) - INVOICE_TTL:
                row["status"] = "expired"
            return row.copy()

    async def approve_payment(
        self, label: str, amount: Decimal
    ) -> Optional[dict[str, Any]]:
        async with self.lock:
            now = datetime.now(timezone.utc)
            for row in self.invoices.values():
                if row["status"] == "pending" and row["created_at"] <= now - INVOICE_TTL:
                    row["status"] = "expired"
            matches = [
                row
                for row in self.invoices.values()
                if row["status"] == "pending"
                and row["created_at"] > now - INVOICE_TTL
                and (row["invoice_id"] == label or row["exact_amount"] == amount)
            ]
            if matches:
                matches.sort(key=lambda row: row["invoice_id"] != label)
                matches[0]["status"] = "approved"
                return matches[0].copy()
            return None


class PostgresStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    async def create_invoice(self, data: InvoiceInput) -> dict[str, Any]:
        async with self.pool.acquire() as connection:
            async with connection.transaction():
                # Serialize allocation so concurrent requests cannot reserve the same amount.
                await connection.execute("SELECT pg_advisory_xact_lock(1346457923)")
                await connection.execute(
                    """
                    UPDATE invoices SET status = 'expired'
                    WHERE status = 'pending'
                      AND created_at <= now() - interval '30 minutes'
                    """
                )
                occupied_rows = await connection.fetch(
                    """
                    SELECT exact_amount FROM invoices
                    WHERE status = 'pending'
                      AND created_at > now() - interval '30 minutes'
                    """
                )
                occupied = {Decimal(row["exact_amount"]) for row in occupied_rows}
                amounts = _new_amounts(data.base_amount, occupied)
                if not amounts:
                    raise HTTPException(
                        status_code=409, detail="No unique amounts available"
                    )
                for _ in range(5):
                    invoice_id = _invoice_id()
                    row = await connection.fetchrow(
                        """
                        INSERT INTO invoices
                            (invoice_id, project_name, external_user_id, title,
                             base_amount, exact_amount, status, webhook_url)
                        VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7)
                        ON CONFLICT (invoice_id) DO NOTHING
                        RETURNING *
                        """,
                        invoice_id,
                        data.project_name,
                        data.external_user_id,
                        data.title,
                        data.base_amount,
                        amounts[0],
                        data.webhook_url,
                    )
                    if row is not None:
                        return dict(row)
                raise HTTPException(status_code=503, detail="Could not allocate invoice ID")

    async def get_status(self, invoice_id: str) -> Optional[dict[str, Any]]:
        async with self.pool.acquire() as connection:
            await connection.execute(
                """
                UPDATE invoices SET status = 'expired'
                WHERE invoice_id = $1 AND status = 'pending'
                  AND created_at <= now() - interval '30 minutes'
                """,
                invoice_id,
            )
            row = await connection.fetchrow(
                "SELECT * FROM invoices WHERE invoice_id = $1", invoice_id
            )
            return dict(row) if row else None

    async def approve_payment(
        self, label: str, amount: Decimal
    ) -> Optional[dict[str, Any]]:
        async with self.pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute(
                    """
                    UPDATE invoices SET status = 'expired'
                    WHERE status = 'pending'
                      AND created_at <= now() - interval '30 minutes'
                    """
                )
                row = await connection.fetchrow(
                    """
                    UPDATE invoices SET status = 'approved'
                    WHERE invoice_id = (
                        SELECT invoice_id FROM invoices
                        WHERE status = 'pending'
                          AND created_at > now() - interval '30 minutes'
                          AND (invoice_id = $1 OR exact_amount = $2)
                        ORDER BY (invoice_id = $1) DESC, created_at
                        LIMIT 1
                        FOR UPDATE SKIP LOCKED
                    )
                    RETURNING *
                    """,
                    label,
                    amount,
                )
                return dict(row) if row else None


async def _deliver_webhook(invoice: dict[str, Any]) -> None:
    webhook_url = invoice.get("webhook_url")
    if not webhook_url:
        return
    signing_secret = os.getenv("WEBHOOK_SIGNING_SECRET", "")
    if not signing_secret:
        raise RuntimeError("WEBHOOK_SIGNING_SECRET is required for invoice webhooks")
    payload = {
        "invoice_id": invoice["invoice_id"],
        "project_name": invoice["project_name"],
        "external_user_id": invoice["external_user_id"],
        "exact_amount": float(Decimal(invoice["exact_amount"])),
        "status": "approved",
    }
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    signature = hmac.new(
        signing_secret.encode("utf-8"), body, hashlib.sha256
    ).hexdigest()
    async with httpx.AsyncClient(timeout=10.0) as client:
        response = await client.post(
            webhook_url,
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-PayCore-Signature": f"sha256={signature}",
            },
        )
        response.raise_for_status()


@asynccontextmanager
async def lifespan(app: FastAPI):
    database_url = os.getenv("DATABASE_URL")
    pool = None
    if database_url:
        pool = await asyncpg.create_pool(database_url)
        async with pool.acquire() as connection:
            await connection.execute(
                """
                CREATE TABLE IF NOT EXISTS invoices (
                    invoice_id TEXT PRIMARY KEY,
                    project_name TEXT NOT NULL,
                    external_user_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    base_amount INTEGER NOT NULL,
                    exact_amount NUMERIC(10, 2) NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'expired')),
                    webhook_url TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
        app.state.store = PostgresStore(pool)
    else:
        app.state.store = MemoryStore()
    try:
        yield
    finally:
        if pool is not None:
            await pool.close()


app = FastAPI(title="PayCore", lifespan=lifespan)


@app.post("/api/v1/invoices")
async def create_invoice(
    data: InvoiceInput,
    request: Request,
    x_api_key: Optional[str] = Header(default=None, alias="X-Api-Key"),
):
    api_key = os.getenv("MASTER_API_KEY", "")
    if not api_key:
        raise HTTPException(status_code=503, detail="MASTER_API_KEY is not configured")
    if x_api_key is None or not hmac.compare_digest(x_api_key, api_key):
        raise HTTPException(status_code=401, detail="Invalid API key")
    invoice = await request.app.state.store.create_invoice(data)
    base_url = os.getenv("PUBLIC_BASE_URL", str(request.base_url).rstrip("/")).rstrip("/")
    return {
        "invoice_id": invoice["invoice_id"],
        "exact_amount": invoice["exact_amount"],
        "pay_url": f"{base_url}/pay/{invoice['invoice_id']}",
    }


@app.get("/api/v1/invoices/{invoice_id}/status")
async def invoice_status(invoice_id: str, request: Request):
    invoice = await request.app.state.store.get_status(invoice_id)
    if invoice is None:
        raise HTTPException(status_code=404, detail="Invoice not found")
    return {"invoice_id": invoice_id, "status": invoice["status"]}


@app.get("/pay/{invoice_id}", response_class=HTMLResponse)
async def checkout(invoice_id: str, request: Request):
    invoice = await request.app.state.store.get_status(invoice_id)
    if invoice is None:
        raise HTTPException(status_code=404, detail="Invoice not found")

    amount = Decimal(invoice["exact_amount"])
    amount_text = format(amount, ".2f")
    base_url = os.getenv("PUBLIC_BASE_URL", str(request.base_url).rstrip("/")).rstrip("/")
    quickpay_url = "https://yoomoney.ru/quickpay/confirm?" + urlencode(
        {
            "receiver": os.getenv("YOOMONEY_WALLET", ""),
            "quickpay-form": "button",
            "paymentType": "AC",
            "sum": amount_text,
            "label": invoice_id,
            "successURL": f"{base_url}/pay/{invoice_id}",
        }
    )
    safe_quickpay_url = html.escape(quickpay_url, quote=True)
    safe_project = html.escape(invoice["project_name"])
    safe_title = html.escape(invoice["title"])
    safe_invoice_id = html.escape(invoice_id)
    created_ms = int(invoice["created_at"].timestamp() * 1000)
    expired = invoice["status"] == "expired"
    checkout_content = (
        '<div id="expired" class="expired">⌛ Время счёта истекло — создайте новый счёт в боте</div>'
        if expired
        else f'<a id="pay-button" class="primary" href="{safe_quickpay_url}">💳 Оплатить {amount_text} ₽ картой РФ</a>'
    )
    html_page = f"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="dark"><title>WorkScope Pay</title>
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<style>
:root{{color-scheme:dark;--bg:#09111c;--card:#111d2b;--line:#24364a;--text:#eff5fc;--muted:#91a2b5;--blue:#478ff0;--green:#55dda0}}
*{{box-sizing:border-box}}body{{margin:0;min-height:100vh;padding:24px 16px;display:grid;place-items:center;background:radial-gradient(ellipse at 50% -15%,#244565,transparent 55%),var(--bg);color:var(--text);font:15px/1.5 system-ui,-apple-system,Segoe UI,sans-serif}}
.wrap{{width:100%;max-width:420px}}.brand{{font-size:14px;font-weight:750;letter-spacing:.1em;color:#c9d8e8;margin:0 0 18px 4px}}.card{{background:var(--card);border:1px solid var(--line);border-radius:24px;padding:25px;box-shadow:0 22px 65px #0005}}
.badge{{display:inline-block;background:#1b3046;color:#c3dbf3;padding:6px 11px;border-radius:20px;font-size:12px;font-weight:600}}h1{{font-size:22px;line-height:1.3;margin:19px 0 5px}}.inv{{font-size:13px;color:var(--muted)}}.amount{{font-size:34px;font-weight:760;letter-spacing:-.04em;margin:27px 0 5px}}.timer{{font-size:13px;color:var(--muted);margin:0 0 22px}}.primary{{display:block;text-align:center;text-decoration:none;background:linear-gradient(110deg,#3982ed,#4e9cf8);color:#fff;border-radius:14px;padding:16px 12px;font-weight:700;box-shadow:0 8px 25px #2875dd35;transition:transform .15s,filter .15s}}.primary:hover{{filter:brightness(1.08);transform:translateY(-1px)}}.footer{{border-top:1px solid var(--line);margin-top:23px;padding-top:17px;color:var(--muted);font-size:13px;text-align:center}}.expired{{border-radius:12px;background:#3a291c;color:#ffd093;padding:14px;font-size:13px;text-align:center}}#done{{display:none;text-align:center;padding:24px 0 5px;opacity:0;transform:translateY(8px);transition:opacity .4s,transform .4s}}#done.visible{{opacity:1;transform:translateY(0)}}.check{{width:70px;height:70px;border-radius:50%;background:#153c30;color:var(--green);display:grid;place-items:center;font-size:40px;margin:0 auto 15px;animation:pop .45s ease-out}}@keyframes pop{{from{{transform:scale(.5)}}to{{transform:scale(1)}}}}
</style></head><body><main class="wrap"><div class="brand">WorkScope Pay</div><section class="card" id="checkout">
<span class="badge">{safe_project}</span><h1>{safe_title}</h1><div class="inv">Счёт №{safe_invoice_id}</div>
<div class="amount">{amount_text} ₽</div>
<div class="timer">Счёт действует ещё <strong id="timer">30:00</strong></div>
{checkout_content}
<div id="done"><div class="check">✓</div><h2>✅ Оплата получена</h2></div>
<div class="footer" id="status-footer">Безопасная оплата картой через YooMoney</div>
</section></main>
<script>
const invoiceId={json.dumps(invoice_id)}, createdAt={created_ms}, initialStatus={json.dumps(invoice["status"])};
const timer=document.getElementById('timer'), payButton=document.getElementById('pay-button');
function showExpired(){{if(payButton)payButton.remove();if(timer)timer.textContent='⌛ Время счёта истекло — создайте новый счёт в боте';}}
function tick(){{const left=Math.max(0,1800-Math.floor((Date.now()-createdAt)/1000));if(timer)timer.textContent=String(Math.floor(left/60)).padStart(2,'0')+':'+String(left%60).padStart(2,'0');if(!left){{showExpired();clearInterval(timerId)}}}}
let timerId=setInterval(tick,1000);tick();
function showApproved(){{if(timerId)clearInterval(timerId);if(payButton)payButton.remove();if(timer)timer.parentElement.remove();document.getElementById('status-footer').remove();const done=document.getElementById('done');done.style.display='block';requestAnimationFrame(()=>done.classList.add('visible'));setTimeout(()=>window.Telegram?.WebApp?.close(),2000)}}
if(initialStatus==='approved')showApproved();else if(initialStatus==='expired')showExpired();
let pollTimer;
async function poll(){{try{{const response=await fetch('/api/v1/invoices/'+encodeURIComponent(invoiceId)+'/status');if(!response.ok)return;const data=await response.json();if(data.status==='approved'){{clearInterval(pollTimer);showApproved()}}else if(data.status==='expired'){{clearInterval(pollTimer);showExpired()}}}}catch(error){{console.error('Payment status check failed',error)}}}}
if(initialStatus==='pending'){{poll();pollTimer=setInterval(poll,2000)}}
</script></body></html>"""
    return HTMLResponse(html_page)


@app.post("/webhook/yoomoney-official")
async def yoomoney_official(request: Request, background_tasks: BackgroundTasks):
    if request.headers.get("content-type", "").split(";", 1)[0].lower() != (
        "application/x-www-form-urlencoded"
    ):
        raise HTTPException(status_code=415, detail="Expected form-encoded notification")
    parsed_form = parse_qs(
        (await request.body()).decode("utf-8", errors="replace"),
        keep_blank_values=True,
    )
    form = {name: (values or [""])[0] for name, values in parsed_form.items()}
    received_hash = form.get("sha1_hash") or form.get("sign") or ""
    if form.get("test_notification") == "true":
        return {"ok": True}

    YOOMONEY_NOTIFICATION_SECRET = os.getenv(
        "YOOMONEY_NOTIFICATION_SECRET", ""
    ).strip()
    if not YOOMONEY_NOTIFICATION_SECRET:
        raise HTTPException(
            status_code=503, detail="YOOMONEY_NOTIFICATION_SECRET is not configured"
        )

    names = (
        "notification_type",
        "operation_id",
        "amount",
        "currency",
        "datetime",
        "sender",
        "codepro",
        "label",
        "unaccepted",
    )
    notification = {name: form.get(name, "") for name in names}
    signature_payload = "&".join(
        (
            notification.get("notification_type", ""),
            notification.get("operation_id", ""),
            notification.get("amount", ""),
            notification.get("currency", ""),
            notification.get("datetime", ""),
            notification.get("sender", ""),
            notification.get("codepro", ""),
            YOOMONEY_NOTIFICATION_SECRET,
            notification.get("label", ""),
        )
    )
    expected_hash = hashlib.sha1(signature_payload.encode("utf-8")).hexdigest()
    if not received_hash or not hmac.compare_digest(expected_hash, received_hash.lower()):
        logger.warning(
            "Rejected YooMoney notification signature: form_keys=%s "
            "notification_type=%r label=%r amount=%r received_sha1_hash=%r "
            "computed_sha1_hash=%r",
            sorted(parsed_form),
            notification.get("notification_type", ""),
            notification.get("label", ""),
            notification.get("amount", ""),
            received_hash,
            expected_hash,
        )
        raise HTTPException(status_code=403, detail="Invalid YooMoney signature")

    label = notification.get("label", "")
    if not label:
        return {"ok": True}
    if notification.get("codepro", "") == "true" or notification.get(
        "unaccepted", ""
    ) == "true":
        return {"ok": True}
    try:
        amount = Decimal(notification.get("amount", "")).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError) as exc:
        raise HTTPException(status_code=400, detail="Invalid payment amount") from exc
    if not amount.is_finite():
        raise HTTPException(status_code=400, detail="Invalid payment amount")

    invoice = await request.app.state.store.approve_payment(label, amount)
    if invoice and invoice.get("webhook_url"):
        background_tasks.add_task(_deliver_webhook, invoice)
    return {"ok": True}
