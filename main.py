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
        else (
            f'<button id="pay-button" class="primary" type="button" data-quickpay-url="{safe_quickpay_url}">'
            '<span class="cta-lock" aria-hidden="true"><svg viewBox="0 0 24 24"><path d="M7 10V7a5 5 0 0 1 10 0v3"/><rect x="5" y="10" width="14" height="11" rx="2"/><path d="M12 14v3"/></svg></span>'
            f'<span class="cta-copy">💳 Оплатить {amount_text} ₽ картой РФ</span>'
            '<span class="cta-arrow" aria-hidden="true">↗</span></button>'
        )
    )
    html_page = f"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="dark"><title>PayCore — защищённая оплата</title>
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<style>
:root{{
  color-scheme:dark;--text:#f4f6ff;--muted:#a6aec5;--line:rgba(255,255,255,.1);
  --indigo:#818cf8;--cyan:#67e8f9;--green:#5ee6a8
}}
*{{box-sizing:border-box}}
body{{
  margin:0;min-height:100vh;padding:28px 18px;display:grid;place-items:center;overflow-x:hidden;
  background:radial-gradient(ellipse at 14% 12%,rgba(79,70,229,.19),transparent 38%),
    radial-gradient(ellipse at 88% 82%,rgba(6,182,212,.13),transparent 36%),
    linear-gradient(135deg,#060913 0%,#0d1326 100%);
  color:var(--text);font:15px/1.5 Inter,ui-sans-serif,system-ui,-apple-system,"Segoe UI",sans-serif
}}
body::before{{content:"";position:fixed;inset:0;pointer-events:none;background:radial-gradient(circle at 50% 48%,rgba(99,102,241,.07),transparent 48%)}}
.shell{{position:relative;width:100%;max-width:440px}}
.brand{{display:flex;align-items:center;gap:11px;margin:0 0 19px 3px;color:#f3f5ff;font-size:17px;font-weight:730;letter-spacing:-.025em}}
.brand-icon{{width:34px;height:34px;display:grid;place-items:center;border:1px solid rgba(129,140,248,.3);border-radius:11px;background:linear-gradient(145deg,rgba(99,102,241,.22),rgba(34,211,238,.1));box-shadow:0 0 24px rgba(99,102,241,.15)}}
.brand-icon svg{{width:20px;height:20px;fill:none;stroke:#c7d2fe;stroke-width:1.7;stroke-linecap:round;stroke-linejoin:round}}
.card{{padding:26px 25px 21px;border:1px solid var(--line);border-radius:24px;background:rgba(17,24,39,.78);backdrop-filter:blur(20px);-webkit-backdrop-filter:blur(20px);box-shadow:0 24px 80px rgba(0,0,0,.44),inset 0 1px 0 rgba(255,255,255,.035)}}
.card-head{{display:flex;align-items:flex-start;justify-content:space-between;gap:12px}}
.project-pill{{display:inline-flex;align-items:center;max-width:65%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;padding:6px 11px;border:1px solid rgba(129,140,248,.24);border-radius:999px;background:rgba(99,102,241,.12);color:#c7d2fe;font-size:12px;font-weight:650}}
.timer-pill{{display:inline-flex;align-items:center;gap:6px;flex-shrink:0;padding:6px 10px;border:1px solid rgba(255,255,255,.1);border-radius:999px;background:rgba(255,255,255,.045);color:#cbd5e1;font-size:12px;font-variant-numeric:tabular-nums}}
.timer-pill strong{{color:#edf2ff;font-variant-numeric:tabular-nums;font-weight:650}}
.timer-pill.is-expired{{border-color:rgba(251,191,36,.28);color:#fcd38d}}
.inv{{margin-top:16px;color:var(--muted);font-size:13px;letter-spacing:.015em}}
h1{{margin:5px 0 0;font-size:20px;line-height:1.35;font-weight:620;letter-spacing:-.02em}}
.amount{{margin:26px 0 24px;font-size:42px;line-height:1.08;font-weight:780;letter-spacing:-.055em;font-variant-numeric:tabular-nums;background:linear-gradient(100deg,#fff 20%,#c7d2fe 65%,#a5f3fc);-webkit-background-clip:text;background-clip:text;color:transparent}}
.primary{{position:relative;display:flex;align-items:center;justify-content:center;gap:10px;min-height:58px;padding:14px 15px;border:1px solid rgba(255,255,255,.19);border-radius:15px;background:linear-gradient(135deg,#3b82f6,#6366f1);color:#fff;text-align:center;text-decoration:none;font:inherit;font-size:15px;font-weight:720;cursor:pointer;box-shadow:0 9px 30px rgba(59,130,246,.27),inset 0 1px 0 rgba(255,255,255,.24);transition:transform .16s ease,filter .16s ease,box-shadow .16s ease;-webkit-tap-highlight-color:transparent}}
.primary:hover{{filter:brightness(1.08);transform:translateY(-1px);box-shadow:0 12px 34px rgba(79,70,229,.34),inset 0 1px 0 rgba(255,255,255,.26)}}
.primary:active{{transform:scale(.975);filter:brightness(.98)}}
.primary:focus-visible{{outline:2px solid #a5f3fc;outline-offset:3px}}
.cta-lock svg{{display:block;width:18px;height:18px;fill:none;stroke:#fff;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}}
.cta-copy{{flex:1}}
.cta-arrow{{font-size:19px;line-height:1;opacity:.8}}
.footer{{margin-top:22px;padding-top:17px;border-top:1px solid rgba(255,255,255,.08)}}
.payment-logos{{display:flex;align-items:center;justify-content:center;gap:12px;flex-wrap:wrap}}
.payment-logos svg{{height:22px;max-width:88px}}
.payment-logos .mastercard{{max-width:113px}}
.trust-copy{{display:flex;align-items:center;justify-content:center;gap:6px;width:100%;margin-top:10px;color:#aeb8ce;font-size:12px}}
.trust-copy svg{{width:14px;height:14px;fill:none;stroke:#8b9bb8;stroke-width:1.7;stroke-linecap:round;stroke-linejoin:round}}
.expired{{border:1px solid rgba(251,191,36,.2);border-radius:13px;background:rgba(120,72,18,.18);color:#fcd38d;padding:14px;font-size:13px;text-align:center}}
#done{{display:none;text-align:center;padding:26px 0 5px;opacity:0;transform:translateY(8px);transition:opacity .4s ease,transform .4s ease}}
#done.visible{{opacity:1;transform:translateY(0)}}
.check{{width:72px;height:72px;border-radius:50%;background:rgba(22,101,68,.34);border:1px solid rgba(94,230,168,.24);color:var(--green);display:grid;place-items:center;font-size:40px;margin:0 auto 14px;animation:pop .45s ease-out;box-shadow:0 0 34px rgba(94,230,168,.12)}}
@keyframes pop{{from{{transform:scale(.55);opacity:.35}}to{{transform:scale(1);opacity:1}}}}
@media(max-width:380px){{.card{{padding:22px 19px 18px}}.amount{{font-size:38px}}.primary{{font-size:14px}}}}
@media(prefers-reduced-motion:reduce){{*,*::before,*::after{{scroll-behavior:auto!important;transition:none!important;animation-duration:.01ms!important}}}}
</style></head><body><main class="shell">
<header class="brand"><span class="brand-icon" aria-hidden="true"><svg viewBox="0 0 24 24"><path d="M12 2.8 20 7v5.2c0 4.2-3.2 7.4-8 9-4.8-1.6-8-4.8-8-9V7l8-4.2Z"/><path d="m8.8 12 2.1 2.1 4.5-4.5"/></svg></span><span>PayCore</span></header>
<section class="card" id="checkout">
<div class="card-head"><span class="project-pill">{safe_project}</span><div class="timer-pill" aria-label="Время до истечения счёта"><span aria-hidden="true">⏳</span><strong id="timer">30:00</strong></div></div>
<div class="inv">№{safe_invoice_id}</div><h1>{safe_title}</h1>
<div class="amount">{amount_text} ₽</div>
{checkout_content}
<div id="done"><div class="check">✓</div><h2>✅ Оплата получена</h2></div>
<footer class="footer" id="status-footer">
<div class="payment-logos" aria-label="Поддерживаемые карты">
<svg viewBox="0 0 68 24" role="img" aria-label="МИР"><defs><linearGradient id="mir-gradient" x1="0" y1="0" x2="1" y2="1"><stop stop-color="#70e0d2"/><stop offset="1" stop-color="#52a7f8"/></linearGradient></defs><text x="2" y="18" fill="url(#mir-gradient)" font-size="19" font-weight="800" font-family="Arial,sans-serif">МИР</text></svg>
<svg viewBox="0 0 64 24" role="img" aria-label="Visa"><text x="2" y="19" fill="#e9edff" font-size="20" font-style="italic" font-weight="800" font-family="Arial,sans-serif">VISA</text></svg>
<svg class="mastercard" viewBox="0 0 112 24" role="img" aria-label="Mastercard"><circle cx="12" cy="12" r="9" fill="#eb001b"/><circle cx="23" cy="12" r="9" fill="#f79e1b" fill-opacity=".94"/><text x="36" y="16" fill="#e9edff" font-size="10" font-weight="650" font-family="Arial,sans-serif">Mastercard</text></svg>
</div>
<div class="trust-copy"><svg viewBox="0 0 24 24" aria-hidden="true"><rect x="5" y="10" width="14" height="11" rx="2"/><path d="M8 10V7a4 4 0 0 1 8 0v3"/></svg><span>Защищённое соединение ЮMoney</span></div>
</footer>
</section></main>
<script>
const invoiceId={json.dumps(invoice_id)}, createdAt={created_ms}, initialStatus={json.dumps(invoice["status"])}, quickpayUrl={json.dumps(quickpay_url)};
const timer=document.getElementById('timer'), payButton=document.getElementById('pay-button');
if(payButton)payButton.addEventListener('click',event=>{{event.preventDefault();try{{if(typeof window.Telegram?.WebApp?.openLink==='function')window.Telegram?.WebApp?.openLink(quickpayUrl);else window.location.href=quickpayUrl}}catch(error){{console.warn('Telegram could not open YooMoney; using browser navigation',error);window.location.href=quickpayUrl}}}});
function showExpired(){{if(payButton)payButton.remove();if(timer){{timer.textContent='⌛ Время счёта истекло — создайте новый счёт в боте';timer.classList.add('is-expired')}}}}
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
