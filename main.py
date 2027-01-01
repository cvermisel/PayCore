import asyncio
import hashlib
import hmac
import html
import json
import logging
import os
import re
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Optional
from urllib.parse import parse_qs, urlencode

import asyncpg
import httpx
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

logger = logging.getLogger("paycore")
INVOICE_TTL = timedelta(minutes=15)
AMOUNT_RESERVATION_TTL = timedelta(minutes=60)
AMOUNT_PATTERN = re.compile(
    r"(?<![\d.,])((?:\d{1,3}(?:[ \u00a0]\d{3})+|\d{1,8})[.,]\d{2})(?![\d.,])"
)


class InvoiceInput(BaseModel):
    project_name: str = Field(min_length=1, max_length=200)
    external_user_id: str = Field(min_length=1, max_length=200)
    title: str = Field(min_length=1, max_length=500)
    base_amount: int = Field(gt=0, le=99_999_999)
    webhook_url: Optional[str] = None


def parse_push_amount(text: str) -> Optional[Decimal]:
    match = AMOUNT_PATTERN.search(text)
    if not match:
        return None
    amount = match.group(1).replace(" ", "").replace("\u00a0", "").replace(",", ".")
    return Decimal(amount).quantize(Decimal("0.01"))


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

    async def approve_amount(self, amount: Decimal) -> Optional[dict[str, Any]]:
        async with self.lock:
            now = datetime.now(timezone.utc)
            for row in self.invoices.values():
                if row["status"] == "pending" and row["created_at"] <= now - INVOICE_TTL:
                    row["status"] = "expired"
                elif row["status"] == "pending" and row["exact_amount"] == amount:
                    row["status"] = "approved"
                    return row.copy()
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
                      AND created_at <= now() - interval '15 minutes'
                    """
                )
                occupied_rows = await connection.fetch(
                    """
                    SELECT exact_amount FROM invoices
                    WHERE status = 'pending'
                      AND created_at > now() - interval '60 minutes'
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
                  AND created_at <= now() - interval '15 minutes'
                """,
                invoice_id,
            )
            row = await connection.fetchrow(
                "SELECT * FROM invoices WHERE invoice_id = $1", invoice_id
            )
            return dict(row) if row else None

    async def approve_amount(self, amount: Decimal) -> Optional[dict[str, Any]]:
        async with self.pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute(
                    """
                    UPDATE invoices SET status = 'expired'
                    WHERE status = 'pending'
                      AND created_at <= now() - interval '15 minutes'
                    """
                )
                row = await connection.fetchrow(
                    """
                    UPDATE invoices SET status = 'approved'
                    WHERE invoice_id = (
                        SELECT invoice_id FROM invoices
                        WHERE status = 'pending' AND exact_amount = $1
                        ORDER BY created_at LIMIT 1
                        FOR UPDATE SKIP LOCKED
                    )
                    RETURNING *
                    """,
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
    amount_copy = html.escape(f"{amount_text} ₽", quote=True)
    recipient_copy = html.escape(os.getenv("YOOMONEY_RECIPIENT", ""), quote=True)
    phone_copy = html.escape(os.getenv("YOOMONEY_PHONE", ""), quote=True)
    wallet = os.getenv("YOOMONEY_WALLET", "")
    quickpay_url = "https://yoomoney.ru/quickpay/confirm?" + urlencode(
        {
            "receiver": wallet,
            "quickpay-form": "button",
            "paymentType": "AC",
            "sum": amount_text,
            "label": invoice_id,
        }
    )
    sbp_link = os.getenv("YOOMONEY_SBP_LINK", "")
    recipient = html.escape(os.getenv("YOOMONEY_RECIPIENT", ""))
    phone = html.escape(os.getenv("YOOMONEY_PHONE", ""))
    safe_project = html.escape(invoice["project_name"])
    safe_title = html.escape(invoice["title"])
    safe_invoice_id = html.escape(invoice_id)
    amount_literal = json.dumps(amount_text)
    created_ms = int(invoice["created_at"].timestamp() * 1000)
    sbp_button = (
        f'<a class="primary" href="{html.escape(sbp_link, quote=True)}" target="_blank" rel="noopener">'
        "📲 Открыть СБП в банке</a>"
        if sbp_link
        else '<button class="primary" disabled>СБП недоступен</button>'
    )
    html_page = f"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="dark"><title>PayCore — оплата</title>
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<style>
:root{{color-scheme:dark;--bg:#0b1119;--card:#111b27;--line:#223244;--text:#eef4fb;--muted:#91a1b3;--accent:#69aaff;--green:#55d99a}}
*{{box-sizing:border-box}}body{{margin:0;background:radial-gradient(ellipse at 50% -20%,#19334d 0,transparent 58%),var(--bg);color:var(--text);font:15px/1.5 system-ui,-apple-system,Segoe UI,sans-serif;min-height:100vh;padding:24px 16px;display:grid;place-items:center}}
.wrap{{width:100%;max-width:440px}}.brand{{font-weight:750;letter-spacing:.08em;color:#c9d8e8;margin:0 0 18px 4px}}.card{{background:var(--card);border:1px solid var(--line);border-radius:24px;padding:24px;box-shadow:0 22px 65px #0005}}
.project{{font-size:13px;color:var(--muted)}}h1{{font-size:22px;line-height:1.25;margin:6px 0 4px}}.inv{{color:var(--muted);font-size:13px}}.amount{{margin:24px 0 18px;padding:17px;border-radius:16px;background:#0c141e;border:1px solid var(--line);display:flex;align-items:center;justify-content:space-between;font-size:28px;font-weight:750;letter-spacing:-.03em}}button,a{{font:inherit}}.copy{{background:#1b2b3d;color:#cce0f5;border:0;border-radius:10px;padding:9px 12px;font-size:13px;cursor:pointer}}.timer{{font-size:13px;color:var(--muted);margin:0 0 20px}}.tabs{{display:grid;grid-template-columns:1fr 1fr;background:#0b141f;padding:4px;border-radius:13px;margin:0 0 18px}}.tab{{border:0;background:transparent;color:var(--muted);padding:11px 5px;border-radius:10px;font-size:13px;cursor:pointer}}.tab.active{{background:#203247;color:white}}.panel{{display:none}}.panel.active{{display:block}}.row{{display:flex;justify-content:space-between;align-items:center;gap:12px;padding:14px 0;border-bottom:1px solid var(--line)}}.label{{color:var(--muted);font-size:13px}}.value{{font-weight:600;overflow-wrap:anywhere;text-align:right}}.primary{{display:block;text-align:center;text-decoration:none;background:#3786ed;color:#fff;border:0;border-radius:13px;padding:15px 12px;font-weight:700;width:100%;margin-top:19px;cursor:pointer}}.primary:disabled{{opacity:.45}}.hint{{color:var(--muted);font-size:12px;margin:14px 2px 0}}#done{{display:none;text-align:center;padding:35px 0 20px}}.check{{width:76px;height:76px;border-radius:50%;background:#163b31;color:var(--green);display:grid;place-items:center;font-size:42px;margin:0 auto 17px;animation:pop .45s ease-out}}@keyframes pop{{from{{transform:scale(.55);opacity:0}}to{{transform:scale(1);opacity:1}}}}.expired{{color:#ffbd75}}
</style></head><body><main class="wrap"><div class="brand">PAYCORE</div><section class="card" id="checkout">
<div class="project">{safe_project}</div><h1>{safe_title}</h1><div class="inv">Счёт {safe_invoice_id}</div>
<div class="amount"><span>{amount_text} ₽</span><button class="copy" data-copy="{amount_copy}">Копировать</button></div>
<div class="timer">Счёт действует ещё <strong id="timer">15:00</strong></div>
<div class="tabs"><button class="tab active" data-tab="sbp">СБП • Банк РФ</button><button class="tab" data-tab="card">Банковская карта</button></div>
<div class="panel active" id="sbp">
<div class="row"><span class="label">Получатель</span><span class="value">{recipient or "—"} <button class="copy" data-copy="{recipient_copy}">Копировать</button></span></div>
<div class="row"><span class="label">Телефон</span><span class="value">{phone or "—"} <button class="copy" data-copy="{phone_copy}">Копировать</button></span></div>
{sbp_button}<p class="hint">Проверьте сумму перед подтверждением перевода.</p>
</div><div class="panel" id="card">
<p class="hint">Оплатите точную сумму через защищённую форму YooMoney.</p><a class="primary" href="{html.escape(quickpay_url, quote=True)}" target="_blank" rel="noopener">Оплатить картой в YooMoney</a>
</div><div id="done"><div class="check">✓</div><h2>Оплата получена</h2><p class="hint">Спасибо! Можно вернуться в Telegram.</p></div>
</section></main>
<script>
const invoiceId={json.dumps(invoice_id)}, createdAt={created_ms}, amountText={amount_literal};
async function copyText(value,button){{try{{await navigator.clipboard.writeText(value);const old=button.textContent;button.textContent='Готово';setTimeout(()=>button.textContent=old,1200)}}catch(e){{button.textContent='Не удалось';setTimeout(()=>button.textContent='Копировать',1200)}}}}
document.querySelectorAll('[data-copy]').forEach(button=>button.addEventListener('click',()=>copyText(button.dataset.copy,button)));
document.querySelectorAll('.tab').forEach(tab=>tab.addEventListener('click',()=>{{document.querySelectorAll('.tab,.panel').forEach(el=>el.classList.remove('active'));tab.classList.add('active');document.getElementById(tab.dataset.tab).classList.add('active')}}));
function tick(){{const left=Math.max(0,900-Math.floor((Date.now()-createdAt)/1000));document.getElementById('timer').textContent=String(Math.floor(left/60)).padStart(2,'0')+':'+String(left%60).padStart(2,'0');if(!left)document.getElementById('timer').classList.add('expired')}}
tick();setInterval(tick,1000);
async function poll(){{try{{const response=await fetch('/api/v1/invoices/'+encodeURIComponent(invoiceId)+'/status');if(!response.ok)return;const data=await response.json();if(data.status==='approved'){{document.getElementById('done').style.display='block';document.querySelectorAll('.amount,.timer,.tabs,.panel').forEach(el=>el.style.display='none');clearInterval(pollTimer);setTimeout(()=>window.Telegram?.WebApp?.close(),2000)}}else if(data.status==='expired'){{document.getElementById('timer').textContent='Срок оплаты истёк';document.getElementById('timer').classList.add('expired');clearInterval(pollTimer)}}}}catch(e){{console.error('Payment status check failed',e)}}}}
const pollTimer=setInterval(poll,2000);poll();
</script></body></html>"""
    return HTMLResponse(html_page)


async def _push_credentials(request: Request) -> tuple[str, str]:
    secret = request.headers.get("X-Webhook-Secret") or request.headers.get(
        "X-Push-Secret", ""
    )
    text = ""
    content_type = request.headers.get("content-type", "").split(";", 1)[0].lower()
    if content_type == "application/json":
        try:
            data = await request.json()
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=400, detail="Invalid JSON body") from exc
        if isinstance(data, dict):
            secret = secret or str(data.get("secret", ""))
            text = str(data.get("text", data.get("message", "")))
    elif content_type == "application/x-www-form-urlencoded":
        fields = parse_qs((await request.body()).decode("utf-8", errors="replace"))
        secret = secret or (fields.get("secret") or [""])[0]
        text = (fields.get("text") or fields.get("message") or [""])[0]
    if not text:
        text = request.query_params.get("text", request.query_params.get("message", ""))
    if not secret:
        secret = request.query_params.get("secret", "")
    return secret, text


@app.post("/webhook/yoomoney-push")
async def yoomoney_push(request: Request, background_tasks: BackgroundTasks):
    expected_secret = os.getenv("PUSH_WEBHOOK_SECRET", "")
    if not expected_secret:
        raise HTTPException(status_code=503, detail="PUSH_WEBHOOK_SECRET is not configured")
    supplied_secret, text = await _push_credentials(request)
    if not supplied_secret or not hmac.compare_digest(supplied_secret, expected_secret):
        raise HTTPException(status_code=401, detail="Invalid push secret")
    amount = parse_push_amount(text)
    if amount is None:
        raise HTTPException(status_code=400, detail="No payment amount found in push")
    invoice = await request.app.state.store.approve_amount(amount)
    if invoice is None:
        return {"matched": False}
    if invoice.get("webhook_url"):
        background_tasks.add_task(_deliver_webhook, invoice)
    return {"matched": True, "invoice_id": invoice["invoice_id"], "status": "approved"}
