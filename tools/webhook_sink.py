"""Demo merchant endpoint for docker compose: shows webhooks, retries and the DLQ in action.

POST /webhooks/ok     -> 200
POST /webhooks/flaky  -> 500 for the first two deliveries of a payment, then 200 (retries)
POST /webhooks/fail   -> always 500 (the message ends up in the DLQ)
GET  /webhooks        -> everything received so far
"""

import logging
from collections import Counter
from typing import Any, Literal

from fastapi import FastAPI, Request, Response

logger = logging.getLogger("uvicorn.error")
app = FastAPI(title="Webhook sink")

received: list[dict[str, Any]] = []
deliveries: Counter[str] = Counter()


@app.post("/webhooks/{mode}")
async def receive_webhook(mode: Literal["ok", "flaky", "fail"], request: Request) -> Response:
    payload = await request.json()
    payment_id = payload.get("payment_id", "?")
    deliveries[payment_id] += 1
    succeed = mode == "ok" or (mode == "flaky" and deliveries[payment_id] > 2)
    status_code = 200 if succeed else 500

    received.append(
        {
            "mode": mode,
            "delivery": deliveries[payment_id],
            "response": status_code,
            "payload": payload,
        }
    )
    logger.info(
        "Webhook %s for payment %s (delivery %d) -> %d",
        mode,
        payment_id,
        deliveries[payment_id],
        status_code,
    )
    return Response(status_code=status_code)


@app.get("/webhooks")
async def list_webhooks() -> list[dict[str, Any]]:
    return received
