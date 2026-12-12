"""Public documentation and transport diagnostics only. Never authenticate."""

import asyncio, hashlib, json, time, urllib.request, urllib.error
from websockets.asyncio.client import connect
from m2.rest import NoRedirect
from m2.time_sync import observe_clock

PAGES = {
    "https://docs.polymarket.com/migrate/rtds-to-polybolt.md": (
        "wss://ws-live-v2.polymarket.com/ws",
        "CLOB API credentials",
        "Chainlink API key",
    ),
    "https://docs.chain.link/data-streams/reference/data-streams-api/authentication": (
        "api.dataengine.chain.link",
        "HMAC-SHA256",
        "API key",
    ),
    "https://docs.polymarket.com/market-data/realtime-data.md": (
        "initial_dump",
        "unsubscribe",
        "price_change",
    ),
    "https://docs.polymarket.com/market-data/discover-markets.md": (
        "version=v2",
        "after_cursor",
    ),
    "https://raw.githubusercontent.com/binance/binance-spot-api-docs/master/web-socket-streams.md": (
        "lastUpdateId",
        "bookTicker",
    ),
    "https://api.dataengine.chain.link/api/v1/feeds": (),
}


def check(url):
    result = {"url": url, "utc_ns": time.time_ns()}
    try:
        try:
            r = urllib.request.build_opener(NoRedirect()).open(url, timeout=8)
        except urllib.error.HTTPError as error:
            r = error
        with r:
            body = r.read(2**21)
            result.update(
                http=r.status,
                date=r.headers.get("Date"),
                bytes=len(body),
                sha256=hashlib.sha256(body).hexdigest(),
                markers={word: word.encode() in body for word in PAGES[url]},
            )
            if r.status >= 400:
                result["response_excerpt"] = body[:250].decode(errors="replace")
    except Exception as error:
        result.update(error=type(error).__name__, detail=str(error))
    return result


async def main():
    url = "wss://ws-live-v2.polymarket.com/ws"
    diagnostic = {
        "url": url,
        "utc_ns": time.time_ns(),
        "authenticated": False,
        "subscribed": False,
    }
    try:
        async with connect(url, open_timeout=6, close_timeout=2) as sock:
            diagnostic["handshake"] = sock.response.status_code
    except Exception as error:
        diagnostic.update(error=type(error).__name__, detail=str(error))
    print(
        json.dumps(
            dict(
                clock=observe_clock(),
                polybolt=diagnostic,
                http=await asyncio.gather(
                    *(asyncio.to_thread(check, u) for u in PAGES)
                ),
                settlement="BLOCKED: no authorized CLOB or Chainlink credentials",
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
