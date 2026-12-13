"""Short public check. No trading, credentials, alternative hosts or custom routes."""

import asyncio, json, sys, time
from m2.feeds import capture_once, feed_specs
from m2.recorder import Recorder
from m2.rest import capture_rest_once
from m2.metadata import token_map
from pathlib import Path


async def main(root):
    if root.exists():
        raise FileExistsError(root)
    result = {"start_ns": time.time_ns(), "http": [], "ws": []}
    with Recorder(root, codec="zstd1", reserve_bytes=30_000_000_000) as rec:

        def get(url):
            r = capture_rest_once(rec, url, include_body=True)
            body = r.pop("body", b"")
            result["http"].append(r)
            return json.loads(body) if r["ok"] else None

        gamma = get("https://gamma-api.polymarket.com/markets/keyset?limit=5")
        specs = []
        if gamma:
            picked = next(
                m
                for m in gamma["markets"]
                if m.get("active") and not m.get("closed") and m.get("clobTokenIds")
            )
            tokens = list(token_map(picked))
            result["requested"] = {"condition": picked["conditionId"], "tokens": tokens}
            specs.append(feed_specs(tokens)[0])
            for path in ("book", "fee-rate"):
                get("https://clob.polymarket.com/" + path + "?token_id=" + tokens[0])
        for prefix, index in [
            ("https://api.binance.com/api/v3", [0]),
            ("https://fapi.binance.com/fapi/v1", [1, 2]),
        ]:
            if get(prefix + "/time") is not None:
                specs.extend(feed_specs()[i] for i in index)
            else:
                result["ws"].append(
                    {"prefix": prefix, "status": "BLOCKED by REST preflight"}
                )
        result["ws"] += await asyncio.gather(
            *(capture_once(rec, *spec, 12) for spec in specs)
        )
    result.update(recorder=rec.close(), end_ns=time.time_ns())
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    asyncio.run(main(Path(sys.argv[1])))
