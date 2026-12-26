import ipaddress
import socket
from urllib.parse import urlparse
from fastapi import Header, HTTPException, Request

async def require_api_key(request: Request, x_api_key: str | None = Header(default = None, alias = "X-API-Key")):
    if not x_api_key:
        raise HTTPException(status_code = 401, detail = "Missing X-API-Key header")

    async with request.app.state.db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, api_key, username, tier, quota, used, active "
            "FROM api_keys WHERE api_key = $1", x_api_key,
        )

    if not row or not row["active"]:
        raise HTTPException(status_code = 401, detail = "Invalid or expired API key")

    return dict(row)

def validate_public_url(url: str) -> None:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise HTTPException(status_code = 400, detail = "Stop fiddling your requests")

    try:
        infos = socket.getaddrinfo(parsed.hostname, None)
    except socket.gaierror:
        raise HTTPException(status_code = 400, detail = f"Specified hostname ({parsed.hostname}) cannot be reached")

    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if not ip.is_global:
            raise HTTPException(status_code = 400, detail = "Stop penetrating my local network")