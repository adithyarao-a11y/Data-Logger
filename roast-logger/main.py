import sys
import asyncio

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import uvicorn

from api import app
from collector import run_collector
from database import init_db


async def _run_uvicorn() -> None:
    cfg = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=8000,
        log_level="warning",
        reload=False,
    )
    server = uvicorn.Server(cfg)
    await server.serve()


async def main() -> None:
    print("Roast Logger starting...")
    print("Dashboard: http://localhost:8000")
    print("API docs:  http://localhost:8000/docs")
    print("Press Ctrl+C to stop.")
    print()

    await init_db()
    await asyncio.gather(run_collector(), _run_uvicorn())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

