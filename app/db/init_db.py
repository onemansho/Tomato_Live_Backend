import asyncio
import os
import ssl
from pathlib import Path
from dotenv import load_dotenv
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy import text

load_dotenv()

async def init_db():
    db_url = os.getenv("DATABASE_URL")
    ssl_ctx = ssl.create_default_context()
    ssl_ctx.check_hostname = False
    ssl_ctx.verify_mode = ssl.CERT_NONE
    engine = create_async_engine(db_url, connect_args={"ssl": ssl_ctx})

    schema_sql = Path("app/db/schema.sql").read_text(encoding="utf-8")
    statements = [s.strip() for s in schema_sql.split(";") if s.strip()]

    async with engine.begin() as conn:
        for stmt in statements:
            await conn.execute(text(stmt))

    await engine.dispose()
    print("Schema applied successfully!")

asyncio.run(init_db())