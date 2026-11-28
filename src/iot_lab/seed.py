import asyncio
import json
from uuid import UUID

from iot_lab import db
from iot_lab.auth import hash_password, verify_password
from iot_lab.manifest import read, update


async def seed(settings):
    manifest = read(settings.manifest)
    accounts = json.loads((settings.manifest.parent / "credentials.json").read_text())
    identities = manifest["identities"]
    if [item["user_id"] for item in accounts] != [item["user_id"] for item in identities]:
        raise RuntimeError("seed_manifest_mismatch")
    conn = await db.connect()
    try:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(87234002)")
            for identity, account in zip(identities, accounts, strict=True):
                if account["username"] != identity["username"]:
                    raise RuntimeError("seed_username_mismatch")
                organization_id, user_id = UUID(identity["organization_id"]), UUID(identity["user_id"])
                name = identity["organization_name"]
                await conn.execute(
                    """INSERT INTO organizations VALUES ($1,$2,$3)
                    ON CONFLICT (organization_id) DO NOTHING""",
                    organization_id, name, settings.run_id,
                )
                org = await conn.fetchrow(
                    "SELECT * FROM organizations WHERE organization_id=$1", organization_id
                )
                if org["seed_run_id"] != settings.run_id or org["name"] != name:
                    raise RuntimeError("seed_organization_conflict")
                existing = await conn.fetchrow("SELECT * FROM users WHERE user_id=$1", user_id)
                if existing is None:
                    encoded = await asyncio.to_thread(hash_password, account["password"])
                    await conn.execute("INSERT INTO users VALUES ($1,$2,$3,$4)",
                                       user_id, organization_id, identity["username"], encoded)
                elif (existing["organization_id"] != organization_id
                      or existing["username"] != identity["username"]
                      or not await asyncio.to_thread(
                          verify_password, account["password"], existing["password_hash"]
                      )):
                    raise RuntimeError("seed_user_conflict")
    finally:
        await db.close(conn)
    update(settings.manifest, seed_completed=True)
