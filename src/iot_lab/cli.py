import argparse
import asyncio
import json
from uuid import UUID

import nats.errors
from nats.js.errors import NotFoundError

from iot_lab import broker, db, schema
from iot_lab.config import Settings
from iot_lab.manifest import read, update
from iot_lab.seed import seed


async def initialize(settings):
    # One shared deadline covers connection attempts, migration and JetStream preparation.
    component, last_reason = "postgres", "not_attempted"
    try:
        async with asyncio.timeout(60):
            while True:
                try:
                    await schema.migrate()
                    break
                except db.TRANSIENT_DB as exc:
                    last_reason = type(exc).__name__
                    await asyncio.sleep(0.2)
            component = "seed"
            await seed(settings)
            component = "jetstream"
            while True:
                try:
                    await broker.prepare(settings)
                    break
                except (OSError, TimeoutError, nats.errors.NoServersError,
                        nats.errors.TimeoutError, nats.errors.ConnectionClosedError) as exc:
                    last_reason = type(exc).__name__
                    await asyncio.sleep(0.2)
    except TimeoutError:
        raise RuntimeError(f"preparation_deadline:{component}:{last_reason}") from None
    update(settings.manifest, init_completed=True)


async def cleanup(settings):
    data = read(settings.manifest)
    if not data.get("consumer_stopped"):
        raise RuntimeError("cleanup_requires_confirmed_consumer_stop")
    if data.get("identities") and not data.get("api_stopped"):
        raise RuntimeError("cleanup_requires_confirmed_api_stop")
    # Verify ownership before any mutation, also validates manifest identity.
    marker = broker.owner(settings)
    if data.get("stream_create_intent"):
        nc = await broker.connect()
        try:
            js = nc.jetstream(timeout=2)
            try:
                info = await js.stream_info(settings.stream)
            except NotFoundError:
                info = None
            if info is not None:
                if info.config.description != marker:
                    raise RuntimeError("cleanup_stream_not_owned")
                await js.delete_stream(settings.stream)
            update(settings.manifest, stream_deleted=True)
        finally:
            await nc.close()
    ids = [UUID(value) for value in data["event_ids"]]
    if ids:
        conn = await db.connect()
        try:
            async with conn.transaction():
                await db.delete_events(conn, ids)
        finally:
            await db.close(conn)
    # Catalogs/sessions are new in stage 3. Old manifests have no such owned resources.
    if data.get("identities") or data.get("station_ids") or data.get("sensor_ids"):
        conn = await db.connect()
        try:
            async with conn.transaction():
                sensor_ids = [UUID(value) for value in data.get("sensor_ids", [])]
                station_ids = [UUID(value) for value in data.get("station_ids", [])]
                user_ids = [UUID(item["user_id"]) for item in data.get("identities", [])]
                organization_ids = [UUID(item["organization_id"]) for item in data.get("identities", [])]
                # A failed build/init may precede migration 002; no owned catalog exists then.
                exists = await conn.fetchval("SELECT to_regclass('public.organizations')")
                if exists is not None:
                    await db.delete_thresholds(conn, sensor_ids)
                    await conn.execute("DELETE FROM sensors WHERE sensor_id=ANY($1::uuid[])", sensor_ids)
                    await conn.execute("DELETE FROM stations WHERE station_id=ANY($1::uuid[])", station_ids)
                    # Migration 003 cascades both token histories only from these owned sessions.
                    await conn.execute("DELETE FROM sessions WHERE user_id=ANY($1::uuid[])", user_ids)
                    await conn.execute("DELETE FROM users WHERE user_id=ANY($1::uuid[])", user_ids)
                    await conn.execute(
                        "DELETE FROM organizations WHERE organization_id=ANY($1::uuid[]) AND seed_run_id=$2",
                        organization_ids, settings.run_id,
                    )
        finally:
            await db.close(conn)
    update(settings.manifest, cleanup_completed=True)


async def dispatch(command):
    settings = Settings.load()
    if command == "init":
        await initialize(settings)
    elif command == "migrate":
        await schema.migrate()
    elif command == "prepare-broker":
        await broker.prepare(settings)
    elif command == "seed":
        await seed(settings)
    elif command == "cleanup":
        async with asyncio.timeout(20):
            await cleanup(settings)
    elif command == "diagnose":
        nc = await broker.connect()
        try:
            print(json.dumps(await broker.state(nc.jetstream(timeout=2), settings)))
        finally:
            await nc.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("init", "migrate", "seed", "prepare-broker", "cleanup", "diagnose"))
    command = parser.parse_args().command
    try:
        asyncio.run(dispatch(command))
    except Exception as exc:
        # RuntimeError messages here are generated codes, other exceptions expose only type.
        reason = str(exc) if type(exc) is RuntimeError else type(exc).__name__
        print(json.dumps({"code": "command_failed", "component": command, "reason": reason}))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
