import asyncio
import json
import signal

import nats.errors
from nats.js.errors import APIError

from iot_lab import broker, consumer_status, db
from iot_lab.config import Settings
from iot_lab.contract import InvalidEvent, diagnostic_event_id, parse_event
from iot_lab.failpoints import Barrier


def log(code, msg=None, event_id=None, **technical):
    record = {"code": code, **technical}
    if msg is not None:
        record.update(subject=msg.subject, stream_sequence=msg.metadata.sequence.stream,
                      delivery_attempt=msg.metadata.num_delivered)
    if event_id is not None:
        record["event_id"] = str(event_id)
    print(json.dumps(record), flush=True)


async def handle(msg, settings=None):
    event_id = None
    try:
        try:
            event = parse_event(msg.data)
            event_id = event["event_id"]
            log("message_delivered", msg, event_id)
        except InvalidEvent as exc:
            # Codes are fixed internal strings, never input values or raw exception text.
            event_id = diagnostic_event_id(msg.data)
            log("event_rejected", msg, event_id, reason=exc.args[0])
            await msg.ack_sync(timeout=2)
            log("rejection_acknowledged", msg, event_id)
            return
        try:
            barrier = (Barrier(settings, msg, event_id, log)
                       if settings is not None and Barrier.enabled(settings) else None)
            async with asyncio.timeout(8) as deadline:
                if barrier is None:
                    outcome = await db.store(event)
                else:
                    async def before_commit():
                        await barrier.wait("before_commit", deadline)

                    outcome = await db.store(event, before_commit=before_commit)
        except db.OwnershipMismatch:
            log("event_rejected", msg, event_id, reason="ownership_mismatch")
            await msg.ack_sync(timeout=2)
            log("rejection_acknowledged", msg, event_id)
            return
        except db.TRANSIENT_DB as exc:
            delivery = msg.metadata.num_delivered
            delay = 1 if delivery == 1 else 2 if delivery == 2 else 5
            log("database_retry", msg, event_id, error_type=type(exc).__name__, delay=delay)
            await asyncio.wait_for(msg.nak(delay=delay), timeout=2)
            return
        # store() returned only after COMMIT. Conflict is a separate terminal rejection.
        log(outcome, msg, event_id)
        if barrier is not None:
            await barrier.wait("after_commit_before_ack")
        await msg.ack_sync(timeout=2)
        log("rejection_acknowledged" if outcome == "event_id_conflict" else "measurement_acknowledged",
            msg, event_id)
    except asyncio.CancelledError:
        log("processing_cancelled", msg, event_id)
        raise  # unfinished work receives no success ACK
    except (nats.errors.TimeoutError, TimeoutError):
        log("broker_operation_timeout_outcome_unknown", msg, event_id)
    except Exception as exc:
        # No exception text, traceback locals, payload or DSN.
        log("application_error", msg, event_id, error_type=type(exc).__name__)


async def until_stopped(awaitable, stop):
    """Interrupt connection/verification/fetch without waiting out their deadlines."""
    task = asyncio.create_task(awaitable)
    stopping = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait((task, stopping), return_when=asyncio.FIRST_COMPLETED)
        if task in done:
            return await task
        if stopping in done:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            return None
    finally:
        stopping.cancel()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, stopping, return_exceptions=True)


async def run():
    consumer_status.clear()
    settings = Settings.load()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_stop():
        consumer_status.clear()
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, request_stop)
    verified = False
    generation = 0
    nc = None
    heartbeat = None

    async def disconnected():
        nonlocal verified, generation
        verified = False
        generation += 1
        consumer_status.clear()
        if not stop.is_set():
            log("nats_disconnected")

    async def reconnected():
        # Verification happens in the single processing loop before its next pull.
        log("nats_connected")

    async def pulse():
        while not stop.is_set():
            if verified and nc.is_connected:
                consumer_status.refresh()
            else:
                consumer_status.clear()
            try:
                await asyncio.wait_for(stop.wait(), timeout=1)
            except TimeoutError:
                pass

    async def initial_connection():
        async with asyncio.timeout(60):
            return await broker.connect(consumer=True, disconnected_cb=disconnected,
                                        reconnected_cb=reconnected)

    try:
        nc = await until_stopped(initial_connection(), stop)
        if nc is None:
            return
        js = nc.jetstream(timeout=2)
        subscription = None
        heartbeat = asyncio.create_task(pulse())
        while not stop.is_set():
            if heartbeat.done():
                await heartbeat
            if not nc.is_connected:
                await until_stopped(asyncio.sleep(0.1), stop)
                continue
            try:
                if not verified:
                    current_generation = generation
                    await until_stopped(broker.verify(js, settings), stop)
                    if stop.is_set():
                        break
                    if subscription is None:
                        subscription = await until_stopped(js.pull_subscribe_bind(
                            stream=settings.stream, durable=settings.durable), stop)
                    if stop.is_set():
                        break
                    if generation != current_generation or not nc.is_connected:
                        continue
                    verified = True
                    consumer_status.refresh()
                    log("consumer_ready")
                messages = await until_stopped(subscription.fetch(batch=1, timeout=1), stop)
            except nats.errors.TimeoutError:
                continue
            except (nats.errors.ConnectionClosedError, nats.errors.ConnectionReconnectingError,
                    nats.errors.NoServersError, nats.errors.NoRespondersError) as exc:
                verified = False
                consumer_status.clear()
                log("nats_pull_retry", error_type=type(exc).__name__)
                await until_stopped(asyncio.sleep(1), stop)
                continue
            except APIError as exc:
                if exc.code not in (408, 409, 503):
                    raise
                verified = False
                consumer_status.clear()
                log("nats_pull_retry", error_type=type(exc).__name__)
                await until_stopped(asyncio.sleep(1), stop)
                continue
            if stop.is_set():
                break
            task = asyncio.create_task(handle(messages[0], settings))
            stopping = asyncio.create_task(stop.wait())
            done, _ = await asyncio.wait((task, stopping), return_when=asyncio.FIRST_COMPLETED)
            if stopping in done and not task.done():
                try:
                    await asyncio.wait_for(task, timeout=10)
                except TimeoutError:
                    log("shutdown_processing_timeout")
            else:
                await task
            stopping.cancel()
            await asyncio.gather(stopping, return_exceptions=True)
    finally:
        consumer_status.clear()
        if heartbeat is not None:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
        if nc is not None:
            await nc.close()
        log("consumer_stopped")


def main():
    try:
        asyncio.run(run())
    except Exception as exc:
        log("consumer_stopped_with_error", error_type=type(exc).__name__)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
