import os

import nats
from nats.js.api import (
    AckPolicy,
    ConsumerConfig,
    DeliverPolicy,
    DiscardPolicy,
    RetentionPolicy,
    StorageType,
    StreamConfig,
)
from nats.js.errors import NotFoundError

from iot_lab.manifest import read, update


async def connect(*, consumer=False, disconnected_cb=None, reconnected_cb=None):
    async def silent_error(_exc):
        # nats-py otherwise logs connection details through its default error callback.
        pass

    options = {}
    if consumer:
        options.update(disconnected_cb=disconnected_cb, reconnected_cb=reconnected_cb)
    nc = nats.NATS()
    try:
        await nc.connect(
            os.getenv("NATS_URL", "nats://nats:4222"), connect_timeout=2,
            max_reconnect_attempts=-1 if consumer else 2,
            reconnect_time_wait=1 if consumer else 0.2, error_cb=silent_error, **options,
        )
        return nc
    except BaseException:
        await close(nc)
        raise


async def close(nc):
    # nats-py 2.11.0 close() assumes a TCP writer exists. A failed initial socket
    # connection leaves a DISCONNECTED client without one; no tasks/socket need closing.
    # CONNECTING already has a transport and must still be closed on handshake cancellation.
    if nc.is_connected or nc.is_connecting or nc.is_reconnecting:
        await nc.close()


def owner(settings):
    data = read(settings.manifest)
    if data["run_id"] != settings.run_id or data["stream"] != settings.stream:
        raise RuntimeError("manifest_run_mismatch")
    return f"iot-lab-owner:{data['owner_token']}"


def configs(settings):
    stream = StreamConfig(
        name=settings.stream, subjects=[settings.subject], description=owner(settings),
        storage=StorageType.FILE, retention=RetentionPolicy.WORK_QUEUE, num_replicas=1,
        discard=DiscardPolicy.NEW, max_age=0, max_bytes=64 * 1024 * 1024,
        max_msg_size=16 * 1024, max_msgs=-1, max_msgs_per_subject=-1, max_consumers=-1,
    )
    consumer = ConsumerConfig(
        durable_name=settings.durable, filter_subject=settings.subject,
        ack_policy=AckPolicy.EXPLICIT, deliver_policy=DeliverPolicy.ALL,
        ack_wait=30, max_ack_pending=16, max_deliver=-1,
    )
    return stream, consumer


def compare(actual, wanted, fields, component):
    def normalized(config, name):
        value = getattr(config, name)
        # The server may explicitly serialize omitted false/zero/empty optional defaults.
        if name in {"inactive_threshold", "headers_only", "mem_storage"}:
            return value or 0
        if name in {"backoff", "filter_subjects", "sources"}:
            return value or []
        return value

    mismatches = [name for name in fields if normalized(actual, name) != normalized(wanted, name)]
    if mismatches:
        raise RuntimeError(f"{component}_incompatible:{','.join(mismatches)}")


async def verify(js, settings):
    wanted_stream, wanted_consumer = configs(settings)
    stream = (await js.stream_info(settings.stream)).config
    compare(stream, wanted_stream, (
        "subjects", "storage", "retention", "num_replicas", "discard", "max_age",
        "max_bytes", "max_msg_size", "max_msgs", "max_msgs_per_subject", "max_consumers",
        "description", "no_ack", "discard_new_per_subject", "sealed", "deny_delete",
        "deny_purge", "allow_rollup_hdrs", "mirror", "sources",
    ), "stream")
    consumer = (await js.consumer_info(settings.stream, settings.durable)).config
    compare(consumer, wanted_consumer, (
        "durable_name", "filter_subject", "ack_policy", "deliver_policy", "ack_wait",
        "max_ack_pending", "max_deliver", "deliver_subject", "backoff", "filter_subjects",
        "inactive_threshold", "headers_only", "mem_storage", "replay_policy",
    ), "consumer")


async def prepare(settings):
    nc = await connect()
    try:
        js = nc.jetstream(timeout=2)
        stream, consumer = configs(settings)
        try:
            await js.stream_info(settings.stream)
        except NotFoundError:
            # Persist intent before request: even an ambiguous outcome is recoverable by owner marker.
            update(settings.manifest, stream_create_intent=True)
            await js.add_stream(config=stream)
            update(settings.manifest, stream_created=True)
        # Never add/update a consumer on an incompatible existing stream.
        actual = (await js.stream_info(settings.stream)).config
        compare(actual, stream, (
            "description", "subjects", "storage", "retention", "num_replicas", "discard",
            "max_age", "max_bytes", "max_msg_size", "max_msgs", "max_msgs_per_subject",
            "max_consumers", "no_ack", "sealed", "deny_delete", "deny_purge",
            "allow_rollup_hdrs", "discard_new_per_subject", "mirror", "sources",
        ), "stream")
        try:
            await js.consumer_info(settings.stream, settings.durable)
        except NotFoundError:
            await js.add_consumer(settings.stream, config=consumer)
        await verify(js, settings)
        update(settings.manifest, broker_prepared=True)
    finally:
        await nc.close()


async def state(js, settings):
    stream = await js.stream_info(settings.stream)
    consumer = await js.consumer_info(settings.stream, settings.durable)
    return {
        "messages": stream.state.messages,
        "pending": consumer.num_pending,
        "ack_pending": consumer.num_ack_pending,
        "redelivered": consumer.num_redelivered,
        "delivered_sequence": consumer.delivered.stream_seq,
        "ack_floor": consumer.ack_floor.stream_seq,
    }


def empty(snapshot):
    return all(snapshot[key] == 0 for key in ("messages", "pending", "ack_pending"))
