import json
import os


def read(path):
    return json.loads(path.read_text())


def update(path, **changes):
    # Writers are sequential: init, sequential tests/finalizers, then external cleanup.
    data = read(path)
    data.update(changes)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w") as file:
        json.dump(data, file, indent=2)
        file.flush()
        os.fsync(file.fileno())
    temporary.replace(path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return data


def register(path, event_id):
    data = read(path)
    update(path, event_ids=list(dict.fromkeys([*data["event_ids"], str(event_id)])))


def register_resource(path, kind, resource_id):
    if kind not in {"station_ids", "sensor_ids"}:
        raise ValueError("invalid_resource_kind")
    data = read(path)
    update(path, **{kind: list(dict.fromkeys([*data.get(kind, []), str(resource_id)]))})
