"""Compare two local DeviceRack builds with disposable offline fixtures."""
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import json
import os
import socket
import subprocess
import sys
import time


def snapshot(root):
    return {name: (root / name).read_bytes() for name in files}


def seed(root):
    for name, value in files.items():
        (root / name).write_text(json.dumps(value), encoding="utf-8")


@contextmanager
def service(binary, root):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    proc = subprocess.Popen(
        [binary, "--host", "127.0.0.1", "--port", str(port)],
        env=dict(os.environ, SERIAL_STUDIO_CONFIG_DIR=str(root)),
        stdout=subprocess.DEVNULL,
    )

    def call(path, method="GET", data=None):
        req = Request(f"http://127.0.0.1:{port}/api/{path}", method=method,
                      headers={"Content-Type": "application/json"},
                      data=json.dumps(data).encode() if data else None)
        with urlopen(req, timeout=5) as response:
            return json.loads(response.read() or b"null")

    try:
        for _ in range(100):
            assert proc.poll() is None, "service failed during startup"
            try:
                call("devices")
                break
            except URLError:
                time.sleep(0.05)
        else:
            raise TimeoutError("startup")
        yield call
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait(timeout=10)


def inspect(binary, root):
    with service(binary, root) as call:
        call("topologies")
        devices = call("devices")
        topology = json.loads((root / "topologies.json").read_bytes())[0]
        by_id = {d["id"]: d for d in devices}
        assert len(by_id) == 2
        assert by_id["old"]["channels"] == [channel]
        assert json.loads((root / "settings.json").read_bytes())["instance_id"] == "fixture"
        assert json.loads((root / "ssh_hosts.json").read_bytes()) == files["ssh_hosts.json"]
        return [by_id[m["device"]]["channels"] for m in topology["members"]]


def check(old, new, root):
    seed(root)
    original = snapshot(root)
    expected = inspect(old, root)
    seed(root)
    assert snapshot(root) == original
    if os.name == "nt":
        # Old SSH references and topology keys must roll back together.
        for name in ("devices.json", "topologies.json"):
            with (root / name).open("rb"):
                result = subprocess.run(
                    [new, "--host", "127.0.0.1", "--port", "0"],
                    env=dict(os.environ, SERIAL_STUDIO_CONFIG_DIR=str(root)),
                    capture_output=True, timeout=10,
                )
                assert result.returncode != 0 and name.encode() in result.stderr
            assert snapshot(root) == original
            assert not (root / ".rack-rollback.json").exists()
        print("Windows legacy migration rollback passed")
    assert inspect(new, root) == expected
    first = snapshot(root)
    assert inspect(new, root) == expected and snapshot(root) == first
    assert inspect(old, root) == expected and snapshot(root) == first
    if os.name == "nt":
        # A Windows reader without FILE_SHARE_DELETE blocks only this replacement.
        with service(new, root) as call:
            draft = {"name": "renamed", "channels": [dict(channel, host="192.0.2.2")]}
            for method, path, body in [
                ("POST", "devices", {"name": "extra", "channels": [
                    dict(channel, id="extra", host="192.0.2.3")]}),
                ("PUT", "devices/old", draft),
                ("DELETE", "devices/old", None),
            ]:
                with (root / "ssh_hosts.json").open("rb"):
                    try:
                        call(path, method, body)
                    except HTTPError as error:
                        assert 400 <= error.code < 600
                    else:
                        raise AssertionError("failed SSH save returned success")
                assert snapshot(root) == first
                assert not (root / ".rack-rollback.json").exists()
            assert call("devices/old", "PUT", draft)["id"] == "old"
        with service(new, root) as call:
            assert next(d for d in call("devices") if d["id"] == "old")["name"] == "renamed"
            hosts = json.loads((root / "ssh_hosts.json").read_bytes())
            assert [(h["id"], h["host"]) for h in hosts] == [("ssh-a", "192.0.2.2")]
        print("Windows SSH replacement failures and retry passed")
    seed(root)
    assert snapshot(root) == original and inspect(old, root) == expected
    print("Migration, repeated startup, downgrade and snapshot restore passed")


host = dict(id="ssh-a", host="192.0.2.1", port=22, username="fixture", auth={"type": "agent"})
channel = dict(host, type="ssh")
files = {
    "devices.json": [{"id": "old", "name": "legacy", "channels": [
        {"type": "ssh", "ref": "ssh-a"}, {"type": "ssh", "ref": "missing"}]}],
    "ssh_hosts.json": [host],
    "topologies.json": json.loads(Path(__file__).with_name("legacy-topologies.json").read_bytes()),
    "settings.json": {"instance_id": "fixture", "ws_host": "127.0.0.1", "ws_port": 18800},
}

if __name__ == "__main__":
    with TemporaryDirectory(prefix="rack-storage-") as directory:
        check(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), Path(directory))
