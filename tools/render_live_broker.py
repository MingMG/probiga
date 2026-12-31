"""Render the checked-in UTF-8 broker strategy for the QMT GBK interpreter."""
from __future__ import annotations

import hashlib
from pathlib import Path


def render_live_broker(source: bytes) -> bytes:
    source = source.replace(b"\r\n", b"\n")
    marker = 'SOURCE_SHA256 = ""'
    text = source.decode("utf-8")
    if not text.startswith("# encoding:utf-8\n") or text.count(marker) != 1:
        raise ValueError("Unexpected live broker source identity")
    text = text.replace("# encoding:utf-8", "# encoding:gbk", 1)
    text = text.replace(marker, f'SOURCE_SHA256 = "{hashlib.sha256(source).hexdigest()}"')
    content = text.encode("gbk")
    compile(content, "PROBIGA_LIVE_BROKER.py", "exec")
    return content


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    output = parser.parse_args().destination
    artifact = render_live_broker(Path(__file__).with_name("PROBIGA_LIVE_BROKER.py").read_bytes())
    with output.open("xb") as stream:
        stream.write(artifact)
