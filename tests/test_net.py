import asyncio

import pytest

from feed.net import read_frame
from feed.wire import FRAME_LENGTH, WireError, decode_hello, encode_hello


def test_one_hello_frame_returns_its_payload() -> None:
    async def main() -> None:
        reader = asyncio.StreamReader()
        reader.feed_data(encode_hello(1, 2))
        msg = decode_hello(await read_frame(reader))
        assert msg.epoch == 1
        assert msg.head_seq == 2

    asyncio.run(main())


@pytest.mark.parametrize("claimed", [0, 70_000])
def test_bad_length_is_rejected_before_the_payload_is_read(claimed: int) -> None:
    async def main() -> None:
        reader = asyncio.StreamReader()
        body = b"not-read"
        reader.feed_data(FRAME_LENGTH.pack(claimed) + body)
        # A length check that ran after readexactly(claimed) would block here:
        # 70_000 is past MAX_FRAME, and those bytes were never fed.
        with pytest.raises(WireError):
            await asyncio.wait_for(read_frame(reader), timeout=0.2)
        assert await reader.read(len(body)) == body

    asyncio.run(main())


def test_eof_after_half_a_payload_raises_incomplete_read() -> None:
    async def main() -> None:
        reader = asyncio.StreamReader()
        frame = encode_hello(1, 2)
        payload_len = len(frame) - FRAME_LENGTH.size
        half = frame[: FRAME_LENGTH.size + payload_len // 2]
        reader.feed_data(half)
        reader.feed_eof()
        with pytest.raises(asyncio.IncompleteReadError) as caught:
            await read_frame(reader)
        assert caught.value.partial == half[FRAME_LENGTH.size :]
        assert caught.value.expected == payload_len

    asyncio.run(main())
