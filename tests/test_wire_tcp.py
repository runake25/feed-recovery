import pytest
from hypothesis import given
from hypothesis import strategies as st

from feed.wire import (
    FRAME_LENGTH,
    MAX_FRAME,
    HelloMsg,
    MsgType,
    WireError,
    decode_hello,
    encode_hello,
    frame_length,
)

U64_MAX = 2**64 - 1
u64 = st.integers(0, U64_MAX)


def split_frame(frame: bytes) -> bytes:
    n = frame_length(frame[: FRAME_LENGTH.size])
    payload = frame[FRAME_LENGTH.size :]
    assert len(payload) == n
    return payload


@pytest.mark.parametrize("n", [1, 17, MAX_FRAME])
def test_frame_length_accepts_valid(n: int) -> None:
    assert frame_length(FRAME_LENGTH.pack(n)) == n


@pytest.mark.parametrize("n", [0, MAX_FRAME + 1, 2**32 - 1])
def test_frame_length_rejects_out_of_range(n: int) -> None:
    with pytest.raises(WireError):
        frame_length(FRAME_LENGTH.pack(n))


@pytest.mark.parametrize("size", [0, 3, 5])
def test_frame_length_rejects_wrong_header_size(size: int) -> None:
    with pytest.raises(WireError):
        frame_length(b"\x01" * size)


def test_hello_bytes_are_fixed() -> None:
    expected = bytes.fromhex("11000000 03 0700000000000000 6400000000000000")
    assert encode_hello(7, 100) == expected


@pytest.mark.parametrize(("epoch", "head_seq"), [(0, 0), (7, 100), (U64_MAX, U64_MAX)])
def test_hello_round_trip(epoch: int, head_seq: int) -> None:
    assert decode_hello(split_frame(encode_hello(epoch, head_seq))) == HelloMsg(
        epoch, head_seq
    )


def test_hello_every_truncation_raises() -> None:
    payload = split_frame(encode_hello(7, 100))
    for cut in range(len(payload)):
        with pytest.raises(WireError):
            decode_hello(payload[:cut])


def test_hello_trailing_byte_raises() -> None:
    with pytest.raises(WireError):
        decode_hello(split_frame(encode_hello(7, 100)) + b"\x00")


@pytest.mark.parametrize("bad_type", [0, MsgType.DIFF, MsgType.RESEND_REQ, 255])
def test_hello_wrong_type_raises(bad_type: int) -> None:
    payload = bytearray(split_frame(encode_hello(7, 100)))
    payload[0] = bad_type
    with pytest.raises(WireError):
        decode_hello(bytes(payload))


@given(epoch=u64, head_seq=u64)
def test_hello_round_trip_property(epoch: int, head_seq: int) -> None:
    assert decode_hello(split_frame(encode_hello(epoch, head_seq))) == HelloMsg(
        epoch, head_seq
    )


@given(st.binary(max_size=64))
def test_hello_random_bytes_only_raise_wire_error(buf: bytes) -> None:
    try:
        msg = decode_hello(buf)
    except WireError:
        return
    assert isinstance(msg, HelloMsg)
