import asyncio

from feed.wire import FRAME_LENGTH, frame_length


async def read_frame(reader: asyncio.StreamReader) -> bytes:
    header = await reader.readexactly(FRAME_LENGTH.size)
    length = frame_length(header)
    return await reader.readexactly(length)
