import asyncio
import random
import pytest

try:
    from pychannel import Channel
except ModuleNotFoundError:
    import os
    import sys
    sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from pychannel import Channel  # type: ignore

@pytest.mark.asyncio
async def test_post_hello():
    client = Channel().connect(2049)
    response = await client.send("hello")
    assert response == "world"


@pytest.mark.asyncio
async def test_post_echo():
    client = Channel().connect(2049)
    value = random.random()
    response = await client.send("echo", value)
    assert response == value


@pytest.mark.asyncio
async def test_post_noreturn():
    client = Channel().connect(2049)
    response = await client.send("empty")
    # TS expect(undefined) -> Python None
    assert response is None


@pytest.mark.asyncio
async def test_post_notfound():
    client = Channel().connect(2049)
    with pytest.raises(RuntimeError) as excinfo:
        await client.send("notfound")
    assert str(excinfo.value) == "api not found"


@pytest.mark.asyncio
async def test_stream_values():
    client = Channel().connect(2049)
    a = 0
    async for value in client.values("stream/values"):
        assert value == a
        a += 1
    assert a >= 1  # sanity check; adjust/remove as needed


@pytest.mark.asyncio
async def test_stream_notfound():
    client = Channel().connect(2049)
    with pytest.raises(RuntimeError) as excinfo:
        await client.send("notfound")
    assert str(excinfo.value) == "api not found"


@pytest.mark.asyncio
async def test_state_auth():
    client = Channel().connect(2049)
    await client.send("auth", {"name": "tester"})
    name = await client.send("auth/name")
    assert name == "tester"


@pytest.mark.asyncio
async def test_state_unauthorized():
    client = Channel().connect(2049)
    with pytest.raises(RuntimeError) as excinfo:
        await client.send("auth/name")
    assert str(excinfo.value) == "unauthorized"
