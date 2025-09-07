import asyncio
try:
    from pychannel import Channel
except ModuleNotFoundError:
    import os
    import sys
    sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from pychannel import Channel  # type: ignore


async def main():
    c = Channel().connect(2049)
    response = await c.send("hello")
    print(response)

if __name__ == "__main__":
    asyncio.run(main())
