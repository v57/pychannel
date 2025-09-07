import asyncio
import json
from typing import Any, Callable, Dict, Optional, Set, Awaitable, Union

try:
    import websockets
except ImportError:  # pragma: no cover
    raise RuntimeError("Please install the websockets package: pip install websockets")

from .channel import Channel, ObjectMap, make_sender, Sender

HeadersFn = Callable[[], Awaitable[Dict[str, Any]]]
OnConnectFn = Callable[[Sender], Awaitable[None]]


class WebSocketClient:
    """
    Python analog of the TypeScript WebSocketClient.
    Maintains a reconnecting WebSocket and queues outbound messages
    until connected. Pending messages are flushed as a batch array
    when the socket opens (mirroring TS behavior).
    """

    def __init__(self, address: str, headers: Optional[HeadersFn] = None):
        self.address = address
        self.headers_fn = headers
        self.id_counter = 0
        self.pending = ObjectMap()          # id -> message dict
        self._connected = False
        self._ws = None                     # websockets.WebSocketClientProtocol
        self.on_open: Optional[Callable[[], None]] = None
        self.on_close: Optional[Callable[[], None]] = None
        self.on_message: Optional[Callable[[Any], None]] = None
        self._stop = False

        # lightweight batching (debounce)
        self._batch_queue = []
        self._batch_task: Optional[asyncio.Task] = None
        self._batch_delay = 0.002  # 2 ms

        asyncio.create_task(self._run())

    @property
    def is_connected(self) -> bool:
        return self._connected

    async def _run(self):
        backoff = 0.1
        while not self._stop:
            try:
                hdrs = None
                if self.headers_fn:
                    try:
                        hdrs = await self.headers_fn()
                    except Exception:
                        hdrs = None
                async with websockets.connect(self.address, extra_headers=hdrs) as ws:
                    self._ws = ws
                    self._connected = True
                    # Flush all pending as an array (matches TS)
                    if self.pending:
                        await self._send_json(self.pending.map(lambda x: x))
                    if self.on_open:
                        try:
                            res = self.on_open()
                            if asyncio.iscoroutine(res):
                                await res  # allow async on_open if provided
                        except Exception:
                            pass
                    async for raw in ws:
                        try:
                            value = json.loads(raw)
                        except Exception:
                            continue
                        if self.on_message:
                            try:
                                self.on_message(value)
                            except Exception:
                                pass
            except Exception as e:
                # 'e' now holds the exception object
                exception_message = str(e)  # Convert the exception object to a string
                print(f"An error occurred: {exception_message}")
                pass
            finally:
                self._connected = False
                self._ws = None
                if self.on_close:
                    try:
                        self.on_close()
                    except Exception:
                        pass
            if not self._stop:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 1.5, 2.0)

    async def _send_json(self, obj: Any):
        if not self._ws:
            return
        try:
            await self._ws.send(json.dumps(obj))
        except Exception:
            pass

    def stop(self):
        self._stop = True
        self.pending = ObjectMap()
        if self._ws:
            try:
                asyncio.create_task(self._ws.close())
            except Exception:
                pass

    # batching -----------------------------------------------------

    def _schedule_batch(self):
        if self._batch_task and not self._batch_task.done():
            return

        async def _flush():
            await asyncio.sleep(self._batch_delay)
            if not self._batch_queue:
                return
            batch = self._batch_queue[:]
            self._batch_queue.clear()
            if len(batch) == 1:
                await self._send_json(batch[0])
            else:
                await self._send_json(batch)

        self._batch_task = asyncio.create_task(_flush())

    # ConnectionInterface methods ---------------------------------

    def send(self, body: Any) -> int:
        """
        Returns an id. If disconnected, kept in pending until open.
        """
        req_id = self.id_counter
        self.id_counter += 1
        if isinstance(body, dict):
            body_with_id = dict(body)
            body_with_id.setdefault("id", req_id)
        else:
            body_with_id = {"id": req_id, "body": body}
        self.pending[req_id] = body_with_id
        if self._connected:
            self._batch_queue.append(body_with_id)
            self._schedule_batch()
        return req_id

    def cancel(self, req_id: int) -> bool:
        if self._connected:
            return False
        if req_id not in self.pending:
            return False
        del self.pending[req_id]
        return True

    def notify(self, body: Any):
        if not isinstance(body, (dict, list)):
            body = {"body": body}

        async def _notify():
            # Always queue & batch; flush logic handles open state
            self._batch_queue.append(body)
            self._schedule_batch()

        asyncio.create_task(_notify())

    def sent(self, req_id: int):
        self.pending.pop(req_id, None)

    def add_topic(self, topic: str, event: Callable[[Any], None]) -> Callable[[], bool]:
        def remove():
            return True
        return remove

    def throttle(self):
        # Placeholder (not replicating complex state machine here)
        pass


class WebSocketTopics(WebSocketClient):
    """
    Extends WebSocketClient adding topic subscription dispatch.
    """
    def __init__(self, address: str, headers: Optional[HeadersFn] = None):
        super().__init__(address, headers)
        self.subscribed: Dict[str, Dict[int, Callable[[Any], None]]] = {}
        self._topic_local_id = 0

    def add_topic(self, topic: str, event: Callable[[Any], None]) -> Callable[[], bool]:
        self._topic_local_id += 1
        tid = self._topic_local_id
        bucket = self.subscribed.get(topic)
        if not bucket:
            bucket = {}
            self.subscribed[topic] = bucket
        bucket[tid] = event

        def remove() -> bool:
            b = self.subscribed.get(topic)
            if not b:
                return True
            b.pop(tid, None)
            if len(b) == 0:
                self.subscribed.pop(topic, None)
                return True
            return False

        return remove

    def received_event(self, topic: str, event: Any):
        handlers = self.subscribed.get(topic)
        if not handlers:
            return
        for cb in list(handlers.values()):
            try:
                cb(event)
            except Exception:
                pass


class ClientSender:
    """
    Returned by Channel.connect. Exposes Sender methods + .ws.
    """
    def __init__(self, sender: Sender, ws: WebSocketTopics):
        self._sender = sender
        self.ws = ws

    def __getattr__(self, item):
        return getattr(self._sender, item)


def _channel_connect(
    self: Channel,
    address: Union[str, int],
    options: Optional[Dict[str, Any]] = None
) -> ClientSender:
    """
    Synchronous (non-await) connect, matching TS design:
      - Returns immediately.
      - Requests made before actual socket open are queued in WebSocketClient.
      - Reconnect handled in background.
    Options:
      headers: async () => dict
      onConnect: async (sender) => None
    """
    opts = options or {}
    headers = opts.get("headers")
    on_connect = opts.get("onConnect")

    url = address if isinstance(address, str) else f"ws://localhost:{address}"
    ws = WebSocketTopics(url, headers)  # starts background connect

    sender = make_sender(self, ws)
    topics: Set[str] = set()
    state: Dict[str, Any] = {}

    # Controller used by Channel.receive
    class _Controller:
        def response(self, body: Any):
            ws.notify(body)

        def subscribe(self, topic: str):
            topics.add(topic)

        def unsubscribe(self, topic: str):
            topics.discard(topic)

        def event(self, topic: str, body: Any):
            ws.received_event(topic, body)

        @property
        def sender(self):
            return sender

        @property
        def state(self):
            return state

    controller = _Controller()

    # Wire events
    def _on_close():
        self.disconnect(state, sender)

    ws.on_close = _on_close

    def _on_message(message: Any):
        self.receive(message, controller)

    ws.on_message = _on_message

    # Handle onConnect (async or sync)
    def _on_open_wrapper():
        if on_connect:
            result = on_connect(sender)
            if asyncio.iscoroutine(result):
                asyncio.create_task(result)

    ws.on_open = _on_open_wrapper

    # Attach subscriptions publishers
    if self.events_api:
        for sub in self.events_api.values():
            sub.publishers.append(
                type("PublisherObj", (), {
                    "publish": lambda self_pub, event: (
                        ws.send({"topic": event.topic, "body": event.body})
                        if event.topic in topics else None
                    )
                })()
            )

    return ClientSender(sender, ws)


# Monkey-patch connect
setattr(Channel, "connect", _channel_connect)
