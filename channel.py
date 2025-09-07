import asyncio
import inspect
from dataclasses import dataclass
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    Generic,
    List,
    Optional,
    Protocol,
    TypeVar,
    Union,
    runtime_checkable,
)

StateT = TypeVar("StateT")

# -----------------------------
# Type Aliases / Data Structures
# -----------------------------

@dataclass
class Body(Generic[StateT]):
    body: Any
    sender: "Sender"
    state: StateT
    path: str
    task: Optional["CancellableRequest"] = None


Function = Callable[[Body[StateT]], Union[Any, Awaitable[Any]]]
StreamFn = Callable[[Body[StateT]], Union[AsyncIterator[Any], Awaitable[AsyncIterator[Any]]]]


@dataclass
class Response:
    id: int
    topic: Optional[str] = None
    body: Any = None
    error: Any = None
    done: Optional[bool] = None


@dataclass
class Request:
    id: int
    path: str
    body: Any = None


@dataclass
class StreamRequest:
    id: int
    stream: str
    body: Any = None


@dataclass
class SubscriptionRequest:
    id: int
    sub: str
    body: Any = None


PendingRequest = Union[Request, StreamRequest, SubscriptionRequest]


# -----------------------------
# ObjectMap (simple dict wrapper)
# -----------------------------

class ObjectMap(Dict[Any, Any]):
    def map(self, func: Callable[[Any], Any]) -> List[Any]:
        return [func(v) for v in self.values()]

    def for_each(self, func: Callable[[Any, Any], None]) -> None:
        for k, v in self.items():
            func(v, k)

    def clear_all(self) -> None:
        super().clear()


# -----------------------------
# Cancellable + Task Handling
# -----------------------------

class Cancellable(Protocol):
    def cancel(self) -> None: ...


class CancellableRequest(Cancellable):
    def __init__(self, cancel_callback: Callable[[], None]):
        self.is_cancelled = False
        self._actions: List[Callable[[], None]] = []
        self._cancel_callback = cancel_callback

    def on_cancel(self, action: Callable[[], None]) -> None:
        self._actions.append(action)

    def cancel(self) -> None:
        if self.is_cancelled:
            return
        self.is_cancelled = True
        for a in self._actions:
            try:
                a()
            except Exception:
                pass
        try:
            self._cancel_callback()
        except Exception:
            pass


# -----------------------------
# Subscription System
# -----------------------------

@dataclass
class SubscriptionEvent:
    topic: str
    body: Any


class Publisher(Protocol):
    def publish(self, event: SubscriptionEvent) -> None: ...


class Subscription:
    def __init__(self) -> None:
        self.publishers: List[Publisher] = []
        self.prefix: str = ""
        self._topic: Callable[[Any], str] = lambda request: "" if request is None else f"{request}"
        self._body: Callable[[Any], Any] = lambda _: None

    @staticmethod
    def parse(obj: Any, prefix: str, mapping: Dict[str, "Subscription"]) -> None:
        """
        Recursively traverse nested dicts, collecting Subscription instances.
        """
        if isinstance(obj, dict):
            for key, value in obj.items():
                if isinstance(value, Subscription):
                    value.prefix = f"{prefix}/{key}" if prefix else key
                    mapping[f"{prefix}{key}"] = value
                elif isinstance(value, dict):
                    Subscription.parse(value, f"{prefix}{key}/", mapping)

    def topic(self, make: Callable[[Any], str]) -> None:
        self._topic = make

    def body(self, make: Callable[[Any], Any]) -> None:
        self._body = make

    def send(self, request: Any, body: Any = None) -> None:
        topic = self._topic(request)
        chosen = body if body is not None else self._body(request)
        if inspect.isawaitable(chosen):
            async def _run():
                try:
                    data = await chosen
                    self.publish(topic, data)
                except Exception:
                    pass
            asyncio.create_task(_run())
        else:
            self.publish(topic, chosen)

    def publish(self, topic: str, body: Any = None) -> None:
        if body is None:
            return
        full = f"{self.prefix}/{topic}" if self.prefix else topic
        event = SubscriptionEvent(topic=full, body=body)
        for p in list(self.publishers):
            try:
                p.publish(event)
            except Exception:
                pass


# -----------------------------
# Sender / Connection Protocols
# -----------------------------

@runtime_checkable
class ConnectionInterface(Protocol):
    def send(self, body: Any) -> int: ...
    def sent(self, id_: int) -> None: ...
    def cancel(self, id_: int) -> bool: ...
    def notify(self, body: Any) -> None: ...
    def add_topic(self, topic: str, event: Callable[[Any], None]) -> Callable[[], bool]: ...
    def stop(self) -> None: ...


class SendingRequest:
    def __init__(self, response: "asyncio.Future[Any]", cancel: Callable[[], None]):
        self.response = response
        self._cancel = cancel

    def cancel(self) -> None:
        self._cancel()


class Values(AsyncIterator):
    def __init__(
        self,
        ch: "Channel",
        path: str,
        body: Any,
        on_send: Callable[[Any], None],
        on_cancel: Callable[[int], None],
    ) -> None:
        self.ch = ch
        self.path = path
        self.body = body
        self.is_running = False
        self.pending: List[Callable[[Response], None]] = []
        self.queued: List[Response] = []
        self.rid: Optional[int] = None
        self.on_send = on_send
        self.on_cancel = on_cancel

    def _start(self) -> None:
        if self.is_running:
            return
        self.is_running = True
        request = self.ch.make_stream(self.path, self.body, self._on_response)
        self.rid = request.id
        self.on_send(request.__dict__)

    def _on_response(self, response: Response) -> None:
        cb = self.pending.pop(0) if self.pending else None
        if cb:
            cb(response)
        else:
            self.queued.append(response)

    def _process_response(self, response: Response) -> Dict[str, Any]:
        if response.error:
            raise RuntimeError(response.error)
        return {"value": response.body, "done": bool(response.done)}

    async def __anext__(self) -> Any:
        fut: asyncio.Future = asyncio.get_event_loop().create_future()

        def resolver(resp: Response) -> None:
            try:
                result = self._process_response(resp)
                if result["done"]:
                    fut.set_exception(StopAsyncIteration)
                else:
                    fut.set_result(result["value"])
            except Exception as e:
                fut.set_exception(e)

        # If there are queued messages first
        if self.queued:
            response = self.queued.pop(0)
            resolver(response)
        else:
            self.pending.append(resolver)
            self._start()

        return await fut

    async def aclose(self) -> None:
        self._cancel()

    def __aiter__(self):
        return self

    def _cancel(self) -> None:
        if self.rid is None:
            return
        self.on_cancel(self.rid)

    # For API parity
    async def areturn(self):
        await self.aclose()
        return {"value": None, "done": True}


class Sender:
    def __init__(self, ch: "Channel", connection: ConnectionInterface):
        self.ch = ch
        self.connection = connection
        self.streams: Dict[int, AsyncIterator] = {}
        self.requests: Dict[int, CancellableRequest] = {}

    async def send(self, path: str, body: Any = None) -> Any:
        loop = asyncio.get_event_loop()
        fut: asyncio.Future = loop.create_future()
        rid_holder = {"rid": None, "sid": None}

        def on_response(resp: Response) -> None:
            if resp.error:
                if not fut.done():
                    fut.set_exception(RuntimeError(resp.error))
            else:
                if not fut.done():
                    fut.set_result(resp.body)
            if rid_holder["sid"] is not None:
                self.connection.sent(rid_holder["sid"])

        request = self.ch.make_request(path, body, on_response)
        rid_holder["rid"] = request.id
        rid_holder["sid"] = self.connection.send(request.__dict__)
        return await fut

    def request(self, path: str, body: Any = None) -> SendingRequest:
        loop = asyncio.get_event_loop()
        fut: asyncio.Future = loop.create_future()
        rid_holder = {"rid": None, "sid": None}

        def on_response(resp: Response) -> None:
            if resp.error:
                if not fut.done():
                    fut.set_exception(RuntimeError(resp.error))
            else:
                if not fut.done():
                    fut.set_result(resp.body)
            if rid_holder["sid"] is not None:
                self.connection.sent(rid_holder["sid"])
                rid_holder["sid"] = None
                rid_holder["rid"] = None

        request = self.ch.make_request(path, body, on_response)
        rid_holder["rid"] = request.id
        rid_holder["sid"] = self.connection.send(request.__dict__)

        def _cancel():
            sid = rid_holder["sid"]
            rid = rid_holder["rid"]
            if sid is not None:
                self.connection.cancel(sid)
            if rid is not None:
                self.ch.cancel(rid)

        return SendingRequest(fut, _cancel)

    def values(self, path: str, body: Any = None) -> Values:
        def on_send(payload: Any) -> None:
            self.connection.send(payload)

        def on_cancel(rid: int) -> None:
            # Try direct cancel; if not possible, send cancellation message
            # This mirrors TS logic where cancel() may fall back to sending {cancel: rid}
            # if connection.cancel fails.
            # We do not know if connection.cancel uses original transport id or request id.
            # We'll mimic TS semantics by sending {cancel: rid}.
            self.connection.send({"cancel": rid})

        return Values(self.ch, path, body, on_send, on_cancel)

    async def subscribe(self, path: str, body: Any, event: Callable[[Any], None]) -> Cancellable:
        loop = asyncio.get_event_loop()
        fut: asyncio.Future = loop.create_future()

        def on_response(resp: Response) -> None:
            if resp.error:
                if not fut.done():
                    fut.set_exception(RuntimeError(resp.error))
                return
            topic = resp.topic
            if not topic:
                if not fut.done():
                    fut.set_exception(RuntimeError("No topic in subscription response"))
                return
            cancel_topic = self.connection.add_topic(topic, event)

            class _Canc(Cancellable):
                def cancel(self_nonlocal):
                    removed = cancel_topic()
                    if removed:
                        self.connection.notify({"unsub": topic})

            if not fut.done():
                fut.set_result(_Canc())

        req = self.ch.make_subscription(path, body, on_response)
        self.connection.send(req.__dict__)
        return await fut

    def stop(self) -> None:
        self.connection.stop()


# -----------------------------
# Controller Protocol
# -----------------------------

@runtime_checkable
class Controller(Protocol, Generic[StateT]):
    def response(self, response: Response) -> None: ...
    def subscribe(self, topic: str) -> None: ...
    def unsubscribe(self, topic: str) -> None: ...
    def event(self, topic: str, event: Any) -> None: ...
    @property
    def sender(self) -> Sender: ...
    @property
    def state(self) -> StateT: ...


# -----------------------------
# Channel
# -----------------------------

class Channel(Generic[StateT]):
    def __init__(self) -> None:
        self._id = 0
        self.publish: Callable[[str, Any], None] = lambda topic, body: None
        self.requests: Dict[int, Dict[str, Any]] = {}
        self.post_api: Dict[str, Function[StateT]] = {}
        self.other_post_api: List[Dict[str, Any]] = []
        self.stream_api: Dict[str, StreamFn[StateT]] = {}
        self.other_stream_api: List[Dict[str, Any]] = []
        self._on_disconnect: Optional[Callable[[StateT, Sender], None]] = None
        self.events_api: Optional[Dict[str, Subscription]] = None

    # Registration
    def post(self, path: str, request: Function[StateT]) -> "Channel":
        self.post_api[path] = request
        return self

    def post_other(self, path_fn: Callable[[str], bool], request: Function[StateT]) -> "Channel":
        self.other_post_api.append({"path": path_fn, "request": request})
        return self

    def stream(self, path: str, request: StreamFn[StateT]) -> "Channel":
        self.stream_api[path] = request
        return self

    def stream_other(self, path_fn: Callable[[str], bool], request: StreamFn[StateT]) -> "Channel":
        self.other_stream_api.append({"path": path_fn, "request": request})
        return self

    def on_disconnect(self, action: Callable[[StateT, Sender], None]) -> "Channel":
        self._on_disconnect = action
        return self

    def disconnect(self, state: StateT, sender: Sender) -> None:
        try:
            if self._on_disconnect:
                self._on_disconnect(state, sender)
        except Exception:
            pass
        for it in list(sender.streams.values()):
            aclose = getattr(it, "aclose", None)
            if aclose:
                try:
                    asyncio.create_task(aclose())
                except Exception:
                    pass

    # Request creation
    def _next_id(self) -> int:
        i = self._id
        self._id += 1
        return i

    def make_request(
        self, path: str, body: Any, response: Callable[[Response], None]
    ) -> Request:
        rid = self._next_id()
        self.requests[rid] = {"request": Request(rid, path, body), "response": response}
        return Request(rid, path, body)

    def make_stream(
        self, stream: str, body: Any, response: Callable[[Response], None]
    ) -> StreamRequest:
        rid = self._next_id()
        self.requests[rid] = {"request": StreamRequest(rid, stream, body), "response": response}
        return StreamRequest(rid, stream, body)

    def make_subscription(
        self, sub: str, body: Any, response: Callable[[Response], None]
    ) -> SubscriptionRequest:
        rid = self._next_id()
        self.requests[rid] = {"request": SubscriptionRequest(rid, sub, body), "response": response}
        return SubscriptionRequest(rid, sub, body)

    def cancel(self, rid: int) -> None:
        self.requests.pop(rid, None)

    # Receiving inbound messages (from transport)
    def receive(self, some: Any, controller: Controller[StateT]) -> None:
        if isinstance(some, (list, tuple)):
            for item in some:
                self.receive_one(item, controller)
        else:
            self.receive_one(some, controller)

    def receive_one(self, some: Any, controller: Controller[StateT]) -> None:
        loop = asyncio.get_event_loop()

        if isinstance(some, dict) and "path" in some:
            rid = some.get("id")
            path = some["path"]
            api = self.post_api.get(path)
            if not api:
                for other in self.other_post_api:
                    if other["path"](path):
                        api = other["request"]
                        break

            task_ref: Optional[CancellableRequest] = None

            try:
                if not api:
                    raise RuntimeError("api not found")

                if rid is not None:
                    # Build cancellable
                    def _cancel_callback():
                        controller.response(Response(id=rid, error="cancelled"))

                    task_ref = CancellableRequest(_cancel_callback)

                body_obj = Body(
                    body=some.get("body"),
                    sender=controller.sender,
                    state=controller.state,
                    path=path,
                    task=task_ref,
                )
                result = api(body_obj)

                async def handle_async(awaitable):
                    try:
                        value = await awaitable
                        if rid is not None and not (task_ref and task_ref.is_cancelled):
                            controller.response(Response(id=rid, body=value))
                    except Exception as e:
                        if rid is not None and not (task_ref and task_ref.is_cancelled):
                            controller.response(Response(id=rid, error=str(e)))

                if rid is not None:
                    if inspect.isawaitable(result):
                        if task_ref:
                            # store only cancellable tasks like TS version
                            controller.sender.requests[rid] = task_ref
                        loop.create_task(handle_async(result))
                    else:
                        controller.response(Response(id=rid, body=result))
            except Exception as e:
                if rid is not None and not (task_ref and task_ref.is_cancelled):
                    controller.response(Response(id=rid, error=str(e)))

        elif isinstance(some, dict) and "stream" in some:
            rid = some.get("id")
            try:
                path = some["stream"]
                api = self.stream_api.get(path)
                if not api:
                    for other in self.other_stream_api:
                        if other["path"](path):
                            api = other["request"]
                            break
                if not api:
                    raise RuntimeError("api not found")
                if rid is None:
                    raise RuntimeError("stream requires id")

                loop.create_task(
                    self._stream_request(rid, controller, path, some.get("body"), api)
                )
            except Exception as e:
                if rid is not None:
                    controller.response(Response(id=rid, error=str(e)))

        elif isinstance(some, dict) and "cancel" in some:
            try:
                rid = some.get("cancel")
                if rid is None:
                    raise RuntimeError("cancellation requires id")
                # Cancel stream
                it = controller.sender.streams.get(rid)
                if it:
                    aclose = getattr(it, "aclose", None)
                    if aclose:
                        loop.create_task(aclose())
                # Cancel ongoing request
                req = controller.sender.requests.get(rid)
                if req:
                    req.cancel()
            except Exception:
                pass

        elif isinstance(some, dict) and "sub" in some:
            rid = some.get("id")
            sub_name = some.get("sub")
            subscription = (self.events_api or {}).get(sub_name) if self.events_api else None
            try:
                if not subscription:
                    raise RuntimeError("subscription not found")
                topic_part = subscription._topic(some.get("body"))
                topic = subscription.prefix if not topic_part else f"{subscription.prefix}/{topic_part}"
                bval = subscription._body(some.get("body"))
                async def handle_body():
                    try:
                        val = await bval
                        controller.subscribe(topic)
                        controller.response(Response(id=rid, topic=topic, body=val))
                    except Exception as e:
                        controller.response(Response(id=rid, error=str(e)))
                if inspect.isawaitable(bval):
                    loop.create_task(handle_body())
                else:
                    controller.subscribe(topic)
                    controller.response(Response(id=rid, topic=topic, body=bval))
            except Exception as e:
                if rid is not None:
                    controller.response(Response(id=rid, error=str(e)))

        elif isinstance(some, dict) and "unsub" in some:
            controller.unsubscribe(some["unsub"])

        elif isinstance(some, dict) and "topic" in some:
            if some.get("id") is not None:
                req = self.requests.pop(some["id"], None)
                if req:
                    cb = req["response"]
                    cb(Response(**{k: v for k, v in some.items() if k in ("id","topic","body","error","done")}))

            if "body" in some and some["body"] is not None:
                controller.event(some["topic"], some["body"])

        elif isinstance(some, dict) and "id" in some:
            rid = some["id"]
            req = self.requests.get(rid)
            if not req:
                return
            # If not stream or done
            request_obj = req["request"]
            if not (isinstance(request_obj, StreamRequest) and not some.get("done")):
                self.requests.pop(rid, None)
            cb = req["response"]
            cb(Response(**{k: v for k, v in some.items() if k in ("id","topic","body","error","done")}))

    async def _stream_request(
        self,
        rid: int,
        controller: Controller[StateT],
        path: str,
        body: Any,
        stream: StreamFn[StateT],
    ) -> None:
        try:
            iterator = stream(Body(body=body, sender=controller.sender, state=controller.state, path=path))
            if inspect.isawaitable(iterator):
                iterator = await iterator  # type: ignore
            controller.sender.streams[rid] = iterator  # type: ignore
            while True:
                try:
                    value = await iterator.__anext__()  # type: ignore
                    controller.response(Response(id=rid, body=value))
                except StopAsyncIteration:
                    controller.response(Response(id=rid, done=True))
                    break
                except Exception:
                    # ignore intermediate errors
                    break
        except Exception as e:
            controller.response(Response(id=rid, error=str(e)))
        finally:
            controller.sender.streams.pop(rid, None)

    # Events & API building
    def events(self, events: Union[Dict[str, Subscription], Any], prefix: str = "") -> "Channel":
        if self.events_api is None:
            self.events_api = {}
        if isinstance(events, dict):
            for k, v in events.items():
                if isinstance(v, Subscription):
                    v.prefix = f"{prefix}/{k}" if prefix else k
                    self.events_api[k if not prefix else f"{prefix}/{k}"] = v
        else:
            Subscription.parse(events, prefix, self.events_api)
        return self

    def api(self, api: Dict[str, Any]) -> "Channel":
        self._parse_api(api, "")
        return self

    def merge(self, channel: "Channel[StateT]", prefix: str = "") -> "Channel":
        p = f"{prefix}/" if prefix else ""
        if channel.events_api:
            self.events(channel.events_api, prefix)
        for k, v in channel.post_api.items():
            self.post(p + k, v)
        for k, v in channel.stream_api.items():
            self.stream(p + k, v)
        return self

    def _parse_api(self, api: Dict[str, Any], prefix: str) -> None:
        for key, value in api.items():
            path = key if key != "_" else prefix
            if key == "_":
                path = prefix
            else:
                path = f"{prefix}/{key}" if prefix and key != "_" else (key if key != "_" else prefix)

            if callable(value):
                # Detect async generator / generator by inspection
                is_async_gen = inspect.isasyncgenfunction(value)
                is_sync_gen = inspect.isgeneratorfunction(value)
                if is_async_gen or is_sync_gen:
                    self.stream(path, value)  # type: ignore
                else:
                    self.post(path, value)    # type: ignore
            elif isinstance(value, dict):
                new_prefix = f"{prefix}/{key}" if prefix else key
                self._parse_api(value, new_prefix)


# -----------------------------
# Factory
# -----------------------------

def make_sender(ch: Channel[StateT], connection: ConnectionInterface) -> Sender:
    return Sender(ch, connection)
