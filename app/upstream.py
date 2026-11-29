"""模拟 NTP 上游（真实 UDP 服务 + 单处理位排队受理）。

每台上游只使用**两个**线程完成全部 UDP 收发与处理：
  * 接收线程（唯一）：`recvfrom` 收包 -> 在受理临界区判定 -> 入队；同时负责
    把“回程延迟已到期”的应答真正发出去。它从不为处理让路，所以后面的包
    不会被前面的慢处理拖住；
  * 处理线程（唯一）：同一时刻只处理一个请求。按**模拟到达先后**（而不是
    收包先后）取队首，还没到到达时刻就等，绝不越序处理后面的包。

每个包的去程／处理／回程延迟在**收包那一刻快照**，之后改配置不影响已入队
的包。去程等待与回程等待都不占处理位：处理线程只在 t2→t3 的“应答处理”期间
被占用，回程等待由接收线程在收包间隙按到期时间发送。

时间戳语义（参考钟）：
    A        模拟到达时刻（= 实际收包时刻 + 快照的去程延迟）
    t2 = A   去程结束时刻：请求穿过网络、到上游接待处开始受理
    t3       本包处理完成时刻：从队首轮到它、处理耗时结束
    中继用 t1/t4 与 t2/t3 推算四时间戳，排队时间自然计入上游停留时间
    （t3−t2 包含排队 + 处理）。

在途上限（inflight_limit，1～64）：
  * 从包被受理（入队）起，到实际回包或最终丢弃为止，一直占用一个在途名额；
  * 名额满额时新到的包立即丢弃，计入 right_dropped（满额丢包数）；
  * 调低上限不回收已占名额：已受理的包照常排队、照常走完，自然释放后才按
    新上限接收新包。
"""
from __future__ import annotations

import heapq
import random
import select
import socket
import threading
import time
from dataclasses import dataclass, asdict

from .clocks import UpstreamClock
from .ntp import PACKET_SIZE, VERSION, build_server_packet, parse_packet

MAX_INFLIGHT_LIMIT = 64
RECV_POLL_S = 0.2


@dataclass
class UpstreamRuntimeConfig:
    forward_delay_ms: float = 0.0
    server_processing_ms: float = 0.0
    return_delay_ms: float = 0.0
    loss_pct: float = 0.0
    offline: bool = False


class SimulatedUpstream:
    STRATUM = 2

    def __init__(self, upstream_id: str, host: str, port: int,
                 clock: UpstreamClock, config: UpstreamRuntimeConfig,
                 inflight_limit: int = 16):
        self.upstream_id = upstream_id
        self.host = host
        self.port = port
        self.clock = clock
        self.config = config
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

        self._lock = threading.Lock()
        self._wake = threading.Event()     # 唤醒处理线程（新包入队/上限变化）
        self._rx_wake_r: socket.socket | None = None  # 唤醒接收线程（有回程到期）
        self._rx_wake_w: socket.socket | None = None
        self._queue: list[tuple[float, int, "_Pending"]] = []  # 按模拟到达的堆
        self._returns: list[tuple[float, int, bytes, tuple]] = []  # 回程到期堆
        self._seq = 0
        self._inflight = 0          # 已受理、尚未回包或丢弃的名额数
        self._limit = 16
        self.set_inflight_limit(inflight_limit)

        self.received = 0           # 收到的包数（含随后被丢的）
        self.dropped = 0            # 因失联/概率丢包/非法报文/发送失败而丢弃
        self.answered = 0           # 实际回包数
        self.right_dropped = 0      # 满额丢包数
        self.inflight_peak = 0

    # ---------- 配置 ----------
    def update_config(self, **kwargs) -> UpstreamRuntimeConfig:
        with self._lock:
            for key, value in kwargs.items():
                if hasattr(self.config, key):
                    setattr(self.config, key, value)
            return UpstreamRuntimeConfig(**asdict(self.config))

    def set_inflight_limit(self, limit: int) -> int:
        limit = max(1, min(MAX_INFLIGHT_LIMIT, int(limit)))
        with self._lock:
            self._limit = limit
        self._wake.set()
        return limit

    @property
    def inflight_limit(self) -> int:
        with self._lock:
            return self._limit

    def snapshot(self) -> dict:
        with self._lock:
            cfg = asdict(self.config)
            inflight, limit = self._inflight, self._limit
        cfg.update(
            upstream_id=self.upstream_id, host=self.host, port=self.port,
            inflight_limit=limit, inflight=inflight,
            received=self.received, dropped=self.dropped,
            right_dropped=self.right_dropped, answered=self.answered,
            inflight_peak=self.inflight_peak)
        return cfg

    # ---------- 生命周期 ----------
    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # 放大内核接收缓冲，降低“收包线程极短阻塞 -> 内核先丢包”的概率；
        # 满额判断仍在上游自己的受理临界区内完成。
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 22)
        except OSError:
            pass
        sock.bind((self.host, self.port))
        sock.setblocking(False)  # 接收线程用 select 等待，排空时靠非阻塞
        self._sock = sock
        self._rx_wake_r, self._rx_wake_w = socket.socketpair()
        self._rx_wake_r.setblocking(False)
        self._rx_wake_w.setblocking(False)
        name = f"upstream-{self.upstream_id}"
        self._threads = [
            threading.Thread(target=self._receive_loop, name=f"{name}-rx", daemon=True),
            threading.Thread(target=self._work_loop, name=f"{name}-worker", daemon=True),
        ]
        for t in self._threads:
            t.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        for s in (self._rx_wake_w, self._rx_wake_r):
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass

    # ---------- 接收线程（唯一）：收包 + 到期回程发送 ----------
    def _receive_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                due = self._returns[0][0] if self._returns else None
            timeout = RECV_POLL_S
            if due is not None:
                timeout = min(RECV_POLL_S, max(0.0, due - time.monotonic()))
            try:
                readable, _, _ = select.select(
                    [self._sock, self._rx_wake_r], [], [], timeout)
            except (OSError, ValueError):
                if self._stop.is_set():
                    return
                continue
            if self._rx_wake_r in readable:
                try:
                    self._rx_wake_r.recv(4096)
                except OSError:
                    pass
            if self._sock in readable:
                # 一次性排空内核队列：让随后按“模拟到达”排序时视野完整
                while True:
                    try:
                        data, addr = self._sock.recvfrom(2048)
                    except (BlockingIOError, socket.timeout):
                        break
                    except OSError:
                        if self._stop.is_set():
                            return
                        break
                    try:
                        self._accept(data, addr)
                    except Exception:  # 单个坏包绝不影响收包线程
                        with self._lock:
                            self.dropped += 1
            self._pump_returns()

    def _pump_returns(self) -> None:
        while True:
            with self._lock:
                if not self._returns or self._returns[0][0] > time.monotonic():
                    return
                _, _, reply, addr = heapq.heappop(self._returns)
            self._send_now(reply, addr)

    def _accept(self, data: bytes, addr) -> None:
        """受理判定与入队：在收包线程完成，不受处理线程快慢影响。"""
        with self._lock:
            cfg = UpstreamRuntimeConfig(**asdict(self.config))
            limit = self._limit
            received_at = self.clock.now()
            # 延迟参数在收包时快照：模拟到达时刻 = 实际收包 + 去程延迟。
            # 之后即便改配置，已入队的包仍按收包时的参数走完。
            arrival = received_at + cfg.forward_delay_ms / 1000.0

            self.received += 1
            if len(data) < PACKET_SIZE or cfg.offline:
                self.dropped += 1
                return
            try:
                req = parse_packet(data)
            except ValueError:
                self.dropped += 1
                return
            if req.vn != VERSION or req.mode != 3:
                self.dropped += 1
                return
            if cfg.loss_pct > 0 and random.random() * 100.0 < cfg.loss_pct:
                self.dropped += 1
                return

            # 受理：从此刻起占一个在途名额；满额则丢弃新包
            if self._inflight >= limit:
                self.right_dropped += 1
                return
            self._inflight += 1
            self.inflight_peak = max(self.inflight_peak, self._inflight)
            self._seq += 1
            pending = _Pending(
                seq=self._seq, data=data, addr=addr,
                arrival=arrival,
                ready_mono=time.monotonic() + cfg.forward_delay_ms / 1000.0,
                processing_s=cfg.server_processing_ms / 1000.0,
                return_s=cfg.return_delay_ms / 1000.0)
            heapq.heappush(self._queue,
                           (pending.ready_mono, pending.seq, pending))
        self._wake.set()

    # ---------- 处理线程（唯一）：同一时刻只处理一个请求 ----------
    def _work_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                head = self._queue[0] if self._queue else None
            if head is None:
                with self._lock:
                    self._wake.clear()  # 与查空同一临界区，不会漏唤醒
                    head = self._queue[0] if self._queue else None
                if head is None:
                    self._wake.wait(RECV_POLL_S)
                    continue
            wait = head[0] - time.monotonic()
            if wait > 0:
                # 队首还没到模拟到达时刻：等它，不越序处理后面的包
                self._wake.wait(min(wait, RECV_POLL_S))
                continue
            if self._kernel_has_data():
                # 内核里还有已到的包没被受理线程取走。先让它全部受理，
                # 再按模拟到达排序取队首，避免“后到的包先被接单”。
                time.sleep(0.0005)
                continue
            with self._lock:
                if not self._queue or self._queue[0][0] > time.monotonic():
                    continue
                _, _, pending = heapq.heappop(self._queue)
            try:
                self._process(pending)
            except Exception:  # 处理异常也必须释放在途名额，不能永久占位
                with self._lock:
                    self.dropped += 1
                    self._inflight -= 1

    def _kernel_has_data(self) -> bool:
        sock = self._sock
        if sock is None:
            return False
        try:
            readable, _, _ = select.select([sock], [], [], 0)
        except OSError:
            return False
        return bool(readable)

    def _process(self, p: "_Pending") -> None:
        """占用处理位：t2 = 去程结束（模拟到达），处理耗时结束打 t3。

        上游的钟在应答处理期间继续走，所以 t3−t2 含排队 + 处理耗时，
        中继会把这段上游停留时间算进往返。
        """
        t2 = p.arrival
        if p.processing_s:
            time.sleep(p.processing_s)
        t3 = self.clock.now()
        ref_ts = self.clock.now()
        reply = build_server_packet(
            request=p.data, recv_ts=t2, transmit_ts=t3,
            stratum=self.STRATUM, ref_id=self.upstream_id.encode("ascii")[:4],
            ref_ts=ref_ts)
        if p.return_s:
            # 回程等待不占处理位：只排一个到期时间，由接收线程在收包间隙发出
            with self._lock:
                heapq.heappush(
                    self._returns,
                    (time.monotonic() + p.return_s, p.seq, reply, p.addr))
            try:
                self._rx_wake_w.send(b"\0")  # 立即唤醒接收线程按到期时间发送
            except OSError:
                pass
        else:
            self._send_now(reply, p.addr)

    def _send_now(self, reply: bytes, addr) -> None:
        delivered = False
        try:
            self._sock.sendto(reply, addr)
            delivered = True
        except OSError:
            delivered = False
        with self._lock:
            if delivered:
                self.answered += 1
            else:
                self.dropped += 1
            self._inflight -= 1


@dataclass
class _Pending:
    """已受理、等待处理的请求（延迟参数在收包时快照）。"""
    seq: int
    data: bytes
    addr: tuple
    arrival: float          # 参考钟时刻，作为 t2
    ready_mono: float       # 单调钟，用于按模拟到达排序与就绪判断
    processing_s: float
    return_s: float
