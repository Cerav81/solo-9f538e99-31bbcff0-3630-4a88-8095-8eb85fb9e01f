"""模拟上游排队模型与在途上限的端到端测试（真实 UDP）。"""
from __future__ import annotations

import socket
import threading
import time

import pytest

from app.clocks import ReferenceClock, UpstreamClock
from app.ntp import build_client_packet, parse_packet
from app.upstream import SimulatedUpstream, UpstreamRuntimeConfig


class Client:
    """独立 UDP 客户端：每包一个新 socket（不同源端口），便于识别自己的回包。"""

    def __init__(self) -> None:
        self.sent: dict[float, float] = {}   # origin(取整) -> 发送参考钟时刻

    def send(self, host: str, port: int, clock: ReferenceClock,
             t1: float | None = None) -> float:
        """返回本包 t1，用于计算四时间戳。"""
        t1 = clock.now() if t1 is None else t1
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.sendto(build_client_packet(t1), (host, port))
        finally:
            s.close()
        self.sent[t1] = t1
        return t1

    def send_many(self, host: str, port: int, clock: ReferenceClock,
                  count: int, spacing_s: float = 0.0) -> list[float]:
        stamps = []
        for _ in range(count):
            stamps.append(self.send(host, port, clock))
            if spacing_s:
                time.sleep(spacing_s)
        return stamps


class Receiver:
    """单独一个 socket 收全部回包，按 origin 时间戳配对。"""

    def __init__(self, clock: ReferenceClock) -> None:
        self.clock = clock
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.02)
        self.port = self.sock.getsockname()[1]
        self.replies: list[tuple[float, float, object]] = []  # (t1, t4, pkt)

    def send_from_self(self, host: str, port: int, clock: ReferenceClock) -> float:
        t1 = clock.now()
        self.sock.sendto(build_client_packet(t1), (host, port))
        return t1

    def collect(self, duration_s: float) -> list[tuple[float, float, object]]:
        end = time.monotonic() + duration_s
        got = []
        while time.monotonic() < end:
            try:
                data, _ = self.sock.recvfrom(2048)
            except socket.timeout:
                continue
            t4 = self.clock.now()
            pkt = parse_packet(data)
            got.append((pkt.origin, t4, pkt))
        self.replies.extend(got)
        return got

    def close(self) -> None:
        self.sock.close()


def _make_upstream(limit: int = 64, **cfg) -> SimulatedUpstream:
    clock = ReferenceClock()
    up = SimulatedUpstream(
        "ntp1", "127.0.0.1", 0, UpstreamClock(clock), UpstreamRuntimeConfig(**cfg),
        inflight_limit=limit)
    up.start()
    up.port = up._sock.getsockname()[1]
    return up


@pytest.fixture()
def upstream():
    up = _make_upstream()
    yield up
    up.stop()


def _wait_until(predicate, timeout_s: float = 3.0, interval: float = 0.01) -> bool:
    end = time.monotonic() + timeout_s
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def test_single_processing_slot_serialises_requests(upstream: SimulatedUpstream) -> None:
    """处理位只有一个：三个包串行处理，t3 依次相隔约一个处理耗时。"""
    upstream.update_config(server_processing_ms=150.0)
    clock = upstream.clock
    rx = Receiver(clock)
    try:
        t1s = [rx.send_from_self(upstream.host, upstream.port, clock) for _ in range(3)]
        got = rx.collect(1.5)
        assert len(got) == 3
        # 三个回包按 origin 与发送顺序对应
        by_origin = {round(origin, 6): pkt for origin, _, pkt in got}
        stamps = [by_origin[round(t1, 6)].transmit for t1 in t1s]
        assert stamps == sorted(stamps)
        for a, b in zip(stamps, stamps[1:]):
            assert b - a >= 0.12, f"处理位未串行：相邻 t3 相差 {(b-a)*1000:.1f}ms"
        # 在途按“受理到实际回包”计，三包都还没回包，故在途 3、峰值 3
        assert upstream.snapshot()["inflight_peak"] == 3
    finally:
        rx.close()


def test_return_delay_does_not_block_processing_slot(upstream: SimulatedUpstream) -> None:
    """回程 300ms 不占处理位：第二个包在第一个包回程等待期间就被处理。"""
    upstream.update_config(server_processing_ms=40.0, return_delay_ms=300.0)
    clock = upstream.clock
    rx = Receiver(clock)
    try:
        t1s = [rx.send_from_self(upstream.host, upstream.port, clock) for _ in range(2)]
        got = rx.collect(1.2)
        assert len(got) == 2
        by_origin = {round(origin, 6): pkt for origin, _, pkt in got}
        t3_first = by_origin[round(t1s[0], 6)].transmit
        t3_second = by_origin[round(t1s[1], 6)].transmit
        # 两包处理完成时刻只差一个处理耗时（~40ms），不是 300ms 的回程等待
        assert t3_second - t3_first < 0.2
    finally:
        rx.close()


def test_forward_wait_does_not_block_receiving_acc_of_later_packets(
        upstream: SimulatedUpstream) -> None:
    """去程 200ms：后包的 t2 仍按自己的到达时刻打，不受前包阻碍。"""
    upstream.update_config(forward_delay_ms=200.0, server_processing_ms=0.0)
    clock = upstream.clock
    rx = Receiver(clock)
    try:
        base = clock.now()
        t1s = [rx.send_from_self(upstream.host, upstream.port, clock) for _ in range(2)]
        got = rx.collect(1.0)
        assert len(got) == 2
        by_origin = {round(origin, 6): pkt for origin, _, pkt in got}
        gaps = [by_origin[round(t1, 6)].recv - t1 for t1 in t1s]
        # 每包自己的 t2 ≈ t1 + 200ms（若后包被前包拖住，第二个会更晚）
        for gap in gaps:
            assert 0.19 < gap < 0.32, f"t2 未按自身模拟到达打点: {gap*1000:.1f}ms"
    finally:
        rx.close()


def test_queue_is_served_in_simulated_arrival_order(
        upstream: SimulatedUpstream) -> None:
    """按模拟到达先后接单：正常发出顺序 = 到达顺序，FIFO 不越序。"""
    upstream.update_config(server_processing_ms=80.0)
    clock = upstream.clock
    rx = Receiver(clock)
    try:
        t1s = [rx.send_from_self(upstream.host, upstream.port, clock) for _ in range(4)]
        got = rx.collect(1.2)
        assert len(got) == 4
        by_origin = {round(origin, 6): pkt for origin, _, pkt in got}
        recv_order = [by_origin[round(t1, 6)].recv for t1 in t1s]
        assert recv_order == sorted(recv_order)
        proc_order = [by_origin[round(t1, 6)].transmit for t1 in t1s]
        assert proc_order == sorted(proc_order)
    finally:
        rx.close()


def test_inflight_limit_drops_new_packets_when_full(
        upstream: SimulatedUpstream) -> None:
    """在途上限 1：处理期间新到的包满额丢弃，计入 right_dropped。"""
    upstream.update_config(server_processing_ms=250.0)
    upstream.set_inflight_limit(1)
    clock = upstream.clock
    rx = Receiver(clock)
    try:
        t1 = rx.send_from_self(upstream.host, upstream.port, clock)
        assert _wait_until(lambda: upstream.snapshot()["inflight"] == 1, 0.5)
        for _ in range(3):
            rx.send_from_self(upstream.host, upstream.port, clock)
        assert _wait_until(lambda: upstream.snapshot()["right_dropped"] == 3, 1.0)
        got = rx.collect(0.6)
        # 只有第一个包真正回包
        assert len(got) == 1 and round(got[0][0], 6) == round(t1, 6)
        snap = upstream.snapshot()
        assert snap["inflight"] == 0 and snap["right_dropped"] == 3
        assert snap["inflight_peak"] == 1
    finally:
        rx.close()


def test_lowering_limit_lets_accepted_packets_finish(
        upstream: SimulatedUpstream) -> None:
    """上限 3 时已受理 3 个，随后调低到 1：3 个都照常回包，之后才按新上限丢包。"""
    upstream.update_config(server_processing_ms=200.0)
    upstream.set_inflight_limit(3)
    clock = upstream.clock
    rx = Receiver(clock)
    try:
        t1s = [rx.send_from_self(upstream.host, upstream.port, clock) for _ in range(3)]
        assert _wait_until(lambda: upstream.snapshot()["inflight"] == 3, 0.5)
        upstream.set_inflight_limit(1)
        assert upstream.snapshot()["inflight_limit"] == 1
        # 已受理 3 个，仍会全部回包
        got = rx.collect(1.2)
        assert {round(origin, 6) for origin, _, _ in got} == {round(t, 6) for t in t1s}
        assert upstream.snapshot()["right_dropped"] == 0
        # 之后再发会因当前在途已满被丢（处理未完结时）
        upstream.update_config(server_processing_ms=300.0)
        base = [rx.send_from_self(upstream.host, upstream.port, clock) for _ in range(2)]
        assert _wait_until(lambda: upstream.snapshot()["inflight"] == 1, 0.5)
        rx.send_from_self(upstream.host, upstream.port, clock)
        assert _wait_until(lambda: upstream.snapshot()["right_dropped"] >= 1, 0.6)
        assert len(rx.collect(0.6)) >= 1  # 已受理的第一个照常回包
        del base
    finally:
        rx.close()


def test_later_packet_with_shorter_forward_is_served_first() -> None:
    """按模拟到达接单：B 去程短，其模拟到达早于先去程的 A，就应先处理 B。"""
    up = _make_upstream(limit=8, forward_delay_ms=250.0)
    try:
        clock = up.clock
        rx = Receiver(clock)
        try:
            ta = rx.send_from_self(up.host, up.port, clock)   # 到达 ≈ +250ms
            time.sleep(0.02)
            up.update_config(forward_delay_ms=0.0)           # 改配置只影响之后收的包
            tb = rx.send_from_self(up.host, up.port, clock)   # 到达 ≈ +0ms
            got = rx.collect(1.0)
            assert len(got) == 2
            by_origin = {round(origin, 6): pkt for origin, _, pkt in got}
            pa, pb = by_origin[round(ta, 6)], by_origin[round(tb, 6)]
            assert pb.recv < pa.recv          # B 先完成 t3
            assert pb.transmit < pa.transmit
            # A 的 t2 按收包时快照的去程延迟（250ms），不受改配置影响
            assert 0.24 < (pa.recv - ta) < 0.40
        finally:
            rx.close()
    finally:
        up.stop()


def test_packet_keeps_delays_snapshotted_at_receive() -> None:
    """每个包沿用收包时的延迟设置：改配置不改变已受理包的 t2/回程等待。"""
    up = _make_upstream(limit=8, forward_delay_ms=150.0,
                        server_processing_ms=100.0, return_delay_ms=100.0)
    try:
        clock = up.clock
        rx = Receiver(clock)
        try:
            t1 = rx.send_from_self(up.host, up.port, clock)
            time.sleep(0.02)
            up.update_config(forward_delay_ms=0.0, server_processing_ms=0.0,
                             return_delay_ms=0.0)
            got = rx.collect(0.9)
            assert len(got) == 1
            origin, t4, pkt = got[0]
            assert round(origin, 6) == round(t1, 6)
            # t2−t1≈150ms、t3−t2≈100ms、t4−t3≈100ms 都仍是收包时的设置
            assert 0.14 < (pkt.recv - t1) < 0.25
            assert 0.09 < (pkt.transmit - pkt.recv) < 0.20
            assert 0.09 < (t4 - pkt.transmit) < 0.25
        finally:
            rx.close()
    finally:
        up.stop()


def test_inflight_limit_is_clamped() -> None:
    up = _make_upstream(limit=5)
    try:
        assert up.set_inflight_limit(0) == 1
        assert up.set_inflight_limit(999) == 64
        assert up.set_inflight_limit(32) == 32
    finally:
        up.stop()


def test_two_upstreams_probe_concurrently() -> None:
    """多台上游同时被探测：各台独立、互不串行。"""
    a = _make_upstream(limit=8, server_processing_ms=100.0)
    b = _make_upstream(limit=8, server_processing_ms=100.0)
    try:
        clock = a.clock  # 共用参考钟语义：两台的钟一致
        b.clock = UpstreamClock(clock)
        rx = Receiver(a.clock)
        try:
            ta = rx.send_from_self(a.host, a.port, rx.clock)
            tb = rx.send_from_self(b.host, b.port, rx.clock)
            got = rx.collect(0.6)
            assert len(got) == 2
            by_origin = {round(origin, 6): pkt for origin, _, pkt in got}
            t3a = by_origin[round(ta, 6)].transmit
            t3b = by_origin[round(tb, 6)].transmit
            assert abs(t3a - t3b) < 0.09  # 两台上游并行处理
        finally:
            rx.close()
    finally:
        a.stop()
        b.stop()
