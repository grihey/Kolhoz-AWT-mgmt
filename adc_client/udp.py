from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Optional, Tuple, List

logger = logging.getLogger(__name__)


@dataclass
class ReceivedPacket:
    data: bytes
    addr: Tuple[str, int]


class UdpReceiverProtocol(asyncio.DatagramProtocol):
    """Datagram protocol pushing received packets into an asyncio.Queue."""

    def __init__(
        self,
        queue: "asyncio.Queue[ReceivedPacket]",
        filter_ip: Optional[str] = None,
        filter_port: Optional[int] = None,
    ) -> None:
        self.queue = queue
        self.transport: Optional[asyncio.DatagramTransport] = None
        self.filter_ip = filter_ip
        self.filter_port = filter_port

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        sockname = self.transport.get_extra_info("sockname")  # type: ignore[union-attr]
        logger.info("UDP listening on %s", sockname)

    def datagram_received(self, data: bytes, addr: Tuple[str, int]) -> None:
        ip, port = addr
        if self.filter_ip and ip != self.filter_ip:
            logger.debug("Ignoring datagram from unexpected ip %s", ip)
            return
        if self.filter_port and port != self.filter_port:
            logger.debug("Ignoring datagram from unexpected port %s", port)
            return
        self.queue.put_nowait(ReceivedPacket(data=data, addr=addr))

    def error_received(self, exc: Exception) -> None:
        logger.warning("UDP error received: %s", exc)

    def connection_lost(self, exc: Optional[Exception]) -> None:
        if exc:
            logger.info("UDP connection lost: %s", exc)
        else:
            logger.info("UDP connection closed cleanly")


async def create_udp_receiver(
    local_ip: str,
    local_port: int,
    filter_ip: Optional[str] = None,
) -> tuple[asyncio.DatagramTransport, UdpReceiverProtocol, "asyncio.Queue[ReceivedPacket]"]:
    """Create a UDP receiver bound to local_ip:local_port."""
    loop = asyncio.get_running_loop()
    queue: "asyncio.Queue[ReceivedPacket]" = asyncio.Queue()
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: UdpReceiverProtocol(queue=queue, filter_ip=filter_ip),
        local_addr=(local_ip, local_port),
    )
    return transport, protocol, queue


def parse_adc_packet(packet: bytes) -> tuple[int, int, int, bytes]:
    """
    Parse ADC packet.

    Expected format:
    0: 0x00
    1: 0x00
    2: [N_channel(upper nibble 7:4) | N_adc(lower nibble 3:0)]
    3: N_pcb (8-bit)
    4..: samples as bytes (int8 values)

    Returns: (channel_index, adc_index, pcb_id, samples_bytes)
    """
    if len(packet) < 4:
        raise ValueError("ADC packet too short (<4 bytes)")
    if packet[0] != 0x00 or packet[1] != 0x00:
        raise ValueError("ADC packet header prefix mismatch (expected 0x00,0x00)")
    meta = packet[2]
    channel_index = (meta >> 4) & 0x0F
    adc_index = meta & 0x0F
    pcb_id = packet[3]
    samples = packet[4:]
    return channel_index, adc_index, pcb_id, samples


def bytes_to_int8_list(data: bytes) -> List[int]:
    """Convert bytes to list of signed int8 values without numpy."""
    return [b - 256 if b >= 128 else b for b in data]


async def receive_n_frames(
    queue: "asyncio.Queue[ReceivedPacket]",
    expected_frames: int,
    expected_frame_size: Optional[int] = None,
    verify_frame_size: bool = False,
    device_ip: Optional[str] = None,
    timeout_sec: float = 10.0,
) -> list[list[int]]:
    """
    Receive exactly expected_frames UDP packets, parse and aggregate samples per channel.

    Returns a list of 8 lists (channels 0..7) with int8 samples appended in arrival order.
    """
    aggregated: list[list[int]] = [[] for _ in range(8)]
    received = 0
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_sec

    while received < expected_frames:
        remaining = deadline - loop.time()
        if remaining <= 0:
            raise asyncio.TimeoutError(
                f"Timed out waiting for frames: got {received} of {expected_frames}"
            )
        pkt = await asyncio.wait_for(queue.get(), timeout=remaining)
        if device_ip and pkt.addr[0] != device_ip:
            logger.debug("Skipping packet from %s:%s", *pkt.addr)
            continue

        if verify_frame_size and expected_frame_size is not None:
            # expected_frame_size represents number of sample bytes, header adds 4 bytes
            expected_len = 4 + expected_frame_size
            if len(pkt.data) != expected_len:
                logger.warning(
                    "Frame size mismatch: got %s bytes, expected %s",
                    len(pkt.data),
                    expected_len,
                )

        try:
            channel_index, adc_index, pcb_id, samples = parse_adc_packet(pkt.data)
        except Exception as exc:
            logger.warning("Failed to parse ADC packet from %s:%s: %s", *pkt.addr, exc)
            continue

        if not (0 <= channel_index <= 7):
            logger.warning("Unexpected channel index %s; dropping packet", channel_index)
            continue

        int8_samples = bytes_to_int8_list(samples)
        aggregated[channel_index].extend(int8_samples)
        received += 1

    return aggregated


async def create_udp_sender(
    local_ip: str,
    local_port: int,
) -> tuple[asyncio.DatagramTransport, asyncio.DatagramProtocol]:
    """Create a UDP sender bound to local_ip:local_port."""
    loop = asyncio.get_running_loop()
    transport, protocol = await loop.create_datagram_endpoint(
        asyncio.DatagramProtocol,
        local_addr=(local_ip, local_port),
    )
    return transport, protocol


async def send_payload_via_transport(
    transport: asyncio.DatagramTransport, remote_ip: str, remote_port: int, payload: bytes
) -> None:
    """Send a single payload datagram via an existing UDP transport."""
    logger.info("Sending control payload to %s:%s (%d bytes)", remote_ip, remote_port, len(payload))
    transport.sendto(payload, (remote_ip, remote_port))
