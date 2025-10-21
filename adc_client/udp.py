from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Optional, Tuple, List
import socket
import sys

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
        logger.info("received")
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


def _set_bind_to_device(sock: socket.socket, interface: str) -> None:
    """Bind socket to a specific Linux interface using SO_BINDTODEVICE.

    Requires CAP_NET_RAW/root. Raises on error; caller should decide how to handle.
    """
    # Linux-specific; value 25 is SO_BINDTODEVICE on Linux
    if not sys.platform.startswith("linux"):
        raise OSError("SO_BINDTODEVICE is only supported on Linux")
    opt = getattr(socket, "SO_BINDTODEVICE", 25)
    # Kernel expects a null-terminated bytes interface name
    sock.setsockopt(socket.SOL_SOCKET, opt, interface.encode() + b"\0")


async def create_udp_receiver(
    local_ip: str,
    local_port: int,
    filter_ip: Optional[str] = None,
    interface: Optional[str] = None,
) -> tuple[asyncio.DatagramTransport, UdpReceiverProtocol, "asyncio.Queue[ReceivedPacket]"]:
    """Create a UDP receiver bound to local_ip:local_port.

    If interface is provided, the underlying socket is bound to the given
    Linux interface (SO_BINDTODEVICE), affecting both receive and send via
    the returned transport.
    """
    loop = asyncio.get_running_loop()
    queue: "asyncio.Queue[ReceivedPacket]" = asyncio.Queue()

    if interface:
        # Create and configure socket manually so we can set SO_BINDTODEVICE
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        except OSError:
            # Not critical; continue without reuse
            pass
        # Bind to device before address bind
        try:
            _set_bind_to_device(sock, interface)
            logger.info("Bound UDP socket to interface '%s' via SO_BINDTODEVICE", interface)
        except PermissionError as exc:
            # Explicit and actionable error message
            sock.close()
            raise PermissionError(
                f"Insufficient privileges to bind socket to interface '{interface}'. "
                f"Run as root or grant CAP_NET_RAW (original error: {exc})."
            ) from exc
        except Exception as exc:
            sock.close()
            # Enforce interface binding when requested
            raise OSError(
                f"Failed to bind socket to interface '{interface}' via SO_BINDTODEVICE: {exc}"
            ) from exc

        # Bind address/port
        sock.bind((local_ip, local_port))
        transport, protocol = await loop.create_datagram_endpoint(
            lambda: UdpReceiverProtocol(queue=queue, filter_ip=filter_ip),
            sock=sock,
        )
    else:
        transport, protocol = await loop.create_datagram_endpoint(
            lambda: UdpReceiverProtocol(queue=queue, filter_ip=filter_ip),
            local_addr=(local_ip, local_port),
        )

    return transport, protocol, queue


async def create_udp_sender(
    local_ip: str,
    local_port: int,
    interface: Optional[str] = None,
) -> asyncio.DatagramTransport:
    """Create a UDP sender transport bound to local_ip:local_port.

    If interface is provided, bind the underlying socket to the Linux interface
    via SO_BINDTODEVICE. Returns an asyncio.DatagramTransport suitable for sendto.
    """
    loop = asyncio.get_running_loop()

    if interface:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        except OSError:
            pass
        try:
            _set_bind_to_device(sock, interface)
            logger.info("Bound UDP sender to interface '%s' via SO_BINDTODEVICE", interface)
        except PermissionError as exc:
            sock.close()
            raise PermissionError(
                f"Insufficient privileges to bind socket to interface '{interface}'. "
                f"Run as root or grant CAP_NET_RAW (original error: {exc})."
            ) from exc
        except Exception as exc:
            sock.close()
            raise OSError(
                f"Failed to bind sender socket to interface '{interface}': {exc}"
            ) from exc

        sock.bind((local_ip, local_port))
        transport, _protocol = await loop.create_datagram_endpoint(
            asyncio.DatagramProtocol, sock=sock
        )
    else:
        transport, _protocol = await loop.create_datagram_endpoint(
            asyncio.DatagramProtocol, local_addr=(local_ip, local_port)
        )

    return transport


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
    meta = packet[3]
    channel_index = (meta >> 4) & 0x0F
    adc_index = meta & 0x0F
    pcb_id = packet[4]
    samples = packet[5:]
    logger.info("meta %i", meta)
    logger.info("meta %i", meta)
    logger.info("ch_idx %i", channel_index)
    logger.info("adc_index %i", adc_index)
    logger.info("pcb_id %i", pcb_id)
    logger.info(samples)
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
        logger.info("getting packet from queue")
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


async def send_payload_via_transport(
    transport: asyncio.DatagramTransport, remote_ip: str, remote_port: int, payload: bytes
) -> None:
    """Send a single payload datagram via an existing UDP transport."""
    logger.info("Sending control payload to %s:%s (%d bytes)", remote_ip, remote_port, len(payload))
    transport.sendto(payload, (remote_ip, remote_port))


def bind_transport_to_interface(
    transport: asyncio.DatagramTransport, interface: Optional[str]
) -> None:
    """Bind an existing transport's socket to a Linux interface if provided.

    This is a convenience in case a transport was created without a custom socket.
    If the interface is set, attempts SO_BINDTODEVICE on the underlying socket.
    """
    if not interface:
        return
    sock = transport.get_extra_info("socket")
    if not isinstance(sock, socket.socket):
        logger.warning("Transport has no socket to bind to device")
        return
    try:
        _set_bind_to_device(sock, interface)
        logger.info("Bound existing transport to interface '%s' via SO_BINDTODEVICE", interface)
    except Exception as exc:
        logger.warning("Failed to bind transport to interface '%s': %s", interface, exc)
