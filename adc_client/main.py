from __future__ import annotations

import argparse
import asyncio
import logging
from typing import List

from .config import AppConfig, load_config
from .payload import build_vcu118_payload
from .plotting import plot_channels
from .udp import (
    create_udp_receiver,
    create_udp_sender,
    receive_n_frames,
    send_payload_via_transport,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("adc_client")


async def run_with_config(cfg: AppConfig) -> None:
    # Prepare UDP receiver first to ensure we don't miss early packets
    rx_transport, _protocol, queue = await create_udp_receiver(
        local_ip=cfg.host.ip,
        local_port=cfg.host.rx_port,
        filter_ip=cfg.rx.expected_from_ip or cfg.device.ip,
        interface=cfg.host.interface,
    )

    try:
        # Build control payload
        payload = build_vcu118_payload(
            frame_size=cfg.tx.frame_size,
            num_frames=cfg.tx.num_frames,
            regim=cfg.tx.regim,
            mode=cfg.tx.mode,
            threshold=cfg.tx.threshold,
        )

        # Launch send and receive concurrently
        recv_task = asyncio.create_task(
            receive_n_frames(
                queue=queue,
                expected_frames=cfg.tx.num_frames,
                expected_frame_size=cfg.tx.frame_size,
                verify_frame_size=cfg.rx.verify_frame_size,
                device_ip=cfg.rx.expected_from_ip or cfg.device.ip,
                timeout_sec=cfg.rx.timeout_sec,
            )
        )
        tx_transport = await create_udp_sender(
            local_ip=cfg.host.ip,
            local_port=cfg.host.tx_port,
            interface=cfg.host.interface,
        )
        send_task = asyncio.create_task(
            send_payload_via_transport(tx_transport, cfg.device.ip, cfg.device.port, payload)
        )

        channels = await recv_task
        await send_task  # ensure any send errors surface

    finally:
        try:
            rx_transport.close()
        finally:
            try:
                tx_transport.close()
            except Exception:
                pass

    # Validate channel lengths for non-empty channels
    non_empty_lengths = {len(ch) for ch in channels if len(ch) > 0}
    if len(non_empty_lengths) > 1:
        lengths_str = ", ".join(sorted(str(x) for x in non_empty_lengths))
        raise ValueError(f"Channel lengths mismatch across non-empty channels: {lengths_str}")

    await send_channels(channels)

    # Plot if enabled
    if cfg.plot.enabled:
        plot_channels(channels, output_path=cfg.plot.output_path)
        logger.info("Saved plot to %s", cfg.plot.output_path)

async def send_channels(channels: list[list[int]]) -> None:
    logger.info("send_channels was called")
    pass

def parse_args(argv: List[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Async UDP client for custom ADC board")
    parser.add_argument(
        "--config",
        required=True,
        help="Path to YAML configuration file",
    )
    return parser.parse_args(argv)


def main(argv: List[str] | None = None) -> None:
    args = parse_args(argv)
    cfg = load_config(args.config)
    asyncio.run(run_with_config(cfg))


if __name__ == "__main__":
    main()
