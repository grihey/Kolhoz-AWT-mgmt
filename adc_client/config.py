from __future__ import annotations

from pathlib import Path
from typing import Optional

import yaml
from pydantic import BaseModel, Field, field_validator


class EndpointConfig(BaseModel):
    """Network endpoint definition: IP address and UDP port for the device.

    Optionally includes a Linux interface name; however, for the local host
    we use a dedicated HostConfig with separate TX/RX ports.
    """

    ip: str = Field(description="IPv4 address or hostname")
    port: int = Field(ge=1, le=65535, description="UDP port number")
    interface: Optional[str] = Field(
        default=None,
        description="Linux interface name to bind socket to (e.g., 'eth0')",
    )

    @field_validator("ip")
    @classmethod
    def _strip_ip(cls, value: str) -> str:
        return value.strip()


class TxConfig(BaseModel):
    """Transmit parameters for the control payload sent to the ADC board."""

    frame_size: int = Field(ge=0, le=0xFFFF, description="Bytes per frame (fits in 2 bytes)")
    num_frames: int = Field(ge=0, le=0xFFFFFFFF, description="Number of frames to expect")
    regim: int = Field(ge=0, le=0xFF)
    mode: int = Field(ge=0, le=0xFF)
    threshold: int = Field(ge=0, le=0xFF)


class RxConfig(BaseModel):
    """Receive-side behavior and safeguards."""

    timeout_sec: float = Field(default=10.0, gt=0, description="Overall receive timeout")
    verify_frame_size: bool = Field(
        default=False,
        description="If true, verify each incoming datagram length against expected size",
    )
    expected_from_ip: Optional[str] = Field(
        default=None, description="If set, accept datagrams only from this IPv4 address"
    )


class PlotConfig(BaseModel):
    """Plotting options for the aggregated channel data."""

    enabled: bool = Field(default=True)
    output_path: str = Field(default="adc_plot.png")


class HostConfig(BaseModel):
    """Local host configuration with separate RX and TX ports.

    interface (Linux only) binds all socket ops on the created sockets to a
    specific physical interface (SO_BINDTODEVICE).
    """

    ip: str = Field(description="Local IPv4 address or hostname to bind")
    rx_port: int = Field(ge=1, le=65535, description="Local UDP port to receive on")
    tx_port: int = Field(ge=1, le=65535, description="Local UDP port to send from")
    interface: Optional[str] = Field(
        default=None,
        description="Linux interface name to bind sockets to (e.g., 'eth0')",
    )

    @field_validator("ip")
    @classmethod
    def _strip_ip(cls, value: str) -> str:
        return value.strip()


class AppConfig(BaseModel):
    """Top-level application configuration parsed from YAML."""

    host: HostConfig = Field(description="Local host bind address and TX/RX ports")
    device: EndpointConfig = Field(description="Remote ADC board UDP address/port")
    tx: TxConfig
    rx: RxConfig = Field(default_factory=RxConfig)
    plot: PlotConfig = Field(default_factory=PlotConfig)


def load_config(path: str | Path) -> AppConfig:
    """Load application configuration from a YAML file into a Pydantic model."""
    path = Path(path)
    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return AppConfig.model_validate(data)
