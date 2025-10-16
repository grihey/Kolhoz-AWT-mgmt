from __future__ import annotations

import struct


def build_vcu118_payload(
    frame_size: int, num_frames: int, regim: int, mode: int, threshold: int
) -> bytes:
    """
    Формирует бинарный payload в формате:
    [17 байт ASCII "vcu118 frame size"]
    [2 байта frame_size]
    [4 байта num_frames]
    [1 байт regim]
    [1 байт mode]
    [1 байт threshold]
    """
    header = b"vcu118 frame size"  # ровно 17 байт
    if len(header) != 17:
        raise ValueError("Header must be exactly 17 bytes long")

    # Проверим диапазоны значений
    if not (0 <= frame_size <= 0xFFFF):
        raise ValueError("frame_size must fit in 2 bytes (0..65535)")
    if not (0 <= num_frames <= 0xFFFFFFFF):
        raise ValueError("num_frames must fit in 4 bytes (0..4294967295)")
    for name, val in {"regim": regim, "mode": mode, "threshold": threshold}.items():
        if not (0 <= val <= 0xFF):
            raise ValueError(f"{name} must fit in 1 byte (0..255)")

    # Сборка payload в big-endian порядке
    payload = struct.pack("!17sHIBBB", header, frame_size, num_frames, regim, mode, threshold)
    return payload
