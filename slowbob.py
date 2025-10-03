import socket
import time
import select
import numpy as np
from typing import List, Dict
import asyncio
from pydantic import BaseModel


class FifoState(BaseModel):
    fifo_addr: int
    fifo_full: bool
    fifo_empty: bool
    fifo_count: int


class SysrefDataClass(BaseModel):
    signature: str
    sysref_counter: int
    fifo_dict: dict[int, FifoState]

    # @field_validator("signature")
    # @classmethod
    # def validate_signature(self):
    #     if self.signature != 'ARTIX-7':
    #         raise ValueError(f"Неверная сигнатура: {self.signature}")


class UdpDeviceClient:
    HELLO_SIGNATURE = b"ARTIX-7 RUN"
    BYE_SIGNATURE = b"ARTIX-7 STOP"

    def __init__(self, interface: str, dst_ip: str, host_ip: str, channel_port: int, command_port: int = 2000,
                 chunk_size: int = 1400,
                 host_port: int = 3000):
        self.interface = interface
        self.dst_ip = dst_ip
        self.channel_port = channel_port
        self.command_port = command_port
        self.host_ip = host_ip

        self.chunk_size = chunk_size

        # карта: канал -> порт
        self.port_map: Dict[int, int] = {ch: channel_port + ch for ch in range(32)}

        # сокет для отправки
        self.send_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.send_sock.setsockopt(socket.SOL_SOCKET, 25, interface.encode() + b'\0')
        self.send_sock.bind((host_ip, host_port))

        # сокет для приёма
        self.recv_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.recv_sock.bind((host_ip, host_port + 1))  # слушаем на host порту + 1
        self.recv_sock.settimeout(1.0)
         self.recv_sock.setsockopt(socket.SOL_SOCKET, 25, interface.encode() + b'\0')

        # история fifo
        self.fifo_history: List[List[int]] = []

    def send_hello(self):
        self.send_sock.sendto(self.HELLO_SIGNATURE, (self.dst_ip, self.command_port))
        print(f"[HELLO] Привет-пакет отправлен на {self.dst_ip}:{self.command_port}")

    def send_bye(self):
        self.send_sock.sendto(self.BYE_SIGNATURE, (self.dst_ip, self.command_port))
        print(f"[BYE] Пока-пакет отправлен на {self.dst_ip}:{self.command_port}")

    def adjust_rate(self) -> float:
        """Определяем задержку между пакетами по истории FIFO"""
        if not self.fifo_history:
            return 0.001
        fifo = self.fifo_history[-1]
        avg_level = sum(fifo) / len(fifo)
        if avg_level < 10:
            delay = 0.0005
        elif avg_level > 200:
            delay = 0.005
        else:
            delay = 0.001
        return delay

    def receive_data(self, timeout: float = 0.0):
        """Проверить, не пришёл ли новый пакет с состоянием FIFO"""
        data, addr = self.recv_sock.recvfrom(4096)

        if len(data) != 7 + 4 + 32 * 5:
            raise ValueError(f"Ожидается 167 байт, получено {len(data)}")

        # Проверяем сигнатуру
        signature = data[0:7].decode('ascii')
        fifo_dict = {}
        sysref_counter = (data[8] << 24) | (data[9] << 16) | (data[10] << 8) | (data[11])

        # parse 32 FIFO
        for fifo_index in range(32):
            pos = 7 + 4 + fifo_index * 5

            fifo_addr = data[pos]
            fifo_full = bool(data[pos + 1])
            fifo_empty = bool(data[pos + 2])
            fifo_count = (data[pos + 3] << 8) | data[pos + 4]

            fifo_state = FifoState(
                fifo_addr=fifo_addr,
                fifo_full=fifo_full,
                fifo_empty=fifo_empty,
                fifo_count=fifo_count
            )

            fifo_dict[fifo_index] = fifo_state

        return SysrefDataClass(
            signature=signature,
            sysref_counter=sysref_counter,
            fifo_dict=fifo_dict
        )

        return None

    def send_data_matrix(self, data_matrix: np.ndarray):
        """
        Отправка данных, заданных в виде массива формы (32, n).
        Каждый ряд массива = канал.
        """
        assert data_matrix.shape[0] == 32, "Должно быть 32 канала"

        # Счётчики отправленных байт по каждому каналу
        positions = [0] * 32
        n = data_matrix.shape[1]

        active = True
        while active:
            active = False
            for ch in range(1):
                row = data_matrix[ch]
                pos = positions[ch]

                if pos >= len(row):  # данные для канала закончились
                    continue

                active = True
                # берём кусок данных
                chunk = row[pos:pos + self.chunk_size].astype(np.int16).tobytes()
                send_data = [b"" * 6].append(chunk)
                positions[ch] += len(chunk)

                # отправляем по порту соответствующего канала
                port = self.port_map[ch]
                self.send_sock.sendto(chunk, (self.dst_ip, port))
                print(f"[DATA] Канал {ch}, {len(chunk)} байт → порт {port}")

                # проверяем fifo update во время отправки
                sysref_data = self.receive_data(timeout=0.0)

                # регулируем темп
                delay = self.adjust_rate()
                time.sleep(delay)

        print("[DATA] Все данные из матрицы отправлены")

    def run(self, data_matrix: np.ndarray):
        """
        Основной цикл: ждём команду пользователя, потом sysref, потом отправка данных
        """
        while True:
            cmd = input("Введите 'start' для начала передачи или 'quit' для выхода: ").strip()
            if cmd == "quit":
                print("Завершение работы.")
                break
            if cmd != "start":
                continue

            self.send_hello()
            self.send_hello()
            sysref_data = self.receive_data(timeout=5.0)
            if sysref_data is None:
                print("Sysref is None")
                continue

            self.send_data_matrix(data_matrix.copy())
            print("[DONE] Все данные переданы")

    def __del__(self):
        self.send_bye()
        self.recv_sock.close()
        self.send_sock.close()

    # class UDPHandler(asyncio.DatagramProtocol):
    #
    #     def datagram_received(self, data, addr):
    #         print(f"[INTERRUPT] Получено: {data} от {addr}")
    #         # тут можно сделать реакцию (например, изменить глобальный state)
    #
    # async def interrupt_listener(self):
    #     loop = asyncio.get_running_loop()
    #     transport, protocol = await loop.create_datagram_endpoint(
    #         lambda: self.UDPHandler(),
    #         local_addr=("127.0.0.1", 5001)
    #     )


if __name__ == "__main__":
    # пример генерации тестовых данных (32 канала, по 64 значений int16)
    test_data = np.zeros((32, 64), dtype=np.int16)
    for ch in range(32):
        test_data[ch] = np.arange(0, 16383, 256, dtype=np.int16)

    client = UdpDeviceClient(interface="enp1s0f0np0", host_ip="10.0.0.11",
                             dst_ip="10.0.0.10", channel_port=1000, command_port=2000)
    client.run(test_data)
