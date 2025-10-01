import socket
import time
import select
import numpy as np
from typing import List, Dict


class UdpDeviceClient:
    HELLO_SIGNATURE = b"\xAA\x55\xAA\x55HELLO_DEVICE"

    def __init__(self, interface: str, dst_ip: str, base_port: int, chunk_size: int = 1400):
        self.interface = interface
        self.dst_ip = dst_ip
        self.base_port = base_port
        self.chunk_size = chunk_size

        # карта: канал -> порт
        self.port_map: Dict[int, int] = {ch: base_port + ch for ch in range(32)}

        # сокет для отправки
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, 25, interface.encode() + b'\0')

        # сокет для приёма
        self.recv_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.recv_sock.bind(("0.0.0.0", base_port))  # слушаем на базовом порту

        # история fifo
        self.fifo_history: List[List[int]] = []

    def send_hello(self):
        self.sock.sendto(self.HELLO_SIGNATURE, (self.dst_ip, self.base_port))
        print(f"[HELLO] Привет-пакет отправлен на {self.dst_ip}:{self.base_port}")

    def wait_for_sysref_and_fifo(self, timeout: float = 5.0):
        """Ждём первый пакет от устройства: sysref + fifo_state"""
        self.recv_sock.settimeout(timeout)
        try:
            data, addr = self.recv_sock.recvfrom(4096)
            sysref_flag = data[0]
            fifo_levels = list(data[1:33])
            self.fifo_history.append(fifo_levels)
            print(f"[SYSREF] Получено от {addr}: sysref={sysref_flag}, fifo[0:8]={fifo_levels[:8]}")
            return sysref_flag, fifo_levels
        except socket.timeout:
            print("[SYSREF] Таймаут ожидания ответа")
            return None, None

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

    def maybe_receive_fifo_update(self, timeout: float = 0.0):
        """Проверить, не пришёл ли новый пакет с состоянием FIFO"""
        ready, _, _ = select.select([self.recv_sock], [], [], timeout)
        if ready:
            data, addr = self.recv_sock.recvfrom(4096)
            sysref_flag = data[0]
            fifo_levels = list(data[1:33])
            self.fifo_history.append(fifo_levels)
            print(f"[FIFO] Обновление от {addr}: fifo[0:8]={fifo_levels[:8]}")
            return sysref_flag, fifo_levels
        return None, None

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
            for ch in range(32):
                row = data_matrix[ch]
                pos = positions[ch]

                if pos >= len(row):  # данные для канала закончились
                    continue

                active = True
                # берём кусок данных
                chunk = row[pos:pos + self.chunk_size].astype(np.int8).tobytes()
                positions[ch] += len(chunk)

                # отправляем по порту соответствующего канала
                port = self.port_map[ch]
                self.sock.sendto(chunk, (self.dst_ip, port))
                print(f"[DATA] Канал {ch}, {len(chunk)} байт → порт {port}")

                # проверяем fifo update во время отправки
                self.maybe_receive_fifo_update(timeout=0.0)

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
            sysref, fifo = self.wait_for_sysref_and_fifo()
            if not sysref:
                continue

            self.send_data_matrix(data_matrix.copy())
            print("[DONE] Все данные переданы")


if __name__ == "__main__":
    # пример генерации тестовых данных (32 канала, по 5000 значений int8)
    test_data = np.zeros((32, 5000), dtype=np.int8)
    for ch in range(32):
        test_data[ch] = np.arange(5000, dtype=np.int8)

    client = UdpDeviceClient(interface="lo", dst_ip="127.0.0.1", base_port=5000)
    client.run(test_data)
