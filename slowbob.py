import socket
import time
import numpy as np
from typing import List, Dict
import asyncio
from pydantic import BaseModel
import yaml


class DACBoardConfig(BaseModel):
    interface: str = "lo"
    dst_ip: str = "127.0.0.1"
    host_ip: str = "127.0.0.1"
    channel_port: int = 1000
    command_port: int = 2000
    chunk_size: int = 1400
    host_port: int = 3000

    @classmethod
    def load_from_yaml(cls, file_path: str) -> 'DACBoardConfig':
        """Class method for loading configuration from YAML file"""
        with open(file_path, 'r') as file:
            config_data = yaml.safe_load(file)
        return cls(**config_data)


class FifoState(BaseModel):
    fifo_addr: int
    fifo_full: bool
    fifo_empty: bool
    fifo_count: int


class SysrefDataClass(BaseModel):
    signature: str
    sysref_counter: int
    fifo_dict: dict[int, FifoState]


class UdpDeviceClient:
    HELLO_SIGNATURE = b"ARTIX-7 RUN"
    BYE_SIGNATURE = b"ARTIX-7 STOP"

    def __init__(self, config: DACBoardConfig):
        self.config = config
        self.interface = config.interface
        self.dst_ip = config.dst_ip
        self.host_ip = config.host_ip
        self.channel_port = config.channel_port
        self.command_port = config.command_port
        self.chunk_size = config.chunk_size
        self.host_port = config.host_port

        # карта: канал -> порт
        self.port_map: Dict[int, int] = {ch: self.channel_port + ch for ch in range(32)}

        # сокет для отправки
        self.send_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.send_sock.setsockopt(socket.SOL_SOCKET, 25, self.interface.encode() + b'\0')
        self.send_sock.bind((self.host_ip, self.host_port))

        # история fifo
        self.fifo_history: List[List[int]] = []

        # для асинхронного приема
        self.receive_loop = None
        self.receive_transport = None
        self.latest_sysref_data = None
        self.running = False
        self.hello_received = asyncio.Event()  # Событие для ожидания ответа на HELLO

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

    class UDPHandler(asyncio.DatagramProtocol):
        def __init__(self, client):
            self.client = client

        def datagram_received(self, data, addr):
            """Этот метод вызывается автоматически при получении данных"""
            try:
                if len(data) != 31:
                    raise ValueError(f"Ожидается 31 байт, получено {len(data)}")
                # Парсим данные
                signature = data[0:7].decode('ascii')
                fifo_dict = {}
                sysref_counter = (data[7] << 24) | (data[8] << 16) | (data[9] << 8) | data[10]

                # Парсим 32 FIFO
                for fifo_index in range(1):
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
                #
                #                     print(f'''signature={signature}
                # sysref_counter={sysref_counter}
                # fifo_addr={fifo_addr}
                # fifo_full={fifo_full}
                # fifo_empty={fifo_empty}
                # fifo_count={fifo_count}''')

                # Сохраняем данные
                self.client.latest_sysref_data = SysrefDataClass(
                    signature=signature,
                    sysref_counter=sysref_counter,
                    fifo_dict=fifo_dict
                )

                # Обновляем историю
                fifo_counts = [state.fifo_count for state in fifo_dict.values()]
                self.client.fifo_history.append(fifo_counts)

                # Устанавливаем событие что получили ответ на HELLO
                if not self.client.hello_received.is_set():
                    self.client.hello_received.set()
                    print(f"[HELLO_ACK] Получен ответ на HELLO-пакет: счетчик={sysref_counter}")

                print(f"[STATUS] Получен статус FIFO: счетчик={sysref_counter}, FIFO[0]={fifo_counts[0]}")

            except Exception as e:
                print(f"Ошибка при разборе пакета: {e}")

    async def start_receiver(self):
        """Запускаем поток приема через UDPHandler"""
        loop = asyncio.get_running_loop()

        # Создаем endpoint для приема
        self.receive_transport, protocol = await loop.create_datagram_endpoint(
            lambda: self.UDPHandler(self),
            local_addr=(self.host_ip, self.host_port + 1)
        )

        # Настраиваем интерфейс
        sock = self.receive_transport.get_extra_info('socket')
        sock.setsockopt(socket.SOL_SOCKET, 25, self.interface.encode() + b'\0')
        print(f"[RECEIVER] Приемник запущен на {self.host_ip}:{self.host_port + 1}")

    async def send_data_matrix(self, data_matrix: np.ndarray):
        """Поток отправки данных"""
        assert data_matrix.shape[0] == 32, "Должно быть 32 канала"

        positions = [0] * 32
        active = True

        print("[SENDER] Начало отправки данных...")

        while active and self.running:
            active = False
            for ch in range(1):  # По всем каналам
                row = data_matrix[ch]
                pos = positions[ch]

                if pos >= len(row):
                    continue

                active = True
                # Берем кусок данных
                chunk = row[pos:pos + self.chunk_size].astype(np.int16).tobytes()
                positions[ch] += len(chunk)

                # Отправляем
                port = self.port_map[ch]
                self.send_sock.sendto(chunk, (self.dst_ip, port))

                if ch == 0:  # Логируем только первый канал
                    print(f"[DATA] Канал {ch}, {len(chunk)} байт → порт {port}")

                # Регулируем темп
                delay = self.adjust_rate()
                await asyncio.sleep(0.1)

        print("[SENDER] Все данные отправлены")

    async def wait_for_hello_response(self, timeout: float = 5.0):
        """Ожидаем ответ на HELLO-пакет"""
        print(f"[HELLO] Ожидаем ответ в течение {timeout} секунд...")
        try:
            await asyncio.wait_for(self.hello_received.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            print("[HELLO] Таймаут ожидания ответа на HELLO-пакет")
            return False

    async def run_async(self, data_matrix: np.ndarray):
        """Асинхронный основной цикл"""
        self.running = True

        # Запускаем приемник
        await self.start_receiver()

        # Ждем команды пользователя
        while self.running:
            cmd = await asyncio.get_event_loop().run_in_executor(
                None, input, "Введите 'start' для начала передачи или 'quit' для выхода: "
            )

            cmd = cmd.strip()
            if cmd == "quit":
                print("Завершение работы.")
                break
            if cmd != "start":
                continue

            # Сбрасываем событие перед отправкой HELLO
            self.hello_received.clear()

            # Отправляем HELLO
            self.send_hello()
            time.sleep(3)
            self.send_hello()

            # Ждем ответ на HELLO-пакет
            hello_ack = await self.wait_for_hello_response(timeout=5.0)

            if not hello_ack:
                print("[ERROR] Не получен ответ на HELLO-пакет. Прерываем отправку.")
                continue

            # После получения ответа на HELLO запускаем отправку данных
            print("[SUCCESS] Получен ответ на HELLO, начинаем отправку данных...")
            await self.send_data_matrix(data_matrix.copy())
            print("[DONE] Все данные переданы")
            self.running = False
        self.__del__()

    def run(self, data_matrix: np.ndarray):
        """Синхронный запуск"""
        asyncio.run(self.run_async(data_matrix))

    def __del__(self):
        self.running = False
        if self.receive_transport:
            self.receive_transport.close()
        if self.send_sock:
            self.send_bye()
            self.send_bye()
            self.send_bye()
            self.send_bye()
            self.send_sock.close()


if __name__ == "__main__":
    # пример генерации тестовых данных
    test_data = np.zeros((32, 100), dtype=np.int16)
    for ch in range(32):
        test_data[ch] = np.arange(0, 100, 1, dtype=np.int16)

    config = DACBoardConfig.load_from_yaml("DACBoardConfig.yaml")
    client = UdpDeviceClient(config)
    client.run(test_data)
