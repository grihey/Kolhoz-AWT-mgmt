import time
import numpy as np
import socket
import asyncio
import yaml
import datetime
import atexit

from pydantic import BaseModel
from typing import List, Dict


class DACBoardConfig(BaseModel):
    interface: str = "lo"
    dst_ip: str = "127.0.0.1"
    host_ip: str = "127.0.0.1"
    channel_port: int = 1000
    command_port: int = 2000
    chunk_size: int = 1400
    host_tx_port: int = 3000
    host_rx_port: int = 3001
    wake: bool = False

    @classmethod
    def load_from_yaml(cls, file_path: str) -> 'DACBoardConfig':
        """Class method for loading configuration from YAML file"""
        with open(file_path, 'r') as file:
            config_data = yaml.safe_load(file)
        return cls(**config_data)

class TestChanData(BaseModel):
    size: int
    minval: int
    maxval: int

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
    HELLO_SIGNATURE = b"ARTIX-7 RUN 012345678987654321"
    BYE_SIGNATURE = b"ARTIX-7 STOP 012345678987654321"

    def __init__(self, config: DACBoardConfig):
        self.config = config
        self.interface = config.interface
        self.dst_ip = config.dst_ip
        self.host_ip = config.host_ip
        self.channel_port = config.channel_port
        self.command_port = config.command_port
        self.chunk_size = config.chunk_size
        self.host_tx_port = config.host_tx_port
        self.host_rx_port = config.host_rx_port
        self.wake = config.wake
        self.start_time = 0

        # карта: канал -> порт
        self.port_map: Dict[int, int] = {ch: self.channel_port + ch for ch in range(32)}

        # сокет для отправки
        self.send_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.send_sock.setsockopt(socket.SOL_SOCKET, 25, self.interface.encode() + b'\0')
        self.send_sock.bind((self.host_ip, self.host_tx_port))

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
            self.start_time = datetime.datetime.now()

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

                #     print(f'''signature={signature}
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

                print(
                    f"[STATUS] Получен статус FIFO: счетчик={sysref_counter},"
                    f" FIFO[0]={fifo_counts[0]}, ts : {(datetime.datetime.now() - self.start_time).total_seconds()}")

            except Exception as e:
                print(f"Ошибка при разборе пакета: {e}")

    async def start_receiver(self):
        """Запускаем поток приема через UDPHandler"""
        loop = asyncio.get_running_loop()

        # Создаем endpoint для приема
        self.receive_transport, protocol = await loop.create_datagram_endpoint(
            lambda: self.UDPHandler(self),
            local_addr=(self.host_ip, self.host_rx_port)
        )

        # Настраиваем интерфейс
        sock = self.receive_transport.get_extra_info('socket')
        sock.setsockopt(socket.SOL_SOCKET, 25, self.interface.encode() + b'\0')
        print(f"[RECEIVER] Приемник запущен на {self.host_ip}:{self.host_rx_port}")

    async def send_data_matrix(self, data_matrix: np.ndarray):
        """Поток отправки данных"""
        assert len(data_matrix) == 32, "Должно быть 32 канала"

        positions = [0] * 32
        active = True

        sent_packets = 0
        print("[SENDER] Начало отправки данных...")
        self.start_time = datetime.datetime.now()

        while active and self.running:
            active = False
            for ch in range(32):  # !!! dont forget to return 32 chan logic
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
                sent_packets += 1
                self.send_sock.sendto(chunk, (self.dst_ip, port))
                await asyncio.sleep(0)

                print(
                    f"[DATA] Канал {ch}, {len(chunk)} байт → порт {port},"
                    f" ts : {(datetime.datetime.now() - self.start_time).total_seconds()}")

                # Регулируем темп
                # delay = self.adjust_rate()
                # await asyncio.sleep(2)

        print("[SENDER] Все данные отправлены")
        print('---------------------')
        print((datetime.datetime.now() - self.start_time).total_seconds())
        print('---------------------')
        print(f"sent : {sent_packets}")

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
        self.running = True
        await self.start_receiver()

        if self.wake:
            self.send_hello()
            await asyncio.sleep(3)

        while self.running:
            self.send_bye()
            cmd = await asyncio.get_event_loop().run_in_executor(
                None, input, "Введите 'start' для начала передачи или 'quit' для выхода: "
            )

            cmd = cmd.strip()
            if cmd == "quit":
                print("Завершение работы.")
                break
            if cmd != "start":
                continue

            self.hello_received.clear()
            self.send_hello()

            hello_ack = await self.wait_for_hello_response(timeout=5.0)
            if not hello_ack:
                print("[ERROR] Не получен ответ на HELLO-пакет. Прерываем отправку.")
                continue

            print("[SUCCESS] Получен ответ на HELLO, начинаем отправку данных...")

            # Создаём задачу отправки (она не блокирует приём пакетов)
            # .copy() burdens performance a lot. Can we avoid to use copy?
            sender_task = asyncio.create_task(self.send_data_matrix(data_matrix.copy()))

            # Пока идёт передача, параллельно ждём, пока она завершится
            await sender_task

            print("[DONE] Все данные переданы")
            self.send_bye()

        self.running = False

    def run(self, data_matrix: np.ndarray):
        """Синронный запуск"""
        asyncio.run(self.run_async(data_matrix))

    def __del__(self):
        self.running = False
        if self.receive_transport:
            self.receive_transport.close()
        if self.send_sock:
            self.send_bye()
            self.send_sock.close()

        print('---------------------')
        print((datetime.datetime.now() - self.start_time.now()).total_seconds())

''' Generates data for one channel with specified range and size.
    Remember that function implies dtype of result array as uint16
'''
def generate_chan_data(size: int, minval: int, maxval: int):
    dots_in_period = maxval + 1
    one_period = np.linspace(minval, maxval, dots_in_period, dtype=np.uint16)
    repeats = size // dots_in_period
    remainder = size % dots_in_period
    data = np.tile(one_period, repeats)
    if remainder > 0:
        data = np.concatenate((data, one_period[:remainder]))
    return data

def prepare_test_data(chan_dict):
    test_data = [[] for _ in range(32)]
    for i in chan_dict:
        test_data[i] = generate_chan_data(
                        chan_dict[i].size,
                        chan_dict[i].minval,
                        chan_dict[i].maxval)
    return test_data

if __name__ == "__main__":
    # пример генерации тестовых данных
    chan_dict = {
            0:   TestChanData(size = 1400 * 1000 * 100, minval = 0, maxval = 16383),
            16:  TestChanData(size = 1400 * 1000 * 100, minval = 2048, maxval = 8192),
    }
    test_data = prepare_test_data(chan_dict)

    config = DACBoardConfig.load_from_yaml("DACBoardConfig.yaml")
    client = UdpDeviceClient(config)
    atexit.register(cleanup, client)
    client.run(test_data)

def cleanup(udpclient):
    udpclient.send_bye()
