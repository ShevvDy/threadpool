import threading
import time
from typing import Literal

from task import Task


WorkerState = Literal["starting", "waiting", "running", "stopped"]

_current = threading.local()


def current_task() -> Task | None:
    """хелпер, необходимый для того, чтобы мок-функции знали номер попытки (чтобы упасть ровно на N попытке)"""
    return getattr(_current, "task", None)


class Worker:
    """Воркеры отвечают за один конкретный поток и выполнение задач в нем. Таски распределяет пул,
    поэтому воркер ожидает поступления. За зависанием потоков следит пул, но подмена потока происходит здесь:
    экземпляр класса Worker остается жить дальше, зная, какая задача должна быть выполнена. Подмена сопровождается
    инкрементом версии. Прежний поток нельзя полностью остановить и удалить; поэтому доработав свою задачу,
    он видит, что его подменили, и тихо выходит, не записывая результат."""

    def __init__(self, idx: int, pool):
        self.idx: int = idx
        self.pool = pool
        self.lock = threading.Lock()
        self._ready = threading.Condition(self.lock)  # тоже lock, но более хитрый
        self.version: int = 0
        self.thread: threading.Thread | None = None
        self.state: WorkerState = "starting"
        self.task: Task | None = None
        self.task_started: float | None = None
        self.stopping = False

    def _run_loop(self, version: int) -> None:
        with self.lock:
            task = self.task
        while True:
            if task is None:
                self.pool.worker_free(self)  # сообщаем пулу, что воркер свободен
                with self._ready:
                    while self.task is None and not self.stopping:
                        self.state = "waiting"
                        self._ready.wait()  # поток воркера падает в блок, пока пул не сделает notify. После этого выполнение продолжится
                    task = self.task
                if task is None:  # пул запустил воркера, а задачи нет - значит, пул остановлен
                    with self.lock:
                        self.state = "stopped"
                    return
            # здесь задача уже точно есть
            with self.lock:
                self.state = "running"
                self.task_started = time.time()
            _current.task = task
            task(self.lock)
            _current.task = None
            outcome = self._finish(task, version)
            if outcome == "exit":
                return
            elif outcome == "next":
                task = None
            # при retry задача останется и прогонится еще раз

    def _finish(self, task: Task, version: int) -> Literal["exit", "retry", "next"]:
        """проверяет результат выполнения функции и говорит потоку, что делать дальше"""
        with self.lock:
            if version != self.version:  # поток уже подменили, воркер не ждет результата. Завершаем текущий поток
                return "exit"
            if task.status == "pending":  # попытка не удалась - повторяем в этом же потоке
                return "retry"
            self.task = None
            self.task_started = None
            self.state = "waiting"
        self.pool.task_done()  # сообщаем пулу, что задача завершена (успех неважен)
        return "next"

    def _spawn(self, task: Task | None) -> None:
        """создает новый поток"""
        self.version += 1
        self.state = "starting"
        self.task = task  # новый поток возьмёт задачу отсюда при старте, минуя give() - это необходимо для подмены
        self.task_started = None
        thread = threading.Thread(
            target=self._run_loop, args=(self.version,), name=f"worker-{self.idx} (v{self.version})", daemon=True,
        )
        thread.start()
        self.thread = thread  # после start(): self.thread — всегда запущенный поток

    # API для пула

    def start(self) -> None:
        with self.lock:
            self._spawn(None)

    def give(self, task: Task) -> None:
        """пул передает задачу воркеру"""
        with self._ready:
            self.task = task
            self._ready.notify()  # отпускает лок на _ready.wait()

    def stop(self) -> None:
        """пул останавливает воркер, ждущий поток просыпается и выходит"""
        with self._ready:
            self.stopping = True
            self._ready.notify_all()  # отпускает лок на _ready.wait()

    def check_timeout(self, now: float, timeout: float) -> None:
        """проверка зависания потока из пула: если задача выполняется дольше timeout сек - поток подменяется"""
        with self.lock:
            if self.state != "running":
                return
            task = self.task
            if task.closed or now - self.task_started < timeout:
                return
            if task.attempts < task.max_attempts:
                self._spawn(task)  # запускаем повтор в новом потоке
                return
            task.fail()  # попытки исчерпаны
            self._spawn(None)  # запускаем пустой поток, который будет ждать задачу от пула
        self.pool.task_done()
