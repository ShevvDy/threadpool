import queue
import threading
import time

from task import Task
from worker import Worker


_CHECK_WORKER_TICK = 0.1


class ThreadPool:
    """
    Пул потоков (воркеров) с очередью задач. Задачи через submit попадают в очередь,
    которую разбирает loop пула - это еще один отдельный поток. Цикл передает задачи свободным воркерам
    и следит за их состоянием (не улетели ли по таймауту). В случае таймаута вызывает подмену потока в воркере,
    зависшая задача забывается, но поток окончательно не убивается. Воркер без задачи блокируется,
    пока loop не сделает notify (передача задачи или окончание работы).
    """

    def __init__(self, num_threads: int, task_timeout: float = 5.0, max_attempts: int = 3):
        if num_threads < 1:
            raise ValueError("num_threads должен быть не меньше 1")
        if max_attempts < 1:
            raise ValueError("max_attempts должен быть не меньше 1")
        self._task_timeout = task_timeout
        self._max_attempts = max_attempts
        self._queue: queue.Queue = queue.Queue()
        self._free: queue.Queue = queue.Queue()  # очередь свободных воркеров
        self._lock = threading.Lock()
        self._all_done = threading.Condition(self._lock)
        self._pending = 0  # cчетчик незавершенных задач. Нужен для понимания когда пул отработает все
        self._stopping = False
        self._drained = threading.Event()  # событие, означающее что все задачи розданы воркерам
        self._loop_stop = threading.Event()  # окончание цикла (завершение через shutdown или исключение в loop)
        self._last_id = 0
        self._last_check = 0.0
        self._workers = [Worker(idx, self) for idx in range(num_threads)]
        self._loop = threading.Thread(target=self._run_loop, name="pool-main", daemon=True)
        for worker in self._workers:
            worker.start()
        self._loop.start()

    @property
    def workers(self) -> list[Worker]:
        return self._workers

    def submit(self, func, *args, **kwargs) -> Task:
        with self._lock:
            if self._stopping:
                raise RuntimeError("Пул останавливается: новые задачи не принимаются")
            self._last_id += 1
            task = Task(self._last_id, func, args, kwargs, self._max_attempts)
            self._pending += 1
            self._queue.put(task)
        return task

    def wait(self, timeout: float | None = None) -> bool:
        """ожидаем, пока все задачи не будут завершены или не придет событие прерывания цикла"""
        with self._all_done:
            self._all_done.wait_for(
                lambda: self._pending == 0 or self._loop_stop.is_set(), timeout
            )
            return self._pending == 0

    def shutdown(self) -> None:
        """Graceful shutdown: дорабатываем очередь перед остановкой воркеров и цикла"""
        with self._lock:
            self._stopping = True
        self._drained.wait()  # ждем когда задачи закончатся
        for worker in self._workers:
            worker.stop()
        me = threading.current_thread()
        while not self._loop_stop.is_set():
            # ищем потоки, которые еще не завершили свой цикл
            alive = [w.thread for w in self._workers if w.thread is not me and w.thread.is_alive()]
            if not alive:
                break
            # для каждого потока ждем _CHECK_WORKER_TICK сек перед повторной проверкой живости
            for thread in alive:
                thread.join(timeout=_CHECK_WORKER_TICK)
        # сюда попадаем тогда, когда все потоки воркеров завершат свою работу (выйдут из цикла).
        # Помимо воркеров, нужно еще завершить основной цикл самого пула
        self._loop_stop.set()
        if self._loop is not me:
            self._loop.join()

    def _run_loop(self) -> None:
        """Основной цикл пула, который раздает задачи и следит за зависанием потоков"""
        task = None
        try:
            while not self._loop_stop.is_set():
                now = time.time()
                if now - self._last_check >= _CHECK_WORKER_TICK:
                    self._last_check = now
                    for worker in self._workers:
                        worker.check_timeout(now, self._task_timeout)
                if self._stopping and task is None and self._queue.empty():
                    # _stopping устанавливается в shutdown. Когда в очредеи заканчиваются задачи,
                    # мы сообщаем об этом через _drained и shutdown продолжает свою работу
                    self._drained.set()
                if task is None:
                    # берем задачу из очереди
                    try:
                        task = self._queue.get(timeout=_CHECK_WORKER_TICK)
                    except queue.Empty:
                        continue
                # назначаем задачу свободному потоку
                try:
                    worker = self._free.get(timeout=_CHECK_WORKER_TICK)
                except queue.Empty:
                    continue
                worker.give(task)
                task = None
        except BaseException:
            # исключение означает, что основной поток упал. Вместо восстановления отпускаем всех ждущих, желающих завершить свои задачи
            self._loop_stop.set()
            self._drained.set()
            with self._lock:
                self._all_done.notify_all()
            raise

    # API для воркеров

    def worker_free(self, worker: Worker) -> None:
        """воркер освободился и возвращается в очередь свободных"""
        self._free.put(worker)

    def task_done(self) -> None:
        """задача завершила свое выполнение (результат неважен)"""
        with self._lock:
            self._pending -= 1
            if self._pending == 0:  # когда задач не осталось, можем отпустить wait
                self._all_done.notify_all()
