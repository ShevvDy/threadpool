import threading
from typing import Any, Callable, Literal


TaskStatus = Literal["pending", "running", "finished", "failed"]


class Task:
    def __init__(
            self, task_id: int, func: Callable, args: tuple = (), kwargs: dict | None = None, max_attempts: int = 3
    ):
        self.id: int = task_id
        self.func: Callable = func
        self.args: tuple = args
        self.kwargs: dict = {} if kwargs is None else kwargs
        self.max_attempts: int = max_attempts
        self.attempts: int = 0
        self.errors: list[BaseException] = []
        self.status: TaskStatus = "pending"
        self.result: Any = None
        self.closed: bool = False  # флаг окончания попыток выполнения

    def __call__(self, lock: threading.Lock) -> TaskStatus | None:
        # lock - замок воркера
        with lock:
            if self.closed:
                return self.status
            self.attempts += 1
            attempt = self.attempts
            self.status = "running"
        try:
            result = self.func(*self.args, **self.kwargs)
        except BaseException as exc:
            outcome = ("failed", None, exc)
        else:
            outcome = ("finished", result, None)
        with lock:
            # несовпадение номера попытки означает, что задачу отдали в новый поток (случился таймаут).
            # Воркер уже не ожидает этот результат
            if self.closed or self.attempts != attempt:
                return None
            status, self.result, error = outcome
            if status == "finished" or self.attempts >= self.max_attempts:
                self.closed = True
            else:
                # если выполнение провалилось, но попытки еще есть, то считаем, что задача не завершена
                status = "pending"
            self.status = status
            if error is not None:
                self.errors.append(error)
        return self.status

    def fail(self) -> None:
        """когда последняя попытка падает по таймауту, из пула вызывается эта функция для полного закрытия таски"""
        self.status = "failed"
        self.closed = True
