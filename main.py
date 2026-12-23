"""Программа для пула потоков: миллион разных задач.

Почти все задачи — короткие вычисления трёх видов. Каждая 250-тысячная — специальная:
блокирующая дольше лимита, падающая, зависшая навсегда или ставящая в очередь другие задачи.
Программа отправляет их, ждёт окончания и печатает отчёт: совпало ли всё с ожидаемым.
Это единственная проверка пула: при расхождениях программа завершается с кодом 1.
"""

import sys
import threading
import time

from thread_pool import ThreadPool
from worker import current_task

NUM_THREADS = 4
NUM_TASKS = 1_000_000
TASK_TIMEOUT = 5.0
LAST_BATCH = 100        # последняя сотня отправляется прямо перед shutdown()
EVERY = NUM_TASKS // 4  # каждая специальная задача встречается среди миллиона четыре раза

# остаток от деления номера задачи на EVERY → вид специальной задачи
SPECIALS = {7: "блокирующая", 13: "падающая дважды", 21: "безнадёжная",
            33: "зависшая навсегда", 55: "ставящая задачи", 77: "падающая, затем зависающая"}


# ---- обычные задачи: короткое вычисление, вид зависит от номера ----

def squares(n):
    return sum(i * i for i in range(n % 100))


def cubes(n):
    return sum(i * i * i for i in range(n % 100))


def odds(n):
    return sum(range(1, 2 * (n % 100), 2))


COMPUTES = (squares, cubes, odds)
ANSWERS = [[func(n) for n in range(100)] for func in COMPUTES]


def bulk(i, results):
    """Записывает ответ вместе с номером попытки: так видны и потерянные задачи, и повторные выполнения."""
    results[i] = (COMPUTES[i % 3](i), current_task().attempts)


# ---- специальные задачи ----

def blocking(threads):
    """Первая попытка спит дольше лимита: поток подменяют, вторая доводит задачу."""
    threads.append(threading.current_thread().name)
    if current_task().attempts == 1:
        time.sleep(TASK_TIMEOUT + 1)
        return "поздний результат снятого потока"
    return "результат подмены"


def flaky(threads):
    """Падает две попытки подряд: поток остаётся жив, третья попытка выполняется в нём же."""
    threads.append(threading.current_thread().name)
    if current_task().attempts < 3:
        raise RuntimeError("неудачная попытка")


def flaky_then_slow(threads):
    """Падает, затем зависает: повтор идёт в том же потоке, а зависший повтор — уже в подмене."""
    threads.append(threading.current_thread().name)
    if current_task().attempts == 1:
        raise RuntimeError("неудачная попытка")
    if current_task().attempts == 2:
        time.sleep(TASK_TIMEOUT + 1)


def hopeless():
    raise ValueError("эта задача не выполняется никогда")


def stuck():
    threading.Event().wait()  # никогда не завершается: каждый поток, взявший задачу, подменяют


def parent(pool, depth, created, executed, lock):
    """Пока глубина меньше двух, ставит в очередь две такие же задачи."""
    if depth < 2:
        with lock:
            created[0] += 2
        for _ in range(2):
            pool.submit(parent, pool, depth + 1, created, executed, lock)
    with lock:
        executed[0] += 1


def slow(i, done):
    time.sleep(0.005)
    done.append(i)


# ---- служебное ----

def replacements(pool):
    return sum(worker.version - 1 for worker in pool.workers)


def wait_states(pool, state, timeout=1.0):
    """Ждёт, пока все воркеры не окажутся в состоянии state."""
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if all(worker.state == state for worker in pool.workers):
            return True
        time.sleep(0.01)
    return False


def main():
    # Иначе кириллица в Git Bash на Windows превращается в кракозябры.
    sys.stdout.reconfigure(encoding="utf-8")
    failures = []

    def check(label, ok, detail=""):
        print(f"  {label} — {'ок' if ok else 'РАСХОЖДЕНИЕ' + (f' ({detail})' if detail else '')}")
        if not ok:
            failures.append(label)

    pool = ThreadPool(NUM_THREADS, task_timeout=TASK_TIMEOUT)
    print(f"Пул: {NUM_THREADS} воркера, лимит задачи {TASK_TIMEOUT:g} с, попыток на задачу 3")
    check("без задач все воркеры ждут", wait_states(pool, "waiting"))

    # ---- миллион задач: 999 900 сейчас, последняя сотня — перед shutdown() ----
    first = NUM_TASKS - LAST_BATCH
    results = [None] * first
    special = {name: [] for name in SPECIALS.values()}
    created = [4]  # столько задач «ставящая задачи» отправляет сама программа
    executed = [0]
    lock = threading.Lock()

    started = time.perf_counter()
    for i in range(first):
        kind = SPECIALS.get(i % EVERY)
        if kind is None:
            pool.submit(bulk, i, results)
            continue
        threads = []  # имена потоков, в которых шли попытки
        if kind == "блокирующая":
            task = pool.submit(blocking, threads)
        elif kind == "падающая дважды":
            task = pool.submit(flaky, threads)
        elif kind == "падающая, затем зависающая":
            task = pool.submit(flaky_then_slow, threads)
        elif kind == "безнадёжная":
            task = pool.submit(hopeless)
        elif kind == "зависшая навсегда":
            task = pool.submit(stuck)
        else:  # ставящая задачи
            task = pool.submit(parent, pool, 0, created, executed, lock)
        special[kind].append((task, threads))

    print(f"Отправлено {first} задач за {time.perf_counter() - started:.2f} с; ожидание окончания")
    deadline = started + 600  # страховка: если пул сломался, не ждать вечно
    while not pool.wait(timeout=5.0) and time.perf_counter() < deadline:
        ordinary = first - sum(len(items) for items in special.values())
        print(f"  {time.perf_counter() - started:5.1f} с: вычисления выполнены "
              f"{ordinary - results.count(None)} из {ordinary}, подмен потоков {replacements(pool)}")
    print(f"Все задачи исполнены за {time.perf_counter() - started:.1f} с")

    # ---- отчёт: каждая специальная задача дошла до своего итога ----
    print("Отчёт:")
    ordinary = first - sum(len(items) for items in special.values())
    lost = wrong = repeated = 0
    for i in range(first):
        if i % EVERY in SPECIALS:
            continue
        result = results[i]
        if result is None:
            lost += 1
        elif result[0] != ANSWERS[i % 3][i % 100]:
            wrong += 1
        elif result[1] != 1:
            repeated += 1
    check(f"вычислительные задачи: все {ordinary} выполнены, каждый ответ верный, по одному разу",
          lost == wrong == repeated == 0, f"потеряно {lost}, неверных ответов {wrong}, повторов {repeated}")

    items = special["блокирующая"]
    check(f"блокирующие ({len(items)} шт.): доведены подменой со второй попытки, "
          f"поздний результат снятого потока отброшен",
          all(t.status == "finished" and t.attempts == 2 and t.result == "результат подмены"
              and len(threads) == 2 and threads[0] != threads[1] for t, threads in items),
          ", ".join(f"#{t.id} {t.status}, попыток {t.attempts}" for t, _ in items))
    print(f"    попытки одной из них шли в потоках: {' -> '.join(items[0][1])}")

    items = special["падающая дважды"]
    check(f"падающие дважды ({len(items)} шт.): выполнены с третьей попытки в том же потоке, без подмены",
          all(t.status == "finished" and t.attempts == 3 and len(t.errors) == 2
              and len(threads) == 3 and len(set(threads)) == 1 for t, threads in items),
          ", ".join(f"#{t.id} {t.status}, попыток {t.attempts}" for t, _ in items))
    print(f"    попытки одной из них шли в потоках: {' -> '.join(items[0][1])}")

    items = special["падающая, затем зависающая"]
    check(f"падающие, затем зависающие ({len(items)} шт.): выполнены с третьей попытки, "
          f"зависший повтор довела подмена",
          all(t.status == "finished" and t.attempts == 3 and len(t.errors) == 1
              and len(threads) == 3 and threads[0] == threads[1] != threads[2] for t, threads in items),
          ", ".join(f"#{t.id} {t.status}, попыток {t.attempts}" for t, _ in items))

    items = special["безнадёжная"]
    check(f"безнадёжные ({len(items)} шт.): провалены после трёх попыток, пул не задет",
          all(t.status == "failed" and t.attempts == 3
              and [type(e).__name__ for e in t.errors] == ["ValueError"] * 3 for t, _ in items),
          ", ".join(f"#{t.id} {t.status}, попыток {t.attempts}" for t, _ in items))

    items = special["зависшая навсегда"]
    check(f"зависшие навсегда ({len(items)} шт.): провалены после трёх подмен",
          all(t.status == "failed" and t.attempts == 3 for t, _ in items),
          ", ".join(f"#{t.id} {t.status}, попыток {t.attempts}" for t, _ in items))

    items = special["ставящая задачи"]
    check(f"ставящие задачи ({len(items)} шт.): выполнены вместе со всеми потомками",
          all(t.status == "finished" for t, _ in items) and created[0] == executed[0] == 4 * 7,
          f"создано {created[0]}, выполнено {executed[0]}, ожидалось 28")

    failed = sum(t.status == "failed" for items in special.values() for t, _ in items)
    print(f"  из {first} отправленных задач выполнено {first - failed}, провалено {failed}; "
          f"ещё {executed[0]} задач поставлены в очередь самими задачами")

    check("после миллиона воркеры снова ждут задачи", wait_states(pool, "waiting"))
    expected = 4 * (1 + 3 + 1)  # блокирующая — 1 подмена, зависшая — 3, «падающая, затем зависающая» — 1
    check(f"потоков подменено по таймауту: {replacements(pool)}, ожидалось {expected}",
          replacements(pool) == expected)

    # ---- остановка во время работы: отправляем последнюю сотню и сразу shutdown() ----
    print()
    done = []
    for i in range(LAST_BATCH - 1):
        pool.submit(slow, i, done)
    last_stuck = pool.submit(stuck)  # из-за неё shutdown() не может вернуться раньше трёх попыток
    started = time.perf_counter()
    pool.shutdown()
    print(f"shutdown() во время работы {LAST_BATCH} задач вернулся через {time.perf_counter() - started:.1f} с")

    check(f"последние {LAST_BATCH - 1} коротких задач доработаны до конца, каждая по одному разу",
          sorted(done) == list(range(LAST_BATCH - 1)))
    check("зависшая из последней сотни провалена после трёх попыток",
          last_stuck.status == "failed" and last_stuck.attempts == 3)
    check("после shutdown() потоки воркеров остановлены",
          all(not worker.thread.is_alive() for worker in pool.workers)
          and [worker.state for worker in pool.workers] == ["stopped"] * NUM_THREADS)
    check(f"всего потоков подменено: {replacements(pool)}, ожидалось {expected + 3}",
          replacements(pool) == expected + 3)
    try:
        pool.submit(slow, 0, done)
        accepted = True
    except RuntimeError:
        accepted = False
    check("после shutdown() новые задачи не принимаются", not accepted)

    print()
    if failures:
        print(f"Итог: расхождений — {len(failures)}")
        sys.exit(1)
    print("Итог: расхождений нет")


if __name__ == "__main__":
    main()
