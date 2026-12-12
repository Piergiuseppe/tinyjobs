import _thread
import os
import signal
import socket
import sys
import time
from contextlib import contextmanager, suppress
from threading import Event, current_thread, main_thread
from typing import Any, Callable, Iterator

STOP_SIGNALS = (signal.SIGINT, signal.SIGTERM)


def stop_on_signals(stopped: Event, *, ends_process: bool) -> Callable[[], None]:
    previous = {}
    if current_thread() is main_thread():
        defaults = {signal.SIGINT: signal.default_int_handler}
        if ends_process:
            defaults[signal.SIGTERM] = signal.SIG_DFL
        for number, default in defaults.items():
            if signal.getsignal(number) is default:
                previous[number] = signal.signal(number, lambda *_: stopped.set())

    def restore() -> None:
        for number, handler in previous.items():
            signal.signal(number, handler)

    return restore


@contextmanager
def stop_signals_blocked() -> Iterator[None]:
    before = signal.pthread_sigmask(signal.SIG_BLOCK, STOP_SIGNALS)
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, before)


def ignore_stop_signals() -> None:
    for number in STOP_SIGNALS:
        signal.signal(number, _ignore)
    signal.pthread_sigmask(signal.SIG_UNBLOCK, STOP_SIGNALS)


def _ignore(number: int, frame: Any) -> None:
    return None


def end_when_stdin_closes() -> None:
    with suppress(OSError, ValueError):
        descriptor = sys.stdin.fileno()
        while os.read(descriptor, 4096):
            pass
    os.kill(os.getpid(), signal.SIGTERM)


def own_group() -> None:
    with suppress(OSError):
        os.setpgid(0, 0)


def kill_group(pid: int) -> None:
    with suppress(OSError):
        os.killpg(pid, signal.SIGKILL)


def kill_own_group() -> None:
    if os.getpgrp() == os.getpid():
        with suppress(OSError):
            os.killpg(os.getpgrp(), signal.SIGKILL)


def signal_name(number: int) -> str:
    try:
        return f"{signal.Signals(number).name} ({number})"
    except ValueError:
        return f"signal {number}"

EXIT_FLUSH_SECONDS = 0.5
UNANSWERED_STOP_SECONDS = 0.1

_first_to_exit = _thread.allocate_lock()
_exiting_on: list[int] = []


def exit_cleanly(number: int, frame: Any) -> None:
    if _first_to_exit.acquire(blocking=False):
        _exiting_on.append(_thread.get_ident())
        _flush_within(EXIT_FLUSH_SECONDS)
    elif _exiting_on != [_thread.get_ident()]:
        time.sleep(EXIT_FLUSH_SECONDS)
    os._exit(0)


class _StopsOnOtherThreads:
    def __init__(self) -> None:
        self._channel: tuple[socket.socket, socket.socket] | None = None

    def watch(self) -> None:
        if self._channel is not None:
            return
        reader, writer = socket.socketpair()
        writer.setblocking(False)
        if not _woken_through(writer):
            reader.close()
            writer.close()
            return
        try:
            _thread.start_new_thread(_exit_on_an_unanswered_stop, (reader,))
        except RuntimeError:
            _no_longer_woken_through(writer)
            reader.close()
            return
        self._channel = reader, writer

    def forget(self) -> None:
        channel, self._channel = self._channel, None
        if channel is not None:
            _no_longer_woken_through(channel[1])

    def forked(self) -> None:
        channel, self._channel = self._channel, None
        if channel is not None:
            _no_longer_woken_through(channel[1])
            channel[0].close()


stops_on_other_threads = _StopsOnOtherThreads()

if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=stops_on_other_threads.forked)


def _woken_through(writer: socket.socket) -> bool:
    try:
        before = signal.set_wakeup_fd(writer.fileno(), warn_on_full_buffer=False)
    except (OSError, ValueError):
        return False
    if before == -1:
        return True
    with suppress(OSError, ValueError):
        signal.set_wakeup_fd(before)
    return False


def _no_longer_woken_through(writer: socket.socket) -> None:
    with suppress(OSError, ValueError):
        before = signal.set_wakeup_fd(-1)
        if before not in (-1, writer.fileno()):
            signal.set_wakeup_fd(before)
    writer.close()


def _exit_on_an_unanswered_stop(reader: socket.socket) -> None:
    with reader:
        while received := _received(reader):
            if not _ends_the_process(received[0]):
                continue
            time.sleep(UNANSWERED_STOP_SECONDS)
            if _ends_the_process(received[0]) and not _first_to_exit.locked():
                exit_cleanly(received[0], None)


def _received(reader: socket.socket) -> bytes:
    try:
        return reader.recv(1)
    except OSError:
        return b""


def _ends_the_process(number: int) -> bool:
    return number in STOP_SIGNALS and signal.getsignal(number) is exit_cleanly


def _flush_within(seconds: float) -> None:
    flushed = _thread.allocate_lock()
    flushed.acquire()
    try:
        _thread.start_new_thread(_flush_then_release, (flushed,))
    except RuntimeError:
        _flush_streams()
        return
    flushed.acquire(timeout=seconds)


def _flush_then_release(flushed: Any) -> None:
    try:
        _flush_streams()
    finally:
        flushed.release()


def _flush_streams() -> None:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass
