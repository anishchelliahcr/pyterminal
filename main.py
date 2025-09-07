import pexpect
from pexpect.exceptions import EOF, TIMEOUT
import threading, queue, time, re, sys
from collections import deque
from typing import Optional, Dict, Tuple, List


class InteractiveShell:
    """
    PTY-backed interactive bash with:
      - live capture to an internal queue
      - full transcript history (timestamps)
      - dump(), dump_until_now(), dump_since()
      - wait_for_regex()
      - sendintr() to send Ctrl-C
    It does NOT print to stdout directly (safe for multiple shells).
    """
    def __init__(
        self,
        name: str,
        prompt: str = "<<<READY>>> ",
        history_max_chunks: Optional[int] = None,  # None = unbounded
    ):
        self.name = name
        self.prompt = prompt
        self.child = pexpect.spawn("/bin/bash", ["-i"], encoding="utf-8", timeout=None)

        # Per-shell stream queue for consumers / multiplexer
        self.q: "queue.Queue[str]" = queue.Queue()

        # Rolling history of (timestamp, text)
        self._hlock = threading.Lock()
        self._history: "deque[Tuple[float, str]]" = deque(maxlen=history_max_chunks)

        # Set recognizable prompt and sync once
        self.child.sendline(f'export PS1="{self.prompt}"')
        self.child.expect_exact(self.prompt)

        self._stop = False
        self._pump_thread = threading.Thread(target=self._pump, daemon=True)
        self._pump_thread.start()

    # ------------ internals ------------
    def _append_history(self, text: str):
        if not text:
            return
        with self._hlock:
            self._history.append((time.time(), text))

    def _emit(self, chunk: str):
        self.q.put(chunk)        # for external consumers (e.g., multiplexer)
        self._append_history(chunk)

    def _pump(self):
        while not self._stop:
            try:
                i = self.child.expect([self.prompt, r".+?\r?\n", EOF, TIMEOUT], timeout=0.1)
                if i == 0:
                    before = self.child.before
                    if before:
                        self._emit(before)
                    self._emit("<<PROMPT>>\n")
                elif i == 1:
                    self._emit(self.child.after)
                elif i == 2:
                    self._emit("<<EOF>>\n")
                    break
                else:
                    pass
            except Exception as e:
                self._emit(f"<<ERROR {e}>>\n")
                break

    # ------------ public API ------------
    def run(self, cmd: str) -> None:
        self.child.sendline(cmd)

    def sendintr(self) -> None:
        try:
            self.child.sendintr()
        except Exception:
            pass

    def wait_for_regex(self, pattern: str, timeout: Optional[float] = None) -> str:
        rx = re.compile(pattern)
        buf, start = [], time.time()
        while True:
            if timeout is not None and (time.time() - start) > timeout:
                raise TimeoutError(f"Timeout waiting for: {pattern!r}")
            try:
                chunk = self.q.get(timeout=0.2)
            except queue.Empty:
                continue
            buf.append(chunk)
            if rx.search(chunk):
                return "".join(buf)

    def flush_now(self, max_loops: int = 64) -> None:
        # Drain immediate PTY bytes (non-blocking)
        for _ in range(max_loops):
            try:
                chunk = self.child.read_nonblocking(4096, timeout=0)
                self.q.put(chunk)
                self._append_history(chunk)
            except TIMEOUT:
                break
            except EOF:
                self._emit("<<EOF>>\n")
                break
        # Sweep any pending queue items into history, then requeue
        swept: List[str] = []
        while True:
            try:
                swept.append(self.q.get_nowait())
            except queue.Empty:
                break
        for s in swept:
            self._append_history(s)
            self.q.put(s)

    def dump(self) -> str:
        self.flush_now()
        with self._hlock:
            return "".join(text for _, text in self._history)

    def dump_until_now(self) -> str:
        cutoff = time.time()
        self.flush_now()
        with self._hlock:
            return "".join(text for ts, text in self._history if ts <= cutoff)

    def dump_since(self, since_ts: float) -> str:
        self.flush_now()
        with self._hlock:
            return "".join(text for ts, text in self._history if ts >= since_ts)

    def close(self) -> None:
        self._stop = True
        try:
            self.child.sendline("exit")
        except Exception:
            pass
        try:
            self.child.close(force=True)
        except Exception:
            pass


class LogMultiplexer:
    """
    Single place to render outputs from multiple InteractiveShells without interleaving.
    - Adds per-shell prefixes.
    - Uses a print lock to keep lines intact.
    - Can also tee to per-shell files if desired.
    """
    def __init__(self, prefix_width: int = 10, tee_files: Optional[Dict[str, str]] = None):
        self._print_lock = threading.Lock()
        self._threads: List[threading.Thread] = []
        self._stop = False
        self.prefix_width = prefix_width
        self.tee_files = tee_files or {}
        self._files: Dict[str, any] = {}

    def add_shell(self, shell: InteractiveShell):
        # Open tee file if configured
        f = None
        if shell.name in self.tee_files:
            f = open(self.tee_files[shell.name], "a", encoding="utf-8", buffering=1)
        self._files[shell.name] = f

        t = threading.Thread(target=self._drain_shell, args=(shell,), daemon=True)
        t.start()
        self._threads.append(t)

    def _drain_shell(self, shell: InteractiveShell):
        prefix = f"[{shell.name}]".ljust(self.prefix_width)
        f = self._files.get(shell.name)
        try:
            while not self._stop:
                chunk = shell.q.get()  # blocks until something arrives
                # Print atomically with a lock
                with self._print_lock:
                    sys.stdout.write(f"{prefix} {chunk}")
                    sys.stdout.flush()
                    if f:
                        f.write(chunk)
                        f.flush()
        except Exception as e:
            with self._print_lock:
                sys.stdout.write(f"{prefix} <<MUX ERROR {e}>>\n")
                sys.stdout.flush()
        finally:
            if f:
                f.close()

    def stop(self):
        self._stop = True
        # Threads will naturally exit once queues are empty or shells close.


# -------- Example usage (multiple terminals, safe stdout) --------
if __name__ == "__main__":
    A = InteractiveShell(name="A")
    B = InteractiveShell(name="B")

    mux = LogMultiplexer(prefix_width=8, tee_files={"A": "A.log", "B": "B.log"})
    mux.add_shell(A)
    mux.add_shell(B)

    # Start two long-running commands
    A.run('uvicorn app:app --reload')
    B.run('python -u -c "import time; [print(f\'tick {i}\') or time.sleep(1) for i in range(5)]"')

    # Wait until A's server reports ready (pattern visible via the queue)
    try:
        A.wait_for_regex(r"Application startup complete\.", timeout=120)
    except TimeoutError:
        pass

    # You can snapshot entire transcripts independently:
    snapA = A.dump_until_now()
    snapB = B.dump_until_now()
    # (Use these strings programmatically; printing is handled by the mux)

    # Stop A gracefully (Ctrl-C), let B finish naturally
    A.sendintr()
    time.sleep(2)

    # Cleanup
    A.close()
    B.close()
    mux.stop()
