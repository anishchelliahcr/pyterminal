import pexpect
from pexpect.exceptions import EOF, TIMEOUT
import threading, queue, time, re, sys
from collections import deque
from typing import Optional, Tuple, Deque


class InteractiveShell:
    """
    PTY-backed interactive bash:
      - Live capture to an internal queue (for multiplexers) produced ONLY by _pump()
      - Full transcript history (timestamps)
      - dump(), dump_until_now(), dump_since() without duplication
      - wait_for_regex(), sendintr(), close()
    """
    def __init__(self, name: str, prompt: str = "<<<READY>>> ", history_max_chunks: Optional[int] = None):
        self.name = name
        self.prompt = prompt
        self.child = pexpect.spawn("/bin/bash", ["-i"], encoding="utf-8", timeout=None)

        # Queue for external consumers (e.g., LogMultiplexer). ONLY _pump() writes here.
        self.q: "queue.Queue[str]" = queue.Queue()

        # Rolling history of (timestamp, text)
        self._hlock = threading.Lock()
        self._history: Deque[Tuple[float, str]] = deque(maxlen=history_max_chunks)

        # Track the timestamp of the last executed command
        self._last_command_ts = time.time()

        # Install recognizable prompt and sync once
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
        """ONLY _pump calls this: push to queue (for consumers) and to history."""
        self.q.put(chunk)
        self._append_history(chunk)

    def _pump(self):
        """Sole producer for self.q. Reads PTY and enqueues lines and prompt events."""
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
        self._last_command_ts = time.time()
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
        """
        Pull any bytes currently available in the PTY straight into HISTORY ONLY.
        Do NOT touch self.q here to avoid duplication. The pump remains the only q producer.
        """
        for _ in range(max_loops):
            try:
                chunk = self.child.read_nonblocking(4096, timeout=0)
                self._append_history(chunk)  # history only
            except TIMEOUT:
                break
            except EOF:
                self._append_history("<<EOF>>\n")
                break

    def dump(self) -> str:
        """Return ALL output seen so far (no touching q; no duplication)."""
        self.flush_now()
        with self._hlock:
            return "".join(text for _, text in self._history)

    def dump_until_now(self) -> str:
        """Return transcript up to the instant of the call (≤ now)."""
        cutoff = time.time()
        self.flush_now()
        with self._hlock:
            return "".join(text for ts, text in self._history if ts <= cutoff)

    def dump_since(self, since_ts: float) -> str:
        """Return transcript at or after since_ts."""
        self.flush_now()
        with self._hlock:
            return "".join(text for ts, text in self._history if ts >= since_ts)

    def dump_since_last_command(self) -> str:
        """Return output only after the last executed command (excluding previous commands)."""
        return self.dump_since(self._last_command_ts)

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

    def wait_until_idle(self, prompt_regex: Optional[str] = None, timeout: Optional[float] = None) -> None:
        """
        Wait until the shell is idle, i.e., the prompt reappears after a command completes.
        By default, waits for self.prompt or can use a custom prompt_regex.
        """
        pattern = prompt_regex if prompt_regex else re.escape(self.prompt)
        try:
            self.wait_for_regex(pattern, timeout=timeout)
        except TimeoutError:
            pass


# Optional: same LogMultiplexer as before (unchanged logic).
class LogMultiplexer:
    def __init__(self, prefix_width: int = 10):
        self._print_lock = threading.Lock()
        self._threads = []
        self._stop = False
        self.prefix_width = prefix_width

    def add_shell(self, shell: InteractiveShell):
        t = threading.Thread(target=self._drain_shell, args=(shell,), daemon=True)
        t.start()
        self._threads.append(t)

    def _drain_shell(self, shell: InteractiveShell):
        prefix = f"[{shell.name}]".ljust(self.prefix_width)
        try:
            while not self._stop:
                chunk = shell.q.get()
                with self._print_lock:
                    sys.stdout.write(f"{prefix} {chunk}")
                    sys.stdout.flush()
        except Exception as e:
            with self._print_lock:
                sys.stdout.write(f"{prefix} <<MUX ERROR {e}>>\n")
                sys.stdout.flush()

    def stop(self):
        self._stop = True


# -------- Example usage (multiple terminals, safe stdout) --------
if __name__ == "__main__":
    A = InteractiveShell(name="A")
    B = InteractiveShell(name="B")

    mux = LogMultiplexer(prefix_width=8, tee_files={"A": "A.log", "B": "B.log"})
    mux.add_shell(A)
    mux.add_shell(B)

    # Start two long-running commands
    A.run('uvicorn app:app --reload')
    B.run('python -u -c "import time; [print(f'"tick {i}" ) or time.sleep(1) for i in range(5)]")')

    # Wait until A's server reports ready (pattern visible via the queue)
    try:
        A.wait_for_regex(r"Application startup complete\.", timeout=120)
    except TimeoutError:
        pass

    # Wait until B's command completes and prompt reappears
    B.wait_until_idle(timeout=15)

    # You can snapshot entire transcripts independently:
    snapA = A.dump_until_now()
    snapB = B.dump_until_now()
    # (Use these strings programmatically; printing is handled by the mux)

    # Only output after last executed command:
    outputA = A.dump_since_last_command()
    outputB = B.dump_since_last_command()

    # Stop A gracefully (Ctrl-C), let B finish naturally
    A.sendintr()
    time.sleep(2)

    # Cleanup
    A.close()
    B.close()
    mux.stop()
