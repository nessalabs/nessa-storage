"""Fixed delay schedules for the pinned movie in the private meter."""

from dataclasses import dataclass
import os
from pathlib import Path
import stat
from threading import Lock


MIB = 1024 * 1024


@dataclass(frozen=True)
class Pause:
    offset_B: int
    milliseconds: int


@dataclass(frozen=True)
class Schedule:
    mode: str
    in_body: bool
    pauses: tuple[Pause, ...]

    def __post_init__(self):
        previous = -1
        if not self.pauses:
            raise ValueError("empty impairment schedule")
        for pause in self.pauses:
            if (type(pause.offset_B) is not int or pause.offset_B <= previous
                    or type(pause.milliseconds) is not int or pause.milliseconds <= 0):
                raise ValueError("invalid impairment schedule")
            previous = pause.offset_B

    def crossing(self, offset, length):
        return tuple(pause for pause in self.pauses if offset <= pause.offset_B < offset + length)


SHORT = Schedule("short", False, (Pause(16 * MIB, 750),))
LONG = Schedule("long", False, (Pause(16 * MIB, 1500),))
BURST = Schedule("burst", True, (Pause(6 * MIB, 350), Pause(16 * MIB, 1500),
                                 Pause(24 * MIB, 600), Pause(239 * MIB, 350)))
RAMP = Schedule("ramp", True, tuple(Pause(index * MIB, ms) for index, ms in
                                    ((0, 1250), (1, 5000), (2, 5000), (3, 5000),
                                     (4, 2000), (5, 2000), (6, 2000), (16, 1500))))
MODES = {"long": LONG, "burst": BURST, "ramp": RAMP}


class Replay:
    def __init__(self, schedule):
        self.schedule = schedule
        self.claimed = set()
        self.lock = Lock()

    def claim(self, pause):
        if not self.schedule.in_body:
            return True
        with self.lock:
            if pause.offset_B in self.claimed:
                return False
            self.claimed.add(pause.offset_B)
            return True


def generation(details):
    return details.st_dev, details.st_ino, details.st_ctime_ns, details.st_mtime_ns


class JitterFlag:
    def __init__(self, path=Path("jitter")):
        self.path = path
        self.identity = None
        self.replay = None
        self.lock = Lock()

    def current(self):
        with self.lock:
            try:
                details = self.path.stat()
                if stat.S_ISREG(details.st_mode):
                    if generation(details) != self.identity:
                        with self.path.open(encoding="utf-8") as flag:
                            identity = generation(os.fstat(flag.fileno()))
                            self.replay = Replay(MODES.get(flag.read().strip(), SHORT))
                            self.identity = identity
                    return self.replay
            except FileNotFoundError:
                pass
            self.identity = self.replay = None
            return None
