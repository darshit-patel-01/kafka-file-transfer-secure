import glob
import logging
import os
from datetime import datetime
from logging.handlers import RotatingFileHandler

from dotenv import load_dotenv

env = os.getenv("APP_ENV", "local")
load_dotenv(f".env.{env}")

LOG_DIR = os.getenv("LOG_DIR", "~/logs")
LOG_PREFIX = "encryption_service"                       # files look like encryption_service_2026-06-21_15-30-45.log
MAX_BYTES = 5 * 1024 * 1024                             # rotate once a file passes 5 MB
BACKUP_COUNT = 10                                       # keep the 10 most recent files, delete older

os.makedirs(LOG_DIR, exist_ok=True)


class TimestampedRotatingFileHandler(RotatingFileHandler):
    """Size-based rotation that opens a fresh, timestamped file on each rollover.

    Instead of renaming ``app.log`` -> ``app.log.1`` (which breaks on Windows when
    another process holds the file open), every rollover simply starts writing to a
    brand-new ``<prefix>_<date>_<time>.log`` file. Old files beyond ``backupCount``
    are pruned.
    """

    def __init__(self, log_dir, prefix, max_bytes, backup_count, encoding="utf-8"):
        self.log_dir = log_dir
        self.prefix = prefix
        super().__init__(
            filename=self._new_filename(),
            mode="a",
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding=encoding,
            delay=False,
        )

    def _new_filename(self):
        # date + time down to milliseconds so two rollovers can't collide
        ts = datetime.now().strftime("%Y-%m-%d_%H-%M-%S_%f")[:-3]
        return os.path.join(self.log_dir, f"{self.prefix}_{ts}.log")

    def doRollover(self):
        if self.stream:
            self.stream.close()
            self.stream = None
        # point at a fresh timestamped file and open it
        self.baseFilename = os.path.abspath(self._new_filename())
        if not self.delay:
            self.stream = self._open()
        self._prune_old_files()

    def _prune_old_files(self):
        if self.backupCount <= 0:
            return
        files = sorted(glob.glob(os.path.join(self.log_dir, f"{self.prefix}_*.log")))
        for old in files[:-self.backupCount]:
            try:
                os.remove(old)
            except OSError:
                pass


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)

    if logger.handlers:
        return logger

    logger.setLevel(logging.DEBUG)

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(funcName)s:%(lineno)d | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    file_handler = TimestampedRotatingFileHandler(
        log_dir=LOG_DIR,
        prefix=LOG_PREFIX,
        max_bytes=MAX_BYTES,
        backup_count=BACKUP_COUNT,
    )
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    return logger
