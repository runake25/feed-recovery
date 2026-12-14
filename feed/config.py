from dataclasses import dataclass

from feed.wire import MAX_DATAGRAM


@dataclass(frozen=True, slots=True)
class Config:
    tick_ns: int = 10_000_000  # 10 milliseconds
    cache_ttl_ns: int = 2_000_000_000  # 2 seconds
    max_gap: int = 300
    ring_depth: int = 10_000
    retransmit_timeout_ns: int = 50_000_000  # 50 milliseconds
    snapshot_timeout_ns: int = 500_000_000  # 500 milliseconds
    max_diff_entries: int = 10
    snapshot_cost_ns: int = 20_000_000  # 20 milliseconds
    recovery_socket_buffer: int = 4096  # 4KB
    recovery_writer_deadline_ns: int = 250_000_000  # 250 milliseconds
    report_cadence: int = 1

    host: str = "127.0.0.1"
    control_port: int = 0
    snapshot_port: int = 0
    retransmit_port: int = 0
    checkpoint_interval: int = 100
    resend_enabled: bool = True

    def __post_init__(self) -> None:
        if self.tick_ns <= 0:
            raise ConfigError(
                f"tick_interval must be greater than 0, got {self.tick_ns}"
            )
        if self.max_gap <= (self.cache_ttl_ns // self.tick_ns):
            raise ConfigError(
                f"max_gap must be greater than {self.cache_ttl_ns // self.tick_ns}, "
                f"got {self.max_gap}"
            )
        if self.ring_depth < self.max_gap * 2:
            raise ConfigError(
                f"ring_depth must be at least {self.max_gap * 2}, got {self.ring_depth}"
            )
        if 27 + 17 * self.max_diff_entries > MAX_DATAGRAM:
            raise ConfigError(
                f"diff buffer size {27 + 17 * self.max_diff_entries} exceeds "
                f"max datagram size {MAX_DATAGRAM}"
            )


class ConfigError(ValueError):
    pass
