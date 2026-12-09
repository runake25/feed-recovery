import pytest

from feed.config import Config, ConfigError


def test_config_builds_with_the_defaults() -> None:
    cfg = Config()
    assert cfg.tick_ns == 10_000_000
    assert cfg.cache_ttl_ns == 2_000_000_000
    assert cfg.max_gap == 300
    assert cfg.ring_depth == 10_000
    assert cfg.retransmit_timeout_ns == 50_000_000
    assert cfg.snapshot_timeout_ns == 500_000_000
    assert cfg.max_diff_entries == 10
    assert cfg.snapshot_cost_ns == 20_000_000
    assert cfg.recovery_socket_buffer == 4096
    assert cfg.recovery_writer_deadline_ns == 250_000_000
    assert cfg.report_cadence == 1
    assert cfg.host == "127.0.0.1"
    assert cfg.control_port == 0
    assert cfg.snapshot_port == 0


def test_max_gap_not_above_ttl_over_tick_is_rejected() -> None:
    # 2s / 10ms = 200. MaxGap must be strictly greater, or a cached snapshot
    # always leaves a gap wide enough to request another snapshot.
    with pytest.raises(ConfigError, match="max_gap"):
        Config(max_gap=200)


def test_ring_shallower_than_twice_max_gap_is_rejected() -> None:
    # Default MaxGap is 300, so the ring must hold at least 600 diffs.
    with pytest.raises(ConfigError, match="ring_depth"):
        Config(ring_depth=599)


def test_max_diff_entries_over_the_datagram_limit_are_rejected() -> None:
    # 27 + 17 * 69 == 1200. One more entry does not fit in a UDP Diff.
    with pytest.raises(ConfigError, match="datagram"):
        Config(max_diff_entries=70)


@pytest.mark.parametrize("tick_ns", [0, -1])
def test_non_positive_tick_is_rejected(tick_ns: int) -> None:
    with pytest.raises(ConfigError, match="tick_interval"):
        Config(tick_ns=tick_ns)
