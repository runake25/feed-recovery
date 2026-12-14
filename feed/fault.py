import random


class Dropper:
    def __init__(
        self,
        seed_id: int,
        *,
        loss: float = 0.0,
        drop: frozenset[int] = frozenset(),
        reorder: frozenset[int] = frozenset(),
        dup: frozenset[int] = frozenset(),
    ) -> None:
        self._rng: random.Random = random.Random(seed_id)
        self.drop: frozenset[int] = drop
        self.reorder: frozenset[int] = reorder
        self.dup: frozenset[int] = dup
        self.delayed: bytes | None = None

        self.loss: float = loss
        self.dropped: int = 0
        self.reordered: int = 0
        self.duplicated: int = 0

    def route(self, seq: int, frame: bytes) -> list[bytes]:
        draw = self._rng.random()
        current = self.delayed
        self.delayed = None
        output: list[bytes] = []
        if draw < self.loss or seq in self.drop:
            self.dropped += 1
        elif seq in self.dup:
            self.duplicated += 1
            output.append(frame)
            output.append(frame)
        elif seq in self.reorder:
            self.reordered += 1
            self.delayed = frame
        else:
            output.append(frame)
        if current is not None:
            output.append(current)
        return output
