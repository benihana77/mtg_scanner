"""Ranks a card against one set's reference hashes (Section 4: Hamming distance ranking).

A SetIndex holds one set's hashes for one method in memory (a few KB) and ranks a hash
against all of them at once. A Matcher runs the whole chain on a frame: find the card, warp,
hash, rank, and say whether the best match is clear, too close to the next card to call, or
nothing in the set.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence

import numpy as np

from scanner import detect, phash

MATCHED = "matched"
AMBIGUOUS = "ambiguous"   # best match too close to a card with another name
NO_MATCH = "no_match"     # best distance above the cutoff: not a card of this set
NO_CARD = "no_card"       # no card found on the mat


@dataclass(frozen=True)
class Candidate:
    """One ranked printing."""

    scryfall_id: str
    distance: int


class SetIndex:
    """One set's reference hashes for one method, ranked by Hamming distance."""

    def __init__(self, method: str, ids: Sequence[str], hashes: Sequence[bytes],
                 names: Optional[Dict[str, str]] = None) -> None:
        """Builds the index.

        Args:
            method (str): Method the hashes were made with (scanner.phash.METHODS).
            ids (Sequence[str]): Scryfall IDs, one per hash.
            hashes (Sequence[bytes]): Packed hashes, all the same length.
            names (Optional[Dict[str, str]]): Card name per Scryfall ID (for the ambiguity check).

        Raises:
            ValueError: If ids and hashes differ in number or the hashes differ in length.
        """
        if len(ids) != len(hashes):
            raise ValueError("one hash per Scryfall ID is needed")
        if len({len(h) for h in hashes}) > 1:
            raise ValueError("hashes of different lengths")
        self.method = method
        self.ids: List[str] = list(ids)
        self.names: Dict[str, str] = dict(names or {})
        nbytes = len(hashes[0]) if hashes else phash.METHODS[method] ** 2 // 8
        self._bits = np.frombuffer(b"".join(hashes), np.uint8).reshape(len(hashes), nbytes)

    def __len__(self) -> int:
        return len(self.ids)

    def distances(self, query: bytes) -> np.ndarray:
        """Hamming distance from the query hash to every reference, in index order."""
        q = np.frombuffer(query, np.uint8)
        return np.bitwise_count(np.bitwise_xor(self._bits, q)).sum(axis=1)

    def rank(self, query: bytes, k: int = 5) -> List[Candidate]:
        """The k closest printings, closest first (ties in index order).

        Args:
            query (bytes): Packed hash of the scanned card.
            k (int): Number of candidates.

        Returns:
            List[Candidate]: Up to k candidates.
        """
        if not self.ids:
            return []
        dist = self.distances(query)
        order = np.argsort(dist, kind="stable")[:k]
        return [Candidate(self.ids[i], int(dist[i])) for i in order]

    def name_gap(self, candidates: List[Candidate], query: bytes) -> Optional[int]:
        """Distance from the best match to the closest printing with another name.

        Printings of the same name (regular and showcase, say) are told apart with `*` on the
        numpad, so only another name makes a match doubtful. Without names, the second
        candidate is used.
        """
        if not candidates:
            return None
        best = candidates[0]
        if not self.names:
            return candidates[1].distance - best.distance if len(candidates) > 1 else None
        best_name = self.names.get(best.scryfall_id)
        dist = self.distances(query)
        other = [int(d) for i, d in enumerate(dist) if self.names.get(self.ids[i]) != best_name]
        return min(other) - best.distance if other else None


@dataclass
class MatchResult:
    """The outcome of matching one frame."""

    status: str
    corners: Optional[np.ndarray] = None
    candidates: List[Candidate] = field(default_factory=list)
    gap: Optional[int] = None


class Matcher:
    """Find, warp, hash and rank, with the no-match and ambiguity rules from config/scanner.toml."""

    def __init__(self, index: SetIndex, config: dict) -> None:
        """Builds a matcher for one set.

        Args:
            index (SetIndex): The session set's hashes.
            config (dict): Parsed config/scanner.toml.
        """
        m = config.get("match", {})
        self.index = index
        self.detect = detect.DetectSettings.from_config(config)
        self.candidates = int(m.get("candidates", 5))
        self.no_match_distance = int(m.get("no_match_distance", 10 ** 6))
        self.ambiguous_gap = int(m.get("ambiguous_gap", 0))

    def match_card(self, card: np.ndarray, corners: Optional[np.ndarray] = None) -> MatchResult:
        """Matches an already straightened card image."""
        query = phash.hash_card(card, self.index.method)
        cands = self.index.rank(query, self.candidates)
        if not cands:
            return MatchResult(NO_MATCH, corners)
        gap = self.index.name_gap(cands, query)
        if cands[0].distance > self.no_match_distance:
            status = NO_MATCH
        elif gap is not None and gap < self.ambiguous_gap:
            status = AMBIGUOUS
        else:
            status = MATCHED
        return MatchResult(status, corners, cands, gap)

    def match_frame(self, frame: np.ndarray) -> MatchResult:
        """Matches the card on a camera frame.

        Args:
            frame (np.ndarray): Full BGR frame.

        Returns:
            MatchResult: Status, corners and ranked candidates.
        """
        corners = detect.find_card(frame, self.detect)
        if corners is None:
            return MatchResult(NO_CARD)
        return self.match_card(detect.warp_card(frame, corners), corners)
