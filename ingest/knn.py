"""Item-kNN on co-occurrence (milestone 2, step 3): cosine similarity between repos, scored over each actor's training history."""

from __future__ import annotations

import sys

NEIGHBOURS = 50


def similarity_sql(train: str = "interactions_train", neighbours: int = NEIGHBOURS) -> str:
    """(repo_id, neighbour_id, sim): binary cosine similarity between co-occurring repos, top `neighbours` per repo, ties by neighbour_id."""
    return "SELECT NULL::BIGINT AS repo_id, NULL::BIGINT AS neighbour_id, NULL::DOUBLE AS sim WHERE false"


def main(argv=None) -> int:
    """Fit item-kNN on gold and write the pure and popularity-filled recommendation tables."""
    return 1


if __name__ == "__main__":
    sys.exit(main())
