"""Real-time dual-view observation boards (8796 project & 8795 timeline)."""

from __future__ import annotations

from rsi.board.server import build_board_state, compute_board_state, serve_boards

__all__ = ["build_board_state", "compute_board_state", "serve_boards"]
