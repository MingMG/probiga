"""Frozen 2027 paper account. All money is in integer fen."""


def fee(value_fen: int, sell: bool = False, etf: bool = False) -> int:
    """50 bp slippage per side + 3 bp commission (min CNY 5) + stock levies."""
    if value_fen <= 0:
        raise ValueError("成交金额必须为正")
    rate = 500 + (0 if etf else 1 + 50 * sell)
    return (int(value_fen) * rate + max(50_000_000, int(value_fen) * 30) + 50_000) // 100_000
