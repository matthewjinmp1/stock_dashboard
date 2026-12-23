"""Turn numbers into the short text the page shows. Missing values become "--"."""

MISSING = "--"


def _number(value):
    try:
        return None if value in (None, "") else float(value)
    except (TypeError, ValueError):
        return None


def format_3sig(value):
    value = _number(value)
    if value is None:
        return MISSING
    if value == 0:
        return "0"
    decimals = 0 if abs(value) >= 100 else 1 if abs(value) >= 10 else 2
    text = f"{value:.{decimals}f}"
    return text.rstrip("0").rstrip(".") if "." in text else text


def format_percent(value):
    value = _number(value)
    return MISSING if value is None else f"{format_3sig(value * 100)}%"


def format_money(value):
    value = _number(value)
    if value is None:
        return MISSING
    for size, suffix in ((1e12, "T"), (1e9, "B"), (1e6, "M")):
        if abs(value) >= size:
            return format_3sig(value / size) + suffix
    return format_3sig(value)


def format_basis_points(value):
    value = _number(value)
    if value is None:
        return MISSING
    points = value * 10000
    decimals = 0 if points == 0 or abs(points) >= 10 else 1 if abs(points) >= 1 else 2
    text = f"{points:.{decimals}f}"
    return (text.rstrip("0").rstrip(".") if "." in text else text) + " bps"


BY_KIND = {
    "money": format_money,
    "shares": format_money,
    "percent": format_percent,
    "ratio": format_3sig,
    "number": format_3sig,
    "price": format_3sig,
    "per_share": format_3sig,
    "basisPoints": format_basis_points,
}


def format_kind(value, kind):
    return BY_KIND[kind](value)
