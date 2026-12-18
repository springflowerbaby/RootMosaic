"""Minimal compatibility implementation for DyCause's console-only table output."""


def tabulate(rows, headers=(), **kwargs):
    values = [list(headers)] + [list(row) for row in rows]
    if not values:
        return ""
    widths = [max(len(str(row[col])) for row in values) for col in range(len(values[0]))]
    return "\n".join("  ".join(str(value).ljust(widths[col]) for col, value in enumerate(row)) for row in values)
