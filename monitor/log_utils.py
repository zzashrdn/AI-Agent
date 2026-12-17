import re


def select_log_evidence(log: str, max_chars: int = 12000) -> str:
    """Preserve important error messages and recent log context."""

    if len(log) <= max_chars:
        return log

    lines = log.splitlines()

    pattern = re.compile(
        r"error|exception|traceback|failed|timeout|"
        r"missing|invalid|denied|refused|"
        r"schema|duplicate|unexpected",
        re.IGNORECASE
    )

    important = [
        line for line in lines
        if pattern.search(line)
    ]

    error_budget = max_chars // 2
    separator = "\n\n--- Recent log context ---\n"

    evidence = "\n".join(important)[:error_budget]

    remaining = max_chars - len(evidence) - len(separator)

    return evidence + separator + log[-remaining:]