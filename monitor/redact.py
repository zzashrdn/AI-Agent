"""Best-effort masking of sensitive strings BEFORE anything is sent to an LLM.
Not a guarantee. For highly confidential clients, combine it with a self-hosted model
(llm.provider: openai_compatible) so logs never leave the client's network.
"""
import re

BUILTIN = [
    (r"://[^/\s:@]+:[^/\s@]+@", "://<CREDENTIALS>@"),
    (r"[\w.+-]+@[\w-]+\.[\w.-]+", "<EMAIL>"),
    (r"\b\d{1,3}(?:\.\d{1,3}){3}\b", "<IP>"),
    (r"(?i)\b(password|passwd|pwd|secret|token|api[_-]?key|authorization)\s*[=:]\s*(?:bearer\s+)?\S+",
     r"\1=<REDACTED>"),
    (r"\b[A-Za-z0-9_\-]{32,}\b", "<TOKEN>"),
]
_COMPILED = [(re.compile(p), r) for p, r in BUILTIN]


def redact(text: str, privacy: dict | None = None) -> str:
    privacy = privacy or {}
    if privacy.get("redact", True) is False:
        return text
    for pat, repl in _COMPILED:
        text = pat.sub(repl, text)
    for p in privacy.get("extra_patterns") or []:  # client-specific: hostnames, project codes, ...
        text = re.sub(p, "<REDACTED>", text)
    return text