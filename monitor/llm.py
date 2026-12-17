"""LLM provider is a config choice, so a client can keep logs inside their own network
by pointing at a self-hosted model (Ollama, vLLM, Azure OpenAI, ...)."""
import functools
import os

from .config import load


@functools.lru_cache(maxsize=1)
def get_llm():
    cfg = load().get("llm", {})
    provider, model = cfg.get("provider", "google"), cfg.get("model")

    if provider == "anthropic":  # needs ANTHROPIC_API_KEY
        from langchain_anthropic import ChatAnthropic

        return ChatAnthropic(model=model or "claude-sonnet-5-5", temperature=0)
    if provider == "google":  # needs GOOGLE_API_KEY
        from langchain_google_genai import ChatGoogleGenerativeAI

        return ChatGoogleGenerativeAI(model=model or "gemini-3.5-flash-lite")
    if provider == "openai_compatible":  # Ollama / vLLM / Azure OpenAI / any OpenAI-style endpoint
        from langchain_openai import ChatOpenAI

        return ChatOpenAI(
            model=model,
            base_url=cfg.get("base_url"),
            api_key=os.getenv(cfg.get("api_key_env", "OPENAI_API_KEY"), "not-needed"),
            temperature=0,
        )
    raise ValueError(f"Unknown llm.provider: {provider}")