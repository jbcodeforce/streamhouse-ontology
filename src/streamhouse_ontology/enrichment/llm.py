"""The LLM behind the enrichment agents: an Agno agent talking to an OpenAI-compatible endpoint.

Agents depend only on `StructuredLLM.ask(prompt, schema)`, which keeps them testable with a fake.
Configuration comes from LLM_URL and LLM_MODEL (and LLM_API_KEY, or OPENAI_API_KEY, when the endpoint
needs a key); the key is never printed. LLM_TIMEOUT (seconds, default 300) and LLM_MAX_TOKENS (default 8192) bound one call: a
reasoning model without a token limit can keep a single-threaded local server busy long after the client gave up. Reasoning models can
spend minutes thinking: LLM_DISABLE_THINKING=1 asks servers that support it (vLLM-style chat templates, oMLX)
to skip the reasoning phase.
"""
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Protocol, TypeVar

from agno.agent import Agent
from agno.models.openai import OpenAILike
from agno.run.base import RunStatus
from pydantic import BaseModel, ValidationError

T = TypeVar("T", bound=BaseModel)

SYSTEM_PROMPT = "You are a data modelling assistant. Answer only with JSON that matches the requested schema."


class LLMError(RuntimeError):
    """An LLM call failed."""


class LLMConfigError(LLMError):
    """The LLM endpoint is not configured."""


class LLMOutputError(LLMError):
    """The model answered, but not with usable JSON for the schema."""


class StructuredLLM(Protocol):
    # Define the one LLM capability the agents need, so tests can swap in a fake model.
    def ask(self, prompt: str, schema: type[T]) -> T:
        """Send the prompt and return the model's answer as an instance of `schema`."""


@dataclass(frozen=True)
class LLMConfig:
    url: str
    model: str
    api_key: str = field(default="not-needed", repr=False)
    timeout: float = 300
    max_tokens: int = 8192
    disable_thinking: bool = False


# Read and validate the LLM endpoint settings from the environment so misconfiguration fails early.
def config_from_env(environ: Mapping[str, str] | None = None, url: str | None = None,
                    model: str | None = None) -> LLMConfig:
    """LLM settings from LLM_URL / LLM_MODEL / LLM_API_KEY (or OPENAI_API_KEY); arguments override."""
    environ = os.environ if environ is None else environ
    url = url or environ.get("LLM_URL")
    model = model or environ.get("LLM_MODEL")
    if not url:
        raise LLMConfigError("no LLM endpoint; set LLM_URL (an OpenAI-compatible base URL such as http://host:port/v1)")
    if not model:
        raise LLMConfigError("no LLM model; set LLM_MODEL or pass --model")
    try:
        timeout = float(environ.get("LLM_TIMEOUT", 300))
    except ValueError:
        timeout = 0
    if timeout <= 0:
        raise LLMConfigError("LLM_TIMEOUT must be a positive number of seconds")
    try:
        max_tokens = int(environ.get("LLM_MAX_TOKENS", 8192))
    except ValueError:
        max_tokens = 0
    if max_tokens <= 0:
        raise LLMConfigError("LLM_MAX_TOKENS must be a positive whole number")
    return LLMConfig(
        url=url, model=model, timeout=timeout, max_tokens=max_tokens,
        api_key=environ.get("LLM_API_KEY") or environ.get("OPENAI_API_KEY") or "not-needed",
        disable_thinking=environ.get("LLM_DISABLE_THINKING", "").strip().lower() in ("1", "true", "yes", "on"),
    )


class AgnoLLM:
    """Asks an Agno model for JSON and parses it into the requested pydantic schema."""

    # Wrap an Agno model so the agents depend on the small StructuredLLM interface only.
    def __init__(self, model):
        self.model = model

    # Run one prompt through Agno and turn any failure or odd answer into an LLMError.
    def ask(self, prompt: str, schema: type[T]) -> T:
        agent = Agent(model=self.model, output_schema=schema, use_json_mode=True,
                      instructions=SYSTEM_PROMPT, markdown=False, telemetry=False)
        try:
            response = agent.run(prompt)
        except Exception as exc:
            raise LLMError(f"LLM call failed: {exc}") from exc
        if response.status == RunStatus.error:  # Agno logs the failure and returns its message as the "content"
            raise LLMError(f"LLM call failed: {response.content}")
        return _coerce(response.content, schema)


# Build the Agno client for the configured OpenAI-compatible endpoint, including thinking and retry options.
def make_llm(config: LLMConfig) -> AgnoLLM:
    """An AgnoLLM for the configured OpenAI-compatible endpoint."""
    extra_body = {"chat_template_kwargs": {"enable_thinking": False}} if config.disable_thinking else None
    return AgnoLLM(OpenAILike(id=config.model, base_url=config.url, api_key=config.api_key,
                              timeout=config.timeout, max_retries=1, max_tokens=config.max_tokens,
                              extra_body=extra_body))


# Normalize whatever Agno returns (model, dict or text) into the requested schema or a clear LLMOutputError.
def _coerce(content, schema: type[T]) -> T:
    """The answer as `schema`, whether Agno parsed it already or left raw text (possibly fenced or chatty)."""
    try:
        if isinstance(content, schema):
            return content
        if isinstance(content, dict):
            return schema.model_validate(content)
        if isinstance(content, str):
            return _parse_text(content, schema)
    except ValidationError as exc:
        raise LLMOutputError(f"the answer does not match the schema: {exc.error_count()} problem(s), "
                             f"first: {exc.errors()[0]['loc']} {exc.errors()[0]['msg']}") from exc
    raise LLMOutputError(f"unexpected answer of type {type(content).__name__}")


# Recover the JSON object from chatty model text so small models that ignore JSON mode still work.
def _parse_text(text: str, schema: type[T]) -> T:
    """Parse the JSON object in a model's text answer, ignoring <think> blocks, code fences and chatter."""
    text = re.sub(r"<think>.*?</think>", "", text, flags=re.DOTALL).replace("```json", "").replace("```", "")
    start, end = text.find("{"), text.rfind("}")
    if start == -1 or end <= start:
        raise LLMOutputError(f"no JSON object in the answer: {text.strip()[:120]!r}")
    try:
        return schema.model_validate_json(text[start:end + 1])
    except ValidationError as exc:
        raise LLMOutputError(f"the answer is not valid JSON for the schema: {exc.errors()[0]['msg']}") from exc
