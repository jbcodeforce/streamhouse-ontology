"""Embed ontology entities with a model served over an OpenAI-compatible /embeddings API (oMLX, vLLM, OpenAI...).

The endpoint comes from EMBEDDING_URL and EMBEDDING_MODEL (and EMBEDDING_API_KEY when the server needs a key);
there is no local fallback, so a missing setting stops the command with a message naming it. The vectors are
stored in pgvector.
"""
import logging
import os
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field

import openai
from openai import OpenAI

from streamhouse_ontology.ontology.models import Entity
from streamhouse_ontology.storage.queries import StorageLayer

DEFAULT_EMBEDDING_DIM = 384  # default for bge-small-en-v1.5; override via EMBEDDING_DIM env var or config
EMBEDDING_DIM = int(os.environ.get("EMBEDDING_DIM", str(DEFAULT_EMBEDDING_DIM)))
BATCH_SIZE = 64

log = logging.getLogger(__name__)

Encoder = Callable[[list[str]], Sequence[Sequence[float]]]


class EmbeddingError(RuntimeError):
    """The embedding model could not be used."""


class EmbeddingConfigError(EmbeddingError):
    """The embedding endpoint is not configured."""


@dataclass(frozen=True)
class EmbeddingConfig:
    url: str
    model: str
    api_key: str = field(default="not-needed", repr=False)
    timeout: float = 120
    dim: int = DEFAULT_EMBEDDING_DIM


# Load required embedding endpoint settings from environment variables with explicit argument overrides.
def embedding_config_from_env(environ: Mapping[str, str] | None = None, url: str | None = None,
                              model: str | None = None, dim: int | None = None) -> EmbeddingConfig:
    """Embedding settings from EMBEDDING_URL / EMBEDDING_MODEL / EMBEDDING_API_KEY / EMBEDDING_DIM; arguments override."""
    environ = os.environ if environ is None else environ
    url, model = url or environ.get("EMBEDDING_URL"), model or environ.get("EMBEDDING_MODEL")
    dim = dim or int(environ.get("EMBEDDING_DIM", str(DEFAULT_EMBEDDING_DIM)))
    if not url:
        raise EmbeddingConfigError("no embedding endpoint; set EMBEDDING_URL (an OpenAI-compatible base URL such as "
                                   f"http://localhost:7999/v1) and EMBEDDING_MODEL (a {dim}-dimension model)")
    if not model:
        raise EmbeddingConfigError(f"no embedding model; set EMBEDDING_MODEL (a {dim}-dimension model served at EMBEDDING_URL)")
    return EmbeddingConfig(url=url, model=model, api_key=environ.get("EMBEDDING_API_KEY") or "not-needed", dim=dim)


class OpenAIEncoder:
    """Calls the /embeddings endpoint, in batches, and returns the vectors in input order."""

    # Configure the OpenAI-compatible embeddings client and batch size for encoding requests.
    def __init__(self, config: EmbeddingConfig, client: OpenAI | None = None, batch_size: int = BATCH_SIZE):
        self.config, self.batch_size = config, batch_size
        self._client = client or OpenAI(base_url=config.url, api_key=config.api_key, timeout=config.timeout, max_retries=1)

    # Encode a list of texts in fixed-size batches to respect server limits and preserve input order.
    def __call__(self, texts: list[str]) -> list[list[float]]:
        vectors: list[list[float]] = []
        for start in range(0, len(texts), self.batch_size):
            batch = texts[start:start + self.batch_size]
            log.debug("embedding texts %d-%d of %d with %s at %s", start + 1, start + len(batch), len(texts),
                      self.config.model, self.config.url)
            vectors.extend(self._embed_batch(batch))
        return vectors

    # Send one batch to the embeddings endpoint and translate transport or HTTP errors into EmbeddingError.
    def _embed_batch(self, batch: list[str]) -> list[list[float]]:
        try:
            response = self._client.embeddings.create(model=self.config.model, input=batch)
        except openai.APIConnectionError as exc:
            log.error("cannot reach the embedding server at %s: %s", self.config.url, exc)
            raise EmbeddingError(f"cannot reach the embedding server at {self.config.url}: is it running?") from exc
        except openai.APIStatusError as exc:
            log.error("embedding server at %s answered %s for model %s: %s", self.config.url, exc.status_code,
                      self.config.model, exc.message)
            raise EmbeddingError(f"the embedding server at {self.config.url} answered {exc.status_code} for model "
                                 f"{self.config.model}: {exc.message}") from exc
        return [list(item.embedding) for item in sorted(response.data, key=lambda item: item.index)]


# Split technical identifiers into space-separated words so embeddings capture semantic meaning.
def _words(name: str) -> str:
    """Split snake_case, camelCase and acronym boundaries into words: `order_id` -> `order id`."""
    spaced = re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", " ", name)
    return " ".join(re.sub(r"[^A-Za-z0-9]+", " ", spaced).split()) or name


# Build the canonical text representation for an entity from its normalized name and description.
def embedding_text(entity: Entity) -> str:
    """The text that represents an entity: its words plus its description; the name alone when it has none."""
    description = entity.description.strip()
    words = _words(entity.name)
    return f"{words}: {description}" if description else words


class EmbeddingPipeline:
    """Turns entities (and search queries) into vectors with the served model.

    Without an `encoder`, the endpoint is read from the environment right here, so a missing setting fails when the
    pipeline is created, before any work is done. `encoder` replaces the served model in unit tests.
    """

    # Initialize the embedding pipeline and fail fast if required endpoint configuration is missing.
    def __init__(self, config: EmbeddingConfig | None = None, encoder: Encoder | None = None):
        if encoder is None:
            config = config or embedding_config_from_env()
            encoder = OpenAIEncoder(config)
            log.info("embedding with model %s at %s (dim %d)", config.model, config.url, config.dim)
        self.config = config
        self.dim = config.dim if config else int(os.environ.get("EMBEDDING_DIM", str(DEFAULT_EMBEDDING_DIM)))
        self.model_name = config.model if config else "custom encoder"
        self._encoder = encoder

    # Encode a single search query string into a vector for similarity lookup.
    def embed(self, query: str) -> list[float]:
        """Vector for a search query."""
        return self._encode([query])[0]

    # Incrementally embed entities whose canonical text changed and persist their vectors in storage.
    def embed_and_store(self, entities: Sequence[Entity], storage: StorageLayer) -> int:
        """Embed entities and store the vectors; returns how many were (re)embedded.

        Entities whose embedded text is unchanged since the last run are skipped, so rerunning after a
        rebuild only pays for new or edited descriptions. The entities must already be stored.
        """
        texts = {e.id: embedding_text(e) for e in entities}
        stored = storage.query_embedding_texts(list(texts))
        todo = [(entity_id, text) for entity_id, text in texts.items() if stored.get(entity_id) != text]
        log.info("%d entities: %d already embedded with unchanged text, %d to embed",
                 len(texts), len(texts) - len(todo), len(todo))
        if not todo:
            return 0
        started = time.monotonic()
        vectors = self._encode([text for _, text in todo])
        storage.upsert_embeddings([(entity_id, vector, text) for (entity_id, text), vector in zip(todo, vectors)])
        log.info("embedded and stored %d vectors in %.1fs", len(todo), time.monotonic() - started)
        return len(todo)

    # Invoke the encoder and validate that returned vectors match the expected count and dimension.
    def _encode(self, texts: list[str]) -> list[list[float]]:
        vectors = [[float(x) for x in v] for v in self._encoder(texts)]
        if len(vectors) != len(texts) or any(len(v) != self.dim for v in vectors):
            raise ValueError(f"model {self.model_name} must produce {self.dim}-dimensional vectors "
                             f"(the embedding column size)")
        return vectors
