"""Embedding model shared by every RAG step (chunking, embedding, retrieval, evaluation).

One place decides the model, so the token limit lc03 chunks for, the vectors lc04_embed writes and the
query vectors of the retriever, lc05 and lc06 can never come from different models.

Default: multilingual-e5-small (384 dims, ~470 MB). On the lab's CPU it embeds several
times faster than e5-base (768 dims, ~1.1 GB) and downloads in a fraction of the time,
which keeps the portfolio reproducible on a laptop. Switching models is a governed change:
lc04_embed detects it and rebuilds the vector store, and the retrieval gate (lc05) decides if
the new model is good enough.
"""
from __future__ import annotations

import os

DEFAULT_MODEL = "intfloat/multilingual-e5-small"
# The Hugging Face commit the lab's vectors were built with (checked 2026-12-04 against the hf_cache volume:
# refs/main = this sha). Pinned so a fresh clone downloads the same weights and tokenizer, not whatever `main` is.
DEFAULT_REVISION = "614241f622f53c4eeff9890bdc4f31cfecc418b3"
MODEL_NAME = os.getenv("RAG_EMBEDDING_MODEL", DEFAULT_MODEL)


def model_revision(name: str = MODEL_NAME) -> str | None:
    """The pinned revision: RAG_EMBEDDING_REVISION wins; the default model has its own pin; another model, None
    (its `main`), until someone pins it."""
    return os.getenv("RAG_EMBEDDING_REVISION") or (DEFAULT_REVISION if name == DEFAULT_MODEL else None)


MODEL_REVISION = model_revision()

# e5 models expect these prefixes (asymmetric retrieval: short query x longer passage)
QUERY_PREFIX = "query: "
PASSAGE_PREFIX = "passage: "


def load_model(name: str = MODEL_NAME):
    """Load the sentence-transformers model (heavy import only when a step really needs it)."""
    threads = os.getenv("RAG_TORCH_THREADS")
    if threads:
        import torch

        torch.set_num_threads(int(threads))
    from sentence_transformers import SentenceTransformer

    return SentenceTransformer(name, revision=model_revision(name))


def model_dim(model) -> int:
    return int(model.get_sentence_embedding_dimension())


def encode_passages(model, texts: list[str], batch_size: int = 64):
    return model.encode([f"{PASSAGE_PREFIX}{t}" for t in texts], normalize_embeddings=True,
                        batch_size=batch_size, show_progress_bar=False)


def encode_query(model, text: str) -> list[float]:
    return model.encode([f"{QUERY_PREFIX}{text}"], normalize_embeddings=True)[0].tolist()
