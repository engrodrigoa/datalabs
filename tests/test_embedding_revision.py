"""The embedding model is pinned to a Hugging Face commit, so a fresh clone builds the same vectors."""
from pipelines.commons.ai import embeddings as emb


def test_default_model_is_pinned(monkeypatch):
    monkeypatch.delenv("RAG_EMBEDDING_REVISION", raising=False)
    assert emb.model_revision(emb.DEFAULT_MODEL) == emb.DEFAULT_REVISION
    assert len(emb.DEFAULT_REVISION) == 40


def test_another_model_follows_main_until_pinned(monkeypatch):
    monkeypatch.delenv("RAG_EMBEDDING_REVISION", raising=False)
    assert emb.model_revision("intfloat/multilingual-e5-base") is None


def test_the_env_var_wins(monkeypatch):
    monkeypatch.setenv("RAG_EMBEDDING_REVISION", "abc123")
    assert emb.model_revision(emb.DEFAULT_MODEL) == "abc123"
    assert emb.model_revision("intfloat/multilingual-e5-base") == "abc123"
