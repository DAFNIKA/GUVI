"""Sentiment classification using local Hugging Face embeddings, HF pipelines, or OpenAI."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from functools import lru_cache
from typing import Any

import numpy as np
import requests

from src.prompts import (
    SENTIMENT_TOPIC_SYSTEM_PROMPT,
    build_reviews_batch_prompt,
)

SENTIMENT_LABELS = ("positive", "neutral", "negative")

_POSITIVE_PROTOTYPES = [
    "Amazing service, friendly staff, spotless environment, and delicious quality. Highly recommend!",
    "Love this place, great atmosphere, quick service, and consistently wonderful experience.",
    "Best cafe in town, super polite team, clean tables, and worth every penny.",
]

_NEUTRAL_PROTOTYPES = [
    "The experience was okay and average, nothing extraordinary or terrible.",
    "Decent quality and fine service, though a bit ordinary overall.",
    "Good coffee but slightly slow or pricey; overall a mixed average visit.",
]

_NEGATIVE_PROTOTYPES = [
    "Terrible wait time, slow service, rude staff, and dirty tables. Very disappointed.",
    "Overpriced, lukewarm food, long queue, and poor cleanliness. Would not return.",
    "Awful experience, order was mixed up, overflowing trash, and staff ignored customers.",
]

_POSITIVE_LEXICON = {
    "amazing",
    "awesome",
    "best",
    "cheerful",
    "clean",
    "consistent",
    "consistently",
    "courteous",
    "cozy",
    "delicious",
    "excellent",
    "fantastic",
    "fast",
    "favorite",
    "fresh",
    "friendly",
    "great",
    "helpful",
    "inviting",
    "love",
    "lovely",
    "nice",
    "polite",
    "quick",
    "reasonable",
    "relaxing",
    "seamless",
    "spotless",
    "super",
    "tasty",
    "top-notch",
    "warm",
    "welcoming",
    "wonderful",
    "worth",
}

_NEGATIVE_LEXICON = {
    "awful",
    "bad",
    "burnt",
    "cold",
    "dirty",
    "disappointed",
    "dusty",
    "expensive",
    "forever",
    "ignored",
    "long",
    "lukewarm",
    "mixed",
    "noisy",
    "overpriced",
    "overflowing",
    "overwhelmed",
    "poor",
    "pricey",
    "rude",
    "rushed",
    "slow",
    "slower",
    "sterile",
    "sticky",
    "terrible",
    "trash",
    "unpleasant",
    "wait",
    "waited",
    "worse",
    "worst",
}

_NEUTRAL_CUES = {
    "average",
    "decent",
    "fair",
    "fine",
    "nothing extraordinary",
    "nothing memorable",
    "okay",
    "ok",
    "ordinary",
    "somewhat",
}

_NEGATION_WORDS = {"not", "no", "never", "barely", "hardly", "neither"}
_TOKEN_RE = re.compile(r"[a-zA-Z0-9'-]+")


@dataclass
class SentimentResult:
    """Structured sentiment prediction for a single review."""

    sentiment: str
    confidence: float
    scores: dict[str, float]
    backend_used: str


@lru_cache(maxsize=2)
def _load_sentence_transformer(model_name: str = "sentence-transformers/all-MiniLM-L6-v2") -> Any:
    """Load and cache a SentenceTransformer model (prefers local cache if present)."""
    from sentence_transformers import SentenceTransformer

    try:
        return SentenceTransformer(model_name, local_files_only=True)
    except Exception:
        return SentenceTransformer(model_name)


@lru_cache(maxsize=2)
def _get_prototype_embeddings(model_name: str = "sentence-transformers/all-MiniLM-L6-v2") -> dict[str, np.ndarray]:
    """Encode sentiment prototype sentences once per model."""
    model = _load_sentence_transformer(model_name)
    pos_emb = model.encode(_POSITIVE_PROTOTYPES, normalize_embeddings=True).mean(axis=0)
    neu_emb = model.encode(_NEUTRAL_PROTOTYPES, normalize_embeddings=True).mean(axis=0)
    neg_emb = model.encode(_NEGATIVE_PROTOTYPES, normalize_embeddings=True).mean(axis=0)

    def _norm(vec: np.ndarray) -> np.ndarray:
        denom = np.linalg.norm(vec)
        return vec / denom if denom > 0 else vec

    return {
        "positive": _norm(pos_emb),
        "neutral": _norm(neu_emb),
        "negative": _norm(neg_emb),
    }


@lru_cache(maxsize=2)
def _load_hf_pipeline(model_name: str) -> Any:
    """Lazily load a Hugging Face transformers sentiment-analysis pipeline."""
    from transformers import pipeline

    return pipeline("sentiment-analysis", model=model_name, truncation=True)


def _lexicon_sentiment_scores(text: str) -> dict[str, float]:
    """Compute lightweight negation-aware lexicon scores for positive, neutral, negative."""
    lowered = text.lower()
    tokens = _TOKEN_RE.findall(lowered)

    pos_hits = 0.0
    neg_hits = 0.0
    neu_hits = 0.0

    for idx, tok in enumerate(tokens):
        prev_negated = idx > 0 and tokens[idx - 1] in _NEGATION_WORDS
        if tok in _POSITIVE_LEXICON:
            if prev_negated:
                neg_hits += 1.0
            else:
                pos_hits += 1.0
        elif tok in _NEGATIVE_LEXICON:
            if prev_negated:
                pos_hits += 0.5
            else:
                neg_hits += 1.0
        elif tok in _NEUTRAL_CUES:
            neu_hits += 1.0

    for phrase in ("nothing extraordinary", "nothing memorable", "way too long", "too long"):
        if phrase in lowered:
            if "too long" in phrase:
                neg_hits += 1.2
            else:
                neu_hits += 1.5

    if "though" in tokens or "but" in tokens or "however" in tokens:
        if pos_hits > 0 and neg_hits > 0:
            neu_hits += 1.1

    raw = np.array(
        [
            max(pos_hits, 0.15),
            max(neu_hits + (0.6 if pos_hits > 0 and neg_hits > 0 else 0.25), 0.15),
            max(neg_hits, 0.15),
        ],
        dtype=float,
    )
    probs = raw / raw.sum()
    return {
        "positive": float(probs[0]),
        "neutral": float(probs[1]),
        "negative": float(probs[2]),
    }


def _softmax(values: np.ndarray, temperature: float = 0.12) -> np.ndarray:
    """Convert cosine similarities into calibrated probabilities."""
    scaled = values / max(temperature, 1e-6)
    shifted = scaled - np.max(scaled)
    exps = np.exp(shifted)
    return exps / exps.sum()


def classify_with_local_semantic(
    texts: list[str],
    model_name: str = "sentence-transformers/all-MiniLM-L6-v2",
) -> list[SentimentResult]:
    """Classify sentiment using cached SentenceTransformer embeddings + lexicon calibration."""
    if not texts:
        return []

    try:
        model = _load_sentence_transformer(model_name)
        protos = _get_prototype_embeddings(model_name)
        embeddings = model.encode(texts, normalize_embeddings=True, show_progress_bar=False)
        proto_matrix = np.vstack([protos["positive"], protos["neutral"], protos["negative"]])
        sim_matrix = embeddings @ proto_matrix.T
        backend_label = "local_semantic_hf"
    except Exception:
        sim_matrix = None
        backend_label = "local_lexicon_fallback"

    results: list[SentimentResult] = []
    for idx, text in enumerate(texts):
        lex_scores = _lexicon_sentiment_scores(text)
        if sim_matrix is not None:
            sem_probs = _softmax(sim_matrix[idx], temperature=0.14)
            blended = {
                "positive": 0.52 * float(sem_probs[0]) + 0.48 * lex_scores["positive"],
                "neutral": 0.48 * float(sem_probs[1]) + 0.52 * lex_scores["neutral"],
                "negative": 0.52 * float(sem_probs[2]) + 0.48 * lex_scores["negative"],
            }
        else:
            blended = lex_scores

        total = sum(blended.values()) or 1.0
        norm_scores = {k: round(v / total, 4) for k, v in blended.items()}
        best_label = max(norm_scores, key=norm_scores.get)
        results.append(
            SentimentResult(
                sentiment=best_label,
                confidence=round(norm_scores[best_label], 4),
                scores=norm_scores,
                backend_used=backend_label,
            )
        )
    return results


def _normalize_hf_label(raw_label: str, score: float) -> tuple[str, dict[str, float]]:
    """Map Hugging Face model output labels into positive/neutral/negative."""
    upper = raw_label.upper().strip()
    if upper in {"POSITIVE", "POS", "LABEL_2", "5 STARS", "4 STARS"}:
        if score < 0.65:
            return "neutral", {"positive": score, "neutral": 1.0 - score, "negative": 0.0}
        return "positive", {"positive": score, "neutral": 0.0, "negative": 1.0 - score}
    if upper in {"NEGATIVE", "NEG", "LABEL_0", "1 STAR", "2 STARS"}:
        if score < 0.65:
            return "neutral", {"positive": 0.0, "neutral": 1.0 - score, "negative": score}
        return "negative", {"positive": 1.0 - score, "neutral": 0.0, "negative": score}
    return "neutral", {"positive": 0.25, "neutral": score, "negative": 0.25}


def classify_with_hf_pipeline(
    texts: list[str],
    model_name: str = "cardiffnlp/twitter-roberta-base-sentiment-latest",
) -> list[SentimentResult]:
    """Classify reviews using a Hugging Face transformers sentiment-analysis pipeline."""
    if not texts:
        return []
    clf = _load_hf_pipeline(model_name)
    outputs = clf(texts, batch_size=16)
    results: list[SentimentResult] = []
    for item in outputs:
        label, scores = _normalize_hf_label(str(item["label"]), float(item["score"]))
        results.append(
            SentimentResult(
                sentiment=label,
                confidence=round(float(item["score"]), 4),
                scores={k: round(v, 4) for k, v in scores.items()},
                backend_used=f"huggingface:{model_name}",
            )
        )
    return results


def classify_with_openai(
    texts: list[str],
    api_key: str | None = None,
    model: str = "gpt-4o-mini",
    batch_size: int = 15,
    timeout: int = 45,
) -> list[SentimentResult]:
    """Classify sentiment via OpenAI Chat Completions API using structured JSON prompts."""
    if not texts:
        return []
    resolved_key = (api_key or os.getenv("OPENAI_API_KEY", "")).strip()
    if not resolved_key:
        raise ValueError("OpenAI API key is required for the OpenAI sentiment backend.")

    all_results: list[SentimentResult] = [
        SentimentResult(
            sentiment="neutral",
            confidence=0.5,
            scores={"positive": 0.33, "neutral": 0.34, "negative": 0.33},
            backend_used=f"openai:{model}",
        )
        for _ in texts
    ]

    headers = {
        "Authorization": f"Bearer {resolved_key}",
        "Content-Type": "application/json",
    }

    for start in range(0, len(texts), batch_size):
        batch = list(enumerate(texts[start : start + batch_size], start=start))
        prompt = build_reviews_batch_prompt(batch)
        payload = {
            "model": model,
            "temperature": 0.0,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": SENTIMENT_TOPIC_SYSTEM_PROMPT},
                {"role": "user", "content": prompt},
            ],
        }
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers=headers,
            json=payload,
            timeout=timeout,
        )
        resp.raise_for_status()
        content = resp.json()["choices"][0]["message"]["content"]
        parsed = json.loads(content)
        for entry in parsed.get("results", []):
            idx = int(entry.get("index", -1))
            if 0 <= idx < len(all_results):
                label = str(entry.get("sentiment", "neutral")).lower().strip()
                if label not in SENTIMENT_LABELS:
                    label = "neutral"
                conf = float(entry.get("confidence", 0.8))
                conf = max(0.0, min(1.0, conf))
                rem = round((1.0 - conf) / 2.0, 4)
                scores = {k: (round(conf, 4) if k == label else rem) for k in SENTIMENT_LABELS}
                all_results[idx] = SentimentResult(
                    sentiment=label,
                    confidence=round(conf, 4),
                    scores=scores,
                    backend_used=f"openai:{model}",
                )
    return all_results


def analyze_sentiments(
    texts: list[str],
    backend: str = "local_semantic",
    hf_model_name: str = "cardiffnlp/twitter-roberta-base-sentiment-latest",
    openai_api_key: str | None = None,
    openai_model: str = "gpt-4o-mini",
) -> tuple[list[SentimentResult], str | None]:
    """Dispatch sentiment analysis to the selected backend with graceful fallback warning."""
    if backend == "openai":
        try:
            return classify_with_openai(texts, api_key=openai_api_key, model=openai_model), None
        except Exception as exc:
            warning = f"OpenAI sentiment failed ({exc}); fell back to local Hugging Face semantic model."
            return classify_with_local_semantic(texts), warning

    if backend == "huggingface_pipeline":
        try:
            return classify_with_hf_pipeline(texts, model_name=hf_model_name), None
        except Exception as exc:
            warning = (
                f"Hugging Face pipeline '{hf_model_name}' unavailable ({exc}); "
                "fell back to cached local semantic model."
            )
            return classify_with_local_semantic(texts), warning

    return classify_with_local_semantic(texts), None
