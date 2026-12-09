# type: ignore

import re
from functools import lru_cache

import pandas as pd
from nltk import pos_tag
from nltk.corpus import stopwords
from nltk.stem import WordNetLemmatizer
from pyspark.sql.pandas.functions import pandas_udf
from pyspark.sql.types import ArrayType, StringType, StructField, StructType
from spellchecker import SpellChecker

from common.slang import SLANG

KEPT_STOPWORDS = frozenset(
    {"no", "nor", "not", "up", "down", "above", "below", "over", "under", "off"}
)
MIN_SPELLCHECK_LENGTH = 4
MIN_TOKEN_LENGTH = 2

WORDNET_POS = {"J": "a", "V": "v", "N": "n", "R": "r"}

FEATURE_FIELDS = ("tokens", "lemmas", "posTags")
FEATURES_SCHEMA = StructType(
    [StructField(name, ArrayType(StringType())) for name in FEATURE_FIELDS]
)

SLANG_LOOKUP = {key.lower(): value for key, value in SLANG.items()}

SLANG_PATTERN = re.compile(
    r"(?<![\w$@#])(?:"
    + "|".join(map(re.escape, sorted(SLANG_LOOKUP, key=len, reverse=True)))
    + r")(?!\w)",
    re.IGNORECASE,
)


def _is_negation(word: str) -> bool:
    return word.endswith("nt")


STOPWORDS = frozenset(
    word
    for word in (w.replace("'", "") for w in stopwords.words("english"))
    if word not in KEPT_STOPWORDS and not _is_negation(word)
)


def _expand_match(match: re.Match) -> str:
    original = match.group()
    expansion = SLANG_LOOKUP[original.lower()]
    return expansion.upper() if len(original) > 1 and original.isupper() else expansion


def expand_slang_text(text: str) -> str:
    return SLANG_PATTERN.sub(_expand_match, text)


@lru_cache(maxsize=1)
def _spell_checker() -> SpellChecker:
    return SpellChecker(language="en", distance=1)


@lru_cache(maxsize=1)
def _lemmatizer() -> WordNetLemmatizer:
    return WordNetLemmatizer()


@lru_cache(maxsize=65536)
def correct_spelling(word: str) -> str:
    if len(word) < MIN_SPELLCHECK_LENGTH or not word.isalpha():
        return word
    spell = _spell_checker()
    if word in spell:
        return word
    return (spell.correction(word) or word).replace("'", "")


def lemmatize(word: str, tag: str) -> str:
    return _lemmatizer().lemmatize(word, WORDNET_POS.get(tag[:1], "n"))


def is_content_word(word: str) -> bool:
    return len(word) >= MIN_TOKEN_LENGTH and word not in STOPWORDS


def analyse(tokens: list[str]) -> dict[str, list[str]]:
    tagged = pos_tag([correct_spelling(token) for token in tokens])
    kept = [(word, tag) for word, tag in tagged if is_content_word(word)]
    return {
        "tokens": [word for word, _ in kept],
        "lemmas": [lemmatize(word, tag) for word, tag in kept],
        "posTags": [tag for _, tag in kept],
    }


def _expand_slang_batch(texts: pd.Series) -> pd.Series:
    return texts.map(expand_slang_text)


def _linguistic_features_batch(tokens: pd.Series) -> pd.DataFrame:
    return pd.DataFrame(
        [analyse(list(row)) for row in tokens], columns=list(FEATURE_FIELDS)
    )


expand_slang = pandas_udf(_expand_slang_batch, StringType())
linguistic_features = pandas_udf(_linguistic_features_batch, FEATURES_SCHEMA)
