import re
from collections import defaultdict
from collections.abc import Iterable

from pypinyin import Style, lazy_pinyin
from slugify import slugify

from .config import FILENAME_PREPROCESS

# 拆分带声调数字的音节：shan3 -> ('shan', '3'); shan -> ('shan', '')
_TONE_RE = re.compile(r"^([a-zA-Z]+)(\d?)$")


def make_pinyin_slug(text: str) -> str:
    """将中文文本转换为无声调拼音 slug"""
    pinyin_str = " ".join(lazy_pinyin(text, style=Style.NORMAL))
    return slugify(pinyin_str)


def _tone_syllables(text: str) -> list[str]:
    """返回带声调数字的拼音音节列表（TONE3 风格，如 ['shan1', 'xi1']）"""
    return lazy_pinyin(text, style=Style.TONE3)


def _split_tone(syllable: str) -> tuple[str, str]:
    """拆分音节与声调数字：'shan3' -> ('shan', '3')"""
    m = _TONE_RE.match(syllable)
    if m:
        return m.group(1), m.group(2)
    return syllable, ""


class FileNameMap:
    """为全部校名预计算唯一拼音 slug。

    同音冲突时优先用声调数字区分（仅标注与首个同名声调不同的音节），
    仍无法区分时全音节标调，最后兜底数字后缀。首个同名保留无声调 base slug
    以兼容旧 URL。
    """

    def __init__(self, names: Iterable[str]) -> None:
        self._cache: dict[str, str] = {}
        self._build(names)

    def __getitem__(self, name: str) -> str:
        return self._cache[name]

    def _build(self, names: Iterable[str]) -> None:
        groups: dict[str, list[str]] = defaultdict(list)
        for name in names:
            base = make_pinyin_slug(FILENAME_PREPROCESS.sub("", name))
            groups[base].append(name)

        for base, group in groups.items():
            group = sorted(group)
            if len(group) == 1:
                self._cache[group[0]] = base
                continue

            first = group[0]
            self._cache[first] = base

            first_clean = FILENAME_PREPROCESS.sub("", first)
            first_tones = _tone_syllables(first_clean)
            assigned: set[str] = {base}

            for name in group[1:]:
                tones = _tone_syllables(FILENAME_PREPROCESS.sub("", name))
                candidate = self._differing_tone_slug(tones, first_tones)
                if candidate in assigned or candidate == base:
                    candidate = slugify(" ".join(tones))
                if candidate in assigned or candidate == base:
                    n = 2
                    while f"{base}-{n}" in assigned:
                        n += 1
                    candidate = f"{base}-{n}"
                assigned.add(candidate)
                self._cache[name] = candidate

    @staticmethod
    def _differing_tone_slug(tones: list[str], first_tones: list[str]) -> str:
        """仅标注与首个同名声调不同的音节，其余保持无声调。"""
        parts: list[str] = []
        for i, syl in enumerate(tones):
            base_syl, tone = _split_tone(syl)
            if i < len(first_tones):
                _, first_tone = _split_tone(first_tones[i])
                parts.append(f"{base_syl}{tone}" if tone != first_tone else base_syl)
            else:
                parts.append(syl)
        return slugify(" ".join(parts))
