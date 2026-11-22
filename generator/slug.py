from collections import defaultdict
from collections.abc import Iterable

from pypinyin import Style, lazy_pinyin
from slugify import slugify

from .config import FILENAME_PREPROCESS


def make_pinyin_slug(text: str) -> str:
    """将中文文本转换为无声调拼音 slug"""
    pinyin_str = " ".join(lazy_pinyin(text, style=Style.NORMAL))
    return slugify(pinyin_str)


def make_legacy_slug(text: str) -> str:
    """旧站用 python-slugify 直吃中文（text-unidecode），用于拼返回旧版链接。"""
    return slugify(FILENAME_PREPROCESS.sub("", text.replace(" ", "-")))


def _tone_syllables(text: str) -> list[str]:
    """返回带声调数字的拼音音节列表（TONE3 风格，如 ['shan1', 'xi1']）"""
    return lazy_pinyin(text, style=Style.TONE3)


def _split_tone(syllable: str) -> tuple[str, str]:
    """拆分音节与声调数字：'shan3' -> ('shan', '3')"""
    if syllable[-1:].isdigit():
        return syllable[:-1], syllable[-1]
    return syllable, ""


class FileNameMap:
    """为全部校名预计算唯一拼音 slug。

    同音组内按音节声调区分：只给「全组声调不一致」的音节标数字，且全组
    成员一致标注；更长的校名（校区/学院变体）若以该同音组的 slug 为前缀，
    继承同样的标调位置。声调完全相同（仅字形不同）时退回全音节标调，
    仍无法区分时用数字后缀。
    """

    def __init__(self, names: Iterable[str]) -> None:
        self._cache: dict[str, str] = {}
        self._build(names)

    def __getitem__(self, name: str) -> str:
        return self._cache[name]

    def _build(self, names: Iterable[str]) -> None:
        groups: dict[str, list[str]] = defaultdict(list)
        tones: dict[str, list[str]] = {}
        bases: dict[str, str] = {}
        for name in names:
            text = FILENAME_PREPROCESS.sub("", name)
            base = make_pinyin_slug(text)
            groups[base].append(name)
            tones[name] = _tone_syllables(text)
            bases[name] = base

        # 每个同音组里声调不一致的音节位置
        positions_by_group = {
            base: _conflict_positions([tones[name] for name in group])
            for base, group in groups.items()
        }

        assigned: set[str] = set()
        for base in sorted(groups):
            group = sorted(groups[base])
            for index, name in enumerate(group):
                positions = positions_by_group[base] | _inherited_positions(
                    bases[name], len(tones[name]), positions_by_group
                )
                candidate = (
                    _annotate_tones(tones[name], positions) if positions else base
                )
                # 组内首个保留无声调 base；其余成员在标调仍撞车时依次退回
                # 全音节标调、数字后缀
                if index > 0:
                    if candidate in assigned or candidate == base:
                        candidate = slugify(" ".join(tones[name]))
                    if candidate in assigned or candidate == base:
                        n = 2
                        while f"{base}-{n}" in assigned:
                            n += 1
                        candidate = f"{base}-{n}"
                assigned.add(candidate)
                self._cache[name] = candidate


def _conflict_positions(tone_lists: list[list[str]]) -> set[int]:
    """返回同音组内声调不一致的音节位置；长度不齐的位置同样视为冲突。"""
    if len(tone_lists) < 2:
        return set()
    positions: set[int] = set()
    for i in range(max(map(len, tone_lists))):
        group_tones: set[str] = set()
        missing = False
        for syllables in tone_lists:
            if i < len(syllables):
                group_tones.add(_split_tone(syllables[i])[1])
            else:
                missing = True
        if missing or len(group_tones) > 1:
            positions.add(i)
    return positions


def _inherited_positions(
    base: str, syllable_count: int, positions_by_group: dict[str, set[int]]
) -> set[int]:
    """更长的校名继承其同音前缀组的标调位置（如校区/学院变体）。"""
    segments = base.split("-")
    if len(segments) != syllable_count:
        return set()
    positions: set[int] = set()
    for i in range(1, len(segments)):
        positions |= positions_by_group.get("-".join(segments[:i]), set())
    return positions


def _annotate_tones(tones: list[str], positions: set[int]) -> str:
    """仅给 positions 指定的音节保留声调数字，其余不带调。"""
    parts: list[str] = []
    for i, syllable in enumerate(tones):
        base_syllable, tone = _split_tone(syllable)
        parts.append(f"{base_syllable}{tone}" if i in positions else base_syllable)
    return slugify(" ".join(parts))
