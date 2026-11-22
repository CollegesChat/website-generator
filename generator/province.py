from collections.abc import Iterable
from io import BytesIO

import polars as pl
import regex as re
from pypinyin import Style, lazy_pinyin

from .clean import has_foreign_name

NORMAL_NAME_MATCHER = re.compile(r"^(?!.*(?:高中|初中|中学)).*?(?:大学?|学院|学校).*$")

# 固定位置的分区：前两项由 find_province 兜底，后两项来自线上省份表
FIRST_SECTIONS = ("不予收录", "国外", "澳门", "香港")
LAST_SECTIONS = ("其他",)
FALLBACK_WEIGHT = 9990


def _pinyin_key(province: str) -> tuple[list[str], str]:
    """读音升序；同音（山西/陕西）再按字形定序，保证构建结果稳定。"""
    return lazy_pinyin(province, style=Style.NORMAL), province


def build_province_weights(provinces: Iterable[str]) -> dict[str, int]:
    """给各分区排 Hugo weight：不予收录、国外、澳门、香港置顶，其他垫底，其余按拼音 A→Z。

    省份清单取自数据集而非硬编码；读音交给 pypinyin，词典能把「重庆」读成
    chóngqìng 而不是 zhòngqìng。
    """
    middle = sorted(
        set(provinces) - set(FIRST_SECTIONS) - set(LAST_SECTIONS), key=_pinyin_key
    )
    # 步长 10：留出插空余量，新增分区不必重排整表
    return {
        name: (i + 1) * 10
        for i, name in enumerate([*FIRST_SECTIONS, *middle, *LAST_SECTIONS])
    }


def load_province_mapping(csv_bytes: bytes) -> list[tuple[str, str]]:
    """返回按学校名长度降序排列的 (学校名, 省份) 列表，确保长名优先匹配"""
    df = pl.read_csv(
        BytesIO(csv_bytes), has_header=False, new_columns=["province", "name"]
    )
    pairs = list(zip(df["name"].to_list(), df["province"].to_list(), strict=True))
    pairs.sort(key=lambda p: len(p[0]), reverse=True)
    return pairs


def find_province(name: str, mapping: list[tuple[str, str]]) -> str:
    for key, prov in mapping:
        if key in name:
            return prov
    if has_foreign_name(name):
        return "国外"
    if not NORMAL_NAME_MATCHER.search(name):
        return "不予收录"
    return "其他"
