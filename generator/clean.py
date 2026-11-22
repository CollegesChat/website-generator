"""答卷脏数据预处理：基于规则的字段归一化。"""

import regex as re
import zhconv

# 性别填空里可能出现的括号，归一化前先剥掉
_GENDER_BRACKETS = "（()）"

# 校名分组前剥除所有 Unicode 标点（\p{P}）与符号（\p{S}），
# 保留汉字、字母、数字，避免硬编码 CJK 标点遗漏
_NAME_PUNCT_RE = re.compile(r"[\p{P}\p{S}]")

# 含外语校名只剥除括号井号，保留空格与撇号、逗号等其余标点——
# 外文依赖空格分词，撇号逗号是校名固有部分（King's / UC, Davis），
# 全去掉会显示成 UniversityofManchester / KingsCollegeLondon。
_NAME_PUNCT_LIGHT_RE = re.compile(r"[\(\)（）【】#]")
# 检测非汉字字母（ASCII / 西里尔 / 谚文等）
_FOREIGN_LETTER_RE = re.compile(r"[^\P{L}\p{Han}]")
_HAN_RE = re.compile(r"\p{Han}")


def has_foreign_name(name: str, threshold: float = 0.5) -> bool:
    """是否应视为外文校名。

    按字母占比判断：非汉字字母 / (汉字 + 非汉字字母) >= threshold。
    纯中文、或仅夹杂单个外文字母（如「B区」）都不算外文。
    """
    han = len(_HAN_RE.findall(name))
    foreign = len(_FOREIGN_LETTER_RE.findall(name))
    total = han + foreign
    return total > 0 and foreign / total >= threshold


def _to_simplified(text: str) -> str:
    return zhconv.convert(text, "zh-cn")


def normalize_school_name(name: str) -> str:
    """归一化校名，同时作为分组 key 与页面显示名。

    含外语（非汉字字母）的校名：简繁转换 → 只去括号井号，保留空格与其余标点。
    纯中文校名：简繁转换 → 去所有标点 → 去所有空白（中文空格无意义，用于合并变体）。
    """
    s = _to_simplified(name)
    if _FOREIGN_LETTER_RE.search(s):
        s = _NAME_PUNCT_LIGHT_RE.sub("", s)
    else:
        s = _NAME_PUNCT_RE.sub("", s)
        s = re.sub(r"\s+", "", s)
    return s.strip()


def normalize_gender(value: str) -> str:
    """归一化性别填空值。

    仅在无歧义时纠正（恰好含「男」或「女」其一），否则原样返回：
    - 精确 男/女 直接保留
    - 括号包裹、嵌入「不愿透露」、同义词等含单个性别字的提取为 男/女
    - 「不愿透露」归一为全角括号形式
    - 两性都有（歧义）或都没有（乱填）原样保留，绝不猜测
    """
    s = value.strip()
    for ch in _GENDER_BRACKETS:
        s = s.replace(ch, "")
    s = s.strip()
    if s in ("男", "女"):
        return s
    if s == "不愿透露":
        return "（不愿透露）"
    has_male = "男" in s
    has_female = "女" in s
    if has_male and not has_female:
        return "男"
    if has_female and not has_male:
        return "女"
    return value


def is_anonymous_nickname(nickname: str) -> bool:
    """代号是否应视为匿名。

    - 空串（EMPTY/SKIPPED/None 经 _format_meta_value 后为 ""）
    - 以「匿名受访者」开头的变体（如「匿名受访者6666」「匿名受访者（2026年填写）」）
    """
    return not nickname or nickname.startswith("匿名受访者")
