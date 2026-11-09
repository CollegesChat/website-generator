"""答卷脏数据预处理：基于规则的字段归一化。"""

# 性别填空里可能出现的括号，归一化前先剥掉
_GENDER_BRACKETS = "（()）"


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
