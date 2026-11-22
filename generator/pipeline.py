"""问卷数据 -> Hugo markdown 的生成管线，debug 与生产构建共用。"""

import shutil
from collections import defaultdict
from collections.abc import Callable, Iterable
from datetime import datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import cast
from zoneinfo import ZoneInfo

import niquests
import polars as pl
from loguru import logger
from wenjuanxing_parser import QuestionnaireData, parse_questions
from wenjuanxing_parser.models import (
    Questionnaire,
    QuestionnaireResponse,
    ResponseStatus,
    SelectedOption,
    UserAnswer,
)
from yaml12 import parse_yaml

from .clean import normalize_school_name
from .config import (
    ARCHIVE_YEARS,
    FILENAME_PREPROCESS,
    SITE_DIR,
    V1_UNI_Q_NUM,
    V2_UNI_Q_NUM,
)
from .parser import qnum_extractor
from .province import FALLBACK_WEIGHT, build_province_weights, find_province
from .render import FileNameMap, render_combined_markdown, sanitize_filename
from .render.common import _answer_time, generate_markdown_path
from .slug import make_legacy_slug, make_pinyin_slug


def _fetch_text(source: Path | str) -> tuple[str | None, int | None]:
    """读取本地路径或远程 URL 的文本，返回 (内容, HTTP 状态)；本地路径状态为 None。"""
    if isinstance(source, Path):
        return source.read_text(encoding="utf-8"), None
    r = niquests.get(source)
    return (r.text, r.status_code) if r.status_code == 200 else (None, r.status_code)


def apply_answer_patches(
    responses: Iterable[QuestionnaireResponse],
    patch_source: Path | str,
) -> tuple[list[QuestionnaireResponse], int]:
    """按 patch yaml 声明的规则处理答案，返回新列表与替换条数。

    支持两种 type：
      - void: 按（序号, 题号）整题作废（置 empty/skipped）
      - reclassify_option: 把整题答案改判为指定选项；
        additional_text 覆写附加文本；keep_additional_text 保留受访者原文
        （仅单选/单选形态）；两者都不写则丢弃附加文本

    配置读取失败时保持原样，宁可漏清也不要中断整站构建。
    """
    statuses = {"empty": ResponseStatus.EMPTY, "skipped": ResponseStatus.SKIPPED}
    raw: object = None
    try:
        text, status = _fetch_text(patch_source)
        if text is None and status is not None:
            logger.warning(f"patch 配置不可用（HTTP {status}）: {patch_source}")
        raw = parse_yaml(text) if text else None
    except Exception as e:  # noqa: BLE001
        logger.warning(f"patch 配置加载失败，已跳过: {patch_source} {e!r}")
    if not isinstance(raw, list):
        if raw is not None:
            logger.warning(f"patch 配置格式异常（顶层应为 list）: {patch_source}")
        return list(responses), 0

    result = list(responses)
    index = {r.metadata.num: i for i, r in enumerate(result) if r.metadata}
    replaced = 0
    for rule in raw:
        if not isinstance(rule, dict):
            continue
        rule_type = str(rule.get("type", "void")).lower()
        questions = cast(list[int], rule.get("questions") or [])
        nums_raw = rule.get("nums")
        nums: set[int] = set(cast(Iterable[int], nums_raw or []))

        for num in sorted(nums - index.keys()):
            logger.warning(f"patch 指定的序号不在当前数据中: {num}")

        if rule_type == "void":
            status = statuses.get(str(rule.get("status", "empty")).lower())
            if status is None:
                logger.warning(f"未知 status，按 empty 处理: {rule.get('status')!r}")
                status = ResponseStatus.EMPTY
            for num in nums & index.keys():
                resp = result[index[num]]
                answers = dict(resp.answers)
                for q_num in questions:
                    answer = answers.get(q_num)
                    if answer is None or answer.value is status:
                        continue
                    answers[q_num] = UserAnswer(value=status)
                    replaced += 1
                result[index[num]] = QuestionnaireResponse(
                    answers=answers, metadata=resp.metadata
                )

        elif rule_type == "reclassify_option":
            option = cast(str, rule.get("option"))
            additional = cast("str | None", rule.get("additional_text"))
            keep_text = bool(rule.get("keep_additional_text"))
            for num in nums & index.keys():
                resp = result[index[num]]
                answers = dict(resp.answers)
                for q_num in questions:
                    answer = answers.get(q_num)
                    if answer is None:
                        continue
                    val = answer.value
                    new_text = additional
                    if new_text is None and keep_text:
                        if isinstance(val, SelectedOption):
                            new_text = val.additional_text
                        elif (
                            isinstance(val, list)
                            and len(val) == 1
                            and isinstance(val[0], SelectedOption)
                        ):
                            new_text = val[0].additional_text
                    answers[q_num] = UserAnswer(
                        value=SelectedOption(
                            text=option, additional_text=new_text or None
                        ),
                        valid=answer.valid,
                        error_msg=answer.error_msg,
                    )
                    replaced += 1
                result[index[num]] = QuestionnaireResponse(
                    answers=answers, metadata=resp.metadata
                )
        else:
            logger.warning(f"未知 patch type，已跳过: {rule_type!r}")
    return result, replaced


def collect_universities(
    survey_data: Iterable[QuestionnaireResponse],
    uni_q_num: int,
) -> tuple[
    dict[str, list[QuestionnaireResponse]], dict[str, list[QuestionnaireResponse]]
]:
    """遍历问卷数据，按学校名分组，最近 ARCHIVE_YEARS 年内为 active，更早为 archived"""
    archive_time = datetime.now(ZoneInfo("Asia/Shanghai")) - timedelta(
        days=ARCHIVE_YEARS * 365
    )
    universities: defaultdict[str, list[QuestionnaireResponse]] = defaultdict(list)
    universities_archived: defaultdict[str, list[QuestionnaireResponse]] = defaultdict(
        list
    )
    for resp in survey_data:
        uni_answer = resp.answers[uni_q_num]
        name = normalize_school_name(str(uni_answer.value))
        if not name:
            continue
        if resp.metadata and _answer_time(resp) < archive_time:
            universities_archived[name].append(resp)
            continue
        universities[name].append(resp)
    for group in (universities, universities_archived):
        for entries in group.values():
            entries.reverse()
    return dict(universities), dict(universities_archived)


def combine_university_groups(
    *groups: dict[str, list[QuestionnaireResponse]],
) -> dict[str, list[QuestionnaireResponse]]:
    """按学校名合并多份分组结果（如 active + archived / v1 + v2），并按时间倒序。"""
    combined: defaultdict[str, list[QuestionnaireResponse]] = defaultdict(list)
    for group in groups:
        for name, responses in group.items():
            combined[name].extend(responses)
    for responses in combined.values():
        responses.sort(key=_answer_time, reverse=True)
    return dict(combined)


def replay_old_slugs(names: Iterable[str]) -> dict[str, str]:
    """按旧版算法重放 slug，返回 {cleaned_name: old_slug} 供生成 redirect alias。

    旧逻辑对排序后的原始校名逐个取 cleaned name 计数；FileNameMap 则按 cleaned name
    分组排序，同音组内的先后可能不同，因此不能用组下标反推历史 slug。
    """
    counters: dict[str, int] = {}
    old: dict[str, str] = {}
    for name in sorted(names):
        cleaned = sanitize_filename(name)
        base = make_pinyin_slug(FILENAME_PREPROCESS.sub("", cleaned))
        count = counters.get(base, 0) + 1
        counters[base] = count
        old[cleaned] = base if count == 1 else f"{base}-{count}"
    return old


def build_archived_cross_aliases(
    filename_map: FileNameMap,
    active_names: Iterable[str],
    archived_names: Iterable[str],
) -> dict[str, list[str]]:
    """为只存在于归档区的学校补旧 active URL 的跳转 alias。

    归档切分按「最近 ARCHIVE_YEARS 年有无答卷」滚动计算，学校掉进归档区后
    active URL 会消失。历史 active URL 无法精确还原（取决于当时的同音校名
    集合），这里覆盖三种可能来源：当前 slug、无声调 base、全量旧算法 slug；
    已被真实页面或其它 alias 占用的路径跳过。
    """
    all_names = set(active_names) | set(archived_names)
    union_old = replay_old_slugs(all_names)
    active_old = replay_old_slugs(active_names)
    archived_old = replay_old_slugs(archived_names)

    occupied = {f"/universities/{filename_map[name]}/" for name in active_names}
    occupied |= {
        f"/archived/universities/{filename_map[name]}/" for name in archived_names
    }
    occupied |= {
        f"/universities/{old}/"
        for name, old in active_old.items()
        if old != filename_map[name]
    }
    occupied |= {
        f"/archived/universities/{old}/"
        for name, old in archived_old.items()
        if old != filename_map[name]
    }

    cross: dict[str, list[str]] = {}
    for name in sorted(set(archived_names) - set(active_names)):
        base = make_pinyin_slug(FILENAME_PREPROCESS.sub("", name))
        candidates = [
            f"/universities/{filename_map[name]}/",
            f"/universities/{base}/",
            f"/universities/{union_old[name]}/",
        ]
        aliases: list[str] = []
        for path in dict.fromkeys(candidates):
            if path in occupied:
                continue
            occupied.add(path)
            aliases.append(path)
        if aliases:
            cross[name] = aliases
    return cross


def build_legacy_aliases(
    filename_map: FileNameMap,
    active_names: list[str],
    archived_names: list[str],
    active_old: dict[str, str],
    archived_old: dict[str, str],
    cross_aliases: dict[str, list[str]],
) -> dict[str, list[str]]:
    """旧站用 text-unidecode slug；只为未被真实页面或 alias 占用的路径补跳转。

    后缀按 v1.csv 首次出现顺序重放（旧站 FilenameMap 惰性计数）；占用集合跨分区
    共享，避免 alias 打到另一区的真实页面。
    """
    occupied = {f"/universities/{filename_map[n]}/" for n in active_names}
    occupied |= {f"/archived/universities/{filename_map[n]}/" for n in archived_names}
    occupied |= {
        f"/universities/{old}/" for n, old in active_old.items() if old != filename_map[n]
    }
    occupied |= {
        f"/archived/universities/{old}/"
        for n, old in archived_old.items()
        if old != filename_map[n]
    }
    for paths in cross_aliases.values():
        occupied.update(paths)

    aliases: dict[str, list[str]] = defaultdict(list)
    for names, url_prefix in (
        (active_names, "/universities"),
        (archived_names, "/archived/universities"),
    ):
        counters: dict[str, int] = {}
        for name in names:
            base = make_legacy_slug(name)
            count = counters.get(base, 0) + 1
            counters[base] = count
            legacy = base if count == 1 else f"{base}-{count}"
            if legacy == filename_map[name]:
                continue
            path = f"{url_prefix}/{legacy}/"
            if path in occupied:
                continue
            occupied.add(path)
            aliases[name].append(path)
    return dict(aliases)


def write_combined_universities(
    v1_universities: dict[str, list[QuestionnaireResponse]],
    v2_universities: dict[str, list[QuestionnaireResponse]],
    v1_questionnaire: Questionnaire,
    v2_questionnaire: Questionnaire | None,
    province_mapping: list[tuple[str, str]],
    archived: bool,
    v1_enroll: dict[int, str] | None = None,
    *,
    filename_map: FileNameMap | None = None,
    old_slugs: dict[str, str] | None = None,
    cross_aliases: dict[str, list[str]] | None = None,
    legacy_aliases: dict[str, list[str]] | None = None,
) -> None:
    """按学校名把 v1/v2 答卷合并渲染到同一个 md 文件。

    只有 v1 或只有 v2 的学校也照样生成，缺失的那一份传空列表即可。
    filename_map / old_slugs 可传入跨分区共享的预计算结果；cross_aliases 是
    「归档区独有学校 -> 旧 active URL」的补充跳转。
    """
    university_names = set(v1_universities) | set(v2_universities)
    section = "归档区" if archived else "活跃区"
    total = len(university_names)
    logger.info(
        f"开始生成{section} markdown 文件: 共 {total} 所 "
        f"(v1: {len(v1_universities)}, v2: {len(v2_universities)})"
    )
    name_to_cleaned = {name: sanitize_filename(name) for name in university_names}
    if filename_map is None:
        filename_map = FileNameMap(name_to_cleaned.values())
    if old_slugs is None:
        old_slugs = replay_old_slugs(university_names)
    url_prefix = "/archived/universities" if archived else "/universities"
    province_weights = build_province_weights(prov for _, prov in province_mapping)
    written_dirs: set[Path] = set()
    for name in sorted(university_names):
        cleaned_name = name_to_cleaned[name]
        slug = filename_map[cleaned_name]
        old = old_slugs.get(cleaned_name)
        aliases: list[str] = []
        if old and old != slug:
            aliases.append(f"{url_prefix}/{old}/")
        if cross_aliases:
            aliases.extend(cross_aliases.get(cleaned_name, ()))
        if legacy_aliases:
            aliases.extend(
                p
                for p in legacy_aliases.get(cleaned_name, ())
                if p.startswith(f"{url_prefix}/")
            )
        aliases = list(dict.fromkeys(aliases))
        province = find_province(cleaned_name, province_mapping)
        target = generate_markdown_path(province, cleaned_name, archived)
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.parent not in written_dirs:
            weight = province_weights.get(province, FALLBACK_WEIGHT)
            (target.parent / "_index.md").write_text(
                data=f"---\nbookCollapseSection: true\nweight: {weight}\n---",
                encoding="utf-8",
            )
            written_dirs.add(target.parent)
        target.write_text(
            render_combined_markdown(
                cleaned_name,
                v1_universities.get(name, []),
                v2_universities.get(name, []),
                v1_questionnaire,
                v2_questionnaire,
                slug,
                archived,
                v1_enroll,
                aliases=aliases,
            ),
            encoding="utf-8",
        )
    logger.info(f"已生成{section} markdown 文件: 共 {total} 所")


def clean_university_pages() -> None:
    """删除旧的高校页面，避免跨构建残留导致同 slug 撞车。

    cascade 规则 ``url: /universities/:slug/`` 会把 URL 压平到 slug，
    若学校省份归类在构建间变化，旧目录下的文件不会被覆盖，两份同 slug 共存即撞车。
    只清理省份子目录，保留段级 ``_index.md``（含 cascade）。
    """
    for section in ("universities", "archived/universities"):
        base = SITE_DIR / "content" / "docs" / section
        if not base.is_dir():
            continue
        for child in base.iterdir():
            if child.is_dir():
                shutil.rmtree(child)
        logger.info(f"已清理旧的高校页面: {base}")


def build_university_pages(
    v1_survey_data: Iterable[QuestionnaireResponse],
    v2_survey_data: Iterable[QuestionnaireResponse],
    v1_questionnaire: Questionnaire,
    v2_questionnaire: Questionnaire | None,
    province_mapping: list[tuple[str, str]],
    split_archived: bool = True,
    clean: bool = False,
    v1_enroll: dict[int, str] | None = None,
) -> None:
    """把 v1/v2 答卷分组后写盘。

    split_archived=False 时 active 与 archived 合并进同一个页面（debug 预览用）。
    clean=True 时写入前删除旧的高校页面，避免跨构建残留导致 slug 撞车。
    v1_enroll 是「答题序号 -> 入学时间」映射（仅 v1 腾讯导入批次有），渲染器按序号伺机读取。
    """
    if clean:
        clean_university_pages()
    v1_active, v1_archived = collect_universities(v1_survey_data, V1_UNI_Q_NUM)
    v2_active, v2_archived = collect_universities(v2_survey_data, V2_UNI_Q_NUM)
    logger.info(
        f"v1: {len(set(v1_active) | set(v1_archived))} 所学校, "
        f"v2: {len(set(v2_active) | set(v2_archived))} 所学校"
    )
    if not split_archived:
        write_combined_universities(
            combine_university_groups(v1_active, v1_archived),
            combine_university_groups(v2_active, v2_archived),
            v1_questionnaire,
            v2_questionnaire,
            province_mapping,
            archived=False,
            v1_enroll=v1_enroll,
        )
        return

    # 两个分区共用一套 slug：同音消歧只看全量校名，避免同一学校在两区的
    # slug 不一致；旧 slug 仍按分区各自重放，保证 alias 指向该区历史 URL。
    active_names = list(
        dict.fromkeys(sanitize_filename(n) for n in (*v1_active, *v2_active))
    )
    archived_names = list(
        dict.fromkeys(sanitize_filename(n) for n in (*v1_archived, *v2_archived))
    )
    # 同名校在两区都出现时会重复，去重避免 FileNameMap 把自身当成同音冲突而全标调
    filename_map = FileNameMap(dict.fromkeys([*active_names, *archived_names]))
    active_old = replay_old_slugs(active_names)
    archived_old = replay_old_slugs(archived_names)
    cross_aliases = build_archived_cross_aliases(
        filename_map, active_names, archived_names
    )
    logger.info(f"为 {len(cross_aliases)} 所归档学校补充旧活跃区 URL 跳转")
    legacy_aliases = build_legacy_aliases(
        filename_map, active_names, archived_names, active_old, archived_old, cross_aliases
    )
    logger.info(f"为 {len(legacy_aliases)} 所学校补充旧站 URL 跳转")

    write_combined_universities(
        v1_active,
        v2_active,
        v1_questionnaire,
        v2_questionnaire,
        province_mapping,
        archived=False,
        v1_enroll=v1_enroll,
        filename_map=filename_map,
        old_slugs=active_old,
        legacy_aliases=legacy_aliases,
    )
    write_combined_universities(
        v1_archived,
        v2_archived,
        v1_questionnaire,
        v2_questionnaire,
        province_mapping,
        archived=True,
        v1_enroll=v1_enroll,
        filename_map=filename_map,
        old_slugs=archived_old,
        cross_aliases=cross_aliases,
        legacy_aliases=legacy_aliases,
    )


def load_questionnaire(source: Path | str) -> Questionnaire | None:
    """从本地 yaml 文件或远程 URL 加载问卷定义，失败只告警并返回 None。"""
    try:
        text, status = _fetch_text(source)
        if text is None:
            logger.warning(f"问卷下载失败（HTTP {status}）: {source}")
            return None
        raw = parse_yaml(text)
        if not isinstance(raw, (list, dict)):
            logger.warning(f"问卷格式异常（顶层应为 list 或 dict）: {source}")
            return None
        return parse_questions(raw)
    except Exception as e:  # noqa: BLE001
        logger.warning(f"问卷加载失败，已跳过: {source} {e!r}")
        return None


def _collect_enroll(df: pl.DataFrame) -> dict[int, str]:
    """从原始表抽出「入学时间」列（改名自 v1 弃用列），按答题序号建索引。

    主 v1.csv 没有此列时返回空表，渲染器便不会显示；腾讯导入批次才有。
    """
    if "入学时间" not in df.columns or "答题序号" not in df.columns:
        return {}
    nums = df["答题序号"].to_list()
    vals = df["入学时间"].to_list()
    return {
        int(n): str(v).strip()
        for n, v in zip(nums, vals)
        if v is not None and str(v).strip()
    }


def load_remote_survey_data(
    url: str, questionnaire: Questionnaire, meta_extractor: Callable
) -> tuple[list[QuestionnaireResponse], dict[int, str]] | None:
    """拉取远程答卷 CSV，不存在或解析失败时返回 None。

    返回 (答卷列表, 入学时间映射)；入学时间映射为空表表示该批次无此列。
    """
    try:
        r = niquests.get(url)
        if r.status_code != 200:
            logger.warning(f"答卷数据不可用（HTTP {r.status_code}）: {url}")
            return None
        content = r.content or b""
        if not content.strip():
            logger.warning(f"答卷数据为空: {url}")
            return None
        df = pl.read_csv(BytesIO(content), truncate_ragged_lines=True)
        data = QuestionnaireData.from_dataframe(
            df,
            questionnaire,
            meta_extractor=meta_extractor,
            q_num_extractor=qnum_extractor,
        )
        return list(data), _collect_enroll(df)
    except Exception as e:  # noqa: BLE001
        logger.warning(f"答卷解析失败，已跳过: {url} {e!r}")
        return None
