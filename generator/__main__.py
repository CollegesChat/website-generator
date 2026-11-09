"""入口：debug 预览 / 正式构建。生成逻辑在 pipeline.py，debug 数据在 _debug.py。"""

import argparse
from pathlib import Path
from typing import cast

import niquests
from loguru import logger

from .config import (
    CSV_URL,
    DATA_URL,
    DOC_URL,
    PATCHES_URL,
    QUESTIONNAIRES_URL,
    REQUIRED_DOCS,
    SITE_DIR,
    V1_ADDITIONS_URL,
)
from .parser import legacy_meta_extractor, new_meta_extractor
from .pipeline import (
    apply_answer_patches,
    build_university_pages,
    load_questionnaire,
    load_remote_survey_data,
)
from .province import load_province_mapping


def download_files(names: list[str], base_url: str, root: Path) -> None:
    """下载缺失的文件到 root 目录"""
    root.mkdir(parents=True, exist_ok=True)
    for name in names:
        is_remote = name.startswith("http")
        url = name if is_remote else base_url + name
        local_file = root / (name.split("/")[-1] if is_remote else name)
        if local_file.exists():
            logger.warning(f"Skipped: {local_file.relative_to(root)} already exists")
            continue
        logger.info(f"Downloading {local_file} from {url}...")
        r = niquests.get(url)
        if r.status_code == 200:
            local_file.write_bytes(cast(bytes, r.content))
            logger.info(f"Saved {name}")
        else:
            logger.error(f"Failed to download {name}, status code: {r.status_code}")


def run_build(clean: bool = False) -> None:
    logger.info("开始检查并同步远程资源文件...")
    download_files(
        REQUIRED_DOCS, DOC_URL, SITE_DIR / "content" / "docs" / "choose-a-college"
    )
    v1_questionnaire = load_questionnaire(QUESTIONNAIRES_URL[0])
    if v1_questionnaire is None:
        raise SystemExit("v1 问卷加载失败，终止构建")
    v1_result = load_remote_survey_data(
        DATA_URL[0], v1_questionnaire, legacy_meta_extractor
    )
    if v1_result is None:
        raise SystemExit("v1 答卷数据加载失败，终止构建")
    v1_survey_data, v1_enroll = v1_result

    # 人工导入批次不在 v1.csv 里，单独一份；拿不到（尚未上传 / 404）就跳过
    imported_result = load_remote_survey_data(
        V1_ADDITIONS_URL, v1_questionnaire, legacy_meta_extractor
    )
    if imported_result:
        imported, imported_enroll = imported_result
        logger.info(f"合并人工导入批次 {len(imported)} 条")
        v1_survey_data = [*v1_survey_data, *imported]
        v1_enroll = {**v1_enroll, **imported_enroll}

    province_mapping = load_province_mapping(niquests.get(CSV_URL).content or b"")

    # v2 问卷/答卷可能尚未上线，拿不到就只生成 v1，不影响整站构建
    v2_questionnaire = load_questionnaire(QUESTIONNAIRES_URL[1])
    v2_result = (
        load_remote_survey_data(DATA_URL[1], v2_questionnaire, new_meta_extractor)
        if v2_questionnaire is not None
        else None
    )
    if v2_result is None:
        logger.warning("v2 数据不可用，本次仅生成 v1 内容")
        v2_survey_data = []
    else:
        v2_survey_data, _ = v2_result
        v2_survey_data, patched = apply_answer_patches(v2_survey_data, PATCHES_URL)
        if patched:
            logger.info(f"按 patch 配置处理 {patched} 处答案")

    build_university_pages(
        v1_survey_data,
        v2_survey_data,
        v1_questionnaire,
        v2_questionnaire,
        province_mapping,
        clean=clean,
        v1_enroll=v1_enroll,
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="generator",
        description="问卷数据 -> Hugo Markdown 生成器",
    )
    sub = parser.add_subparsers(dest="command")

    build_p = sub.add_parser("build", help="生产构建（默认子命令）")
    build_p.add_argument(
        "--clean",
        action="store_true",
        help="写入前删除旧的高校 md 文件，避免跨构建残留导致 slug 撞车",
    )

    debug_p = sub.add_parser("debug", help="本地数据 + mock 预览渲染")
    debug_p.add_argument(
        "file",
        nargs="?",
        help="可选答卷文件（.csv/.xlsx），其答卷会按学校合并进 mock 数据",
    )
    debug_p.add_argument(
        "--clean",
        action="store_true",
        help="写入前删除旧的高校 md 文件",
    )

    args = parser.parse_args()

    if args.command is None or args.command == "build":
        run_build(clean=getattr(args, "clean", False))
    elif args.command == "debug":
        from ._debug import run_debug

        run_debug(file=args.file, clean=args.clean)


if __name__ == "__main__":
    main()
