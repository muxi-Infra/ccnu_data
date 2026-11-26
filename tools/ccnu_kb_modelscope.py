"""魔搭社区（ModelScope）私有数据集一键上传与下游拉取解压工具。

默认创建/写入 **私有数据集（PRIVATE）**，绝不向公开空间泄露校内名单公示页或 project 权限原件；
支持：
- `upload`: 上传 341 MB 下游交付包（`delivery`）与/或 5.79 GB 原件+缓存大包（`source`），支持可选分片（`--max-part-mb`）与 SHA-256 清单；
- `download`: 下游按需只拉 `delivery`（341 MB）或全量 `all`，支持自动合并分片、校验 SHA-256、解压至仓库 `data/` 并自动修正本机 `LATEST.json` 绝对路径。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from ccnu_kb import pipeline

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUTS_DIR = REPO_ROOT / "outputs"
DEFAULT_DELIVERY_ZIP = "ccnu-kb-delivery-kb-20261126-v2-ocr.zip"
DEFAULT_SOURCE_ZIP = "ccnu-kb-source-and-cache-20261126.zip"
MANIFEST_NAME = "ccnu_kb_bundle_manifest.json"


def _resolve_modelscope_token(cli_token: str = "") -> str:
    """按优先级解析魔搭访问令牌：CLI 参数 > 终端环境变量 > .env（绝不打印密钥）。"""
    pipeline.load_dotenv_if_present(REPO_ROOT / ".env")
    for cand in (cli_token, os.environ.get("MODELSCOPE_API_TOKEN", ""), os.environ.get("MODELSCOPE_TOKEN", "")):
        if cand and cand.strip():
            return cand.strip()
    return ""


def sha256_file(path: Path, *, chunk_size: int = 4 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            buf = f.read(chunk_size)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


def split_file_if_needed(src: Path, work_dir: Path, *, max_part_mb: int = 0) -> list[Path]:
    """若文件超过 max_part_mb（>0），切分为 .part001/.part002... 分片；否则直接返回原文件。"""
    if max_part_mb <= 0:
        return [src]
    part_bytes = max_part_mb * 1024 * 1024
    if src.stat().st_size <= part_bytes:
        return [src]
    work_dir.mkdir(parents=True, exist_ok=True)
    parts: list[Path] = []
    idx = 1
    with src.open("rb") as rf:
        while True:
            part_path = work_dir / f"{src.name}.part{idx:03d}"
            written = 0
            with part_path.open("wb") as wf:
                while written < part_bytes:
                    buf = rf.read(min(4 * 1024 * 1024, part_bytes - written))
                    if not buf:
                        break
                    wf.write(buf)
                    written += len(buf)
            if written == 0:
                part_path.unlink(missing_ok=True)
                break
            parts.append(part_path)
            idx += 1
    return parts


def reassemble_parts(parts: list[Path], out_path: Path) -> Path:
    """将按序号排列的 .part001/... 分片顺序合并还原为完整压缩包。"""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(out_path.suffix + ".tmp")
    with tmp.open("wb") as wf:
        for p in sorted(parts, key=lambda x: x.name):
            with p.open("rb") as rf:
                while True:
                    buf = rf.read(4 * 1024 * 1024)
                    if not buf:
                        break
                    wf.write(buf)
    if out_path.exists():
        out_path.unlink()
    tmp.replace(out_path)
    return out_path


def rewrite_latest_pointer_for_local_root(repo_root: Path) -> Path | None:
    """解压后将 data/ccnu_kb/LATEST.json 中的路径自动修正为当前机器的仓库绝对路径。"""
    latest_path = repo_root / "data" / "ccnu_kb" / "LATEST.json"
    if not latest_path.is_file():
        return None
    obj = json.loads(latest_path.read_text(encoding="utf-8"))
    run_id = obj.get("run_id")
    if not run_id:
        return latest_path
    release_dir = (repo_root / "data" / "ccnu_kb" / "releases" / run_id).resolve()
    delivery_dir = (release_dir / "05_delivery").resolve()
    obj["release_dir"] = str(release_dir)
    obj["delivery_dir"] = str(delivery_dir)
    latest_path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    return latest_path


def extract_bundle_zip(zip_path: Path, target_root: Path) -> int:
    """安全解压 ZIP/ZIP64（防路径穿越），返回解压文件数。"""
    target_resolved = target_root.resolve()
    count = 0
    with zipfile.ZipFile(zip_path, "r") as zf:
        for info in zf.infolist():
            dest = (target_resolved / info.filename).resolve()
            if target_resolved not in dest.parents and dest != target_resolved:
                raise ValueError(f"检测到非法解压路径穿越：{info.filename}")
            zf.extract(info, target_resolved)
            if not info.is_dir():
                count += 1
    return count


def _select_local_bundles(outputs_dir: Path, scope: str, delivery_name: str, source_name: str) -> list[tuple[str, Path]]:
    items: list[tuple[str, Path]] = []
    if scope in ("delivery", "all"):
        p = outputs_dir / delivery_name
        if not p.is_file():
            raise SystemExit(f"找不到下游交付压缩包：{p}")
        items.append(("delivery", p))
    if scope in ("source", "all"):
        p = outputs_dir / source_name
        if not p.is_file():
            raise SystemExit(f"找不到原件与缓存压缩包：{p}")
        items.append(("source", p))
    return items


def _list_remote_file_sizes(api, repo_id: str, token: str) -> dict[str, int]:
    """递归列出魔搭数据集当前已有文件及字节大小，供断点续传自动跳过。"""
    existing: dict[str, int] = {}
    page = 1
    while True:
        batch = api.get_dataset_files(repo_id, recursive=True, page_number=page, page_size=100, token=token)
        if not batch:
            break
        for item in batch:
            p = item.get("Path") or ""
            sz = int(item.get("Size") or 0)
            if p:
                existing[p] = sz
        if len(batch) < 100:
            break
        page += 1
    return existing


def _upload_file_with_retry(
    api,
    *,
    repo_id: str,
    local_path: Path,
    remote_path: str,
    commit_message: str,
    token: str,
    retries: int = 4,
) -> None:
    """带指数退避自动重试的单文件上传（断连重试时魔搭按 SHA-256 自动秒复用已传 LFS 块）。"""
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            api.upload_file(
                repo_id=repo_id,
                repo_type="dataset",
                path_or_fileobj=str(local_path),
                path_in_repo=remote_path,
                commit_message=commit_message,
                token=token,
            )
            return
        except Exception as exc:
            last_err = exc
            if attempt >= retries:
                break
            wait_s = min(60, 5 * (2 ** (attempt - 1)))
            print(
                f"[ModelScope] 上传 {remote_path} 第 {attempt}/{retries} 次遇到波动：{exc}，{wait_s}s 后自动重试...",
                flush=True,
            )
            time.sleep(wait_s)
    raise RuntimeError(f"上传 {remote_path} 连续 {retries} 次失败：{last_err}") from last_err


def cmd_upload(args: argparse.Namespace) -> int:
    bundles = _select_local_bundles(args.outputs_dir, args.scope, args.delivery_zip, args.source_zip)
    plan: list[dict] = []
    part_work_dir = args.outputs_dir / "_ms_parts"

    for group, zip_path in bundles:
        print(f"[ModelScope] 计算 SHA-256：{zip_path.name} ({zip_path.stat().st_size / 1048576:.1f} MB)...", flush=True)
        digest = sha256_file(zip_path)
        if args.dry_run:
            # dry-run 仅预估分片路径，不落盘切分
            part_bytes = args.max_part_mb * 1024 * 1024 if args.max_part_mb > 0 else 0
            if part_bytes and zip_path.stat().st_size > part_bytes:
                n_parts = (zip_path.stat().st_size + part_bytes - 1) // part_bytes
                upload_files = [part_work_dir / f"{zip_path.name}.part{i:03d}" for i in range(1, n_parts + 1)]
            else:
                upload_files = [zip_path]
        else:
            # 断点续传：若已有分片总字节与源文件一致，直接复用避免重复切分
            existing_parts = sorted(part_work_dir.glob(f"{zip_path.name}.part[0-9][0-9][0-9]")) if part_work_dir.exists() else []
            if args.max_part_mb > 0 and existing_parts and sum(p.stat().st_size for p in existing_parts) == zip_path.stat().st_size:
                upload_files = existing_parts
                print(f"[ModelScope] 复用已有 {len(upload_files)} 个本地分片：{zip_path.name}", flush=True)
            else:
                upload_files = split_file_if_needed(zip_path, part_work_dir, max_part_mb=args.max_part_mb)
        remote_prefix = "delivery" if group == "delivery" else "source"
        remote_paths = [f"{remote_prefix}/{f.name}" for f in upload_files]
        plan.append({
            "group": group,
            "filename": zip_path.name,
            "size_bytes": zip_path.stat().st_size,
            "sha256": digest,
            "sharded": len(upload_files) > 1,
            "local_files": [str(f) for f in upload_files],
            "remote_files": remote_paths,
        })

    def _build_manifest(completed_items: list[dict]) -> dict:
        return {
            "schema_version": 1,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "repo_id": args.repo_id,
            "visibility": "public" if args.allow_public else "private",
            "bundles": [
                {k: v for k, v in item.items() if k != "local_files"}
                for item in completed_items
            ],
        }

    manifest = _build_manifest(plan)

    if args.dry_run:
        print(json.dumps({"dry_run": True, "token_configured": bool(_resolve_modelscope_token(args.token)), "manifest": manifest}, ensure_ascii=False, indent=2))
        return 0

    token = _resolve_modelscope_token(args.token)
    if not token:
        raise SystemExit(
            "未检测到魔搭访问令牌！请先从 https://modelscope.cn/my/myaccesstoken 获取 Token，"
            "并写入项目根目录 .env 的 MODELSCOPE_API_TOKEN=... 或终端环境变量。"
        )

    try:
        from modelscope.hub.api import HubApi
        from modelscope.hub.constants import ModelVisibility
    except ImportError as exc:
        raise SystemExit("尚未安装 modelscope 依赖，请先执行：uv sync --extra hub") from exc

    visibility = ModelVisibility.PUBLIC if args.allow_public else ModelVisibility.PRIVATE
    if args.allow_public:
        print("[ModelScope] 警告：你显式指定了 --allow-public！请确认数据不含敏感个体公示信息。", flush=True)

    api = HubApi()
    api.login(token)
    print(f"[ModelScope] 确保私有数据集仓库存在：{args.repo_id} (visibility={manifest['visibility']})...", flush=True)
    api.create_repo(
        repo_id=args.repo_id,
        repo_type="dataset",
        visibility=visibility,
        chinese_name="华中师范大学 Agentic 知识库数据层交付与原件存档",
        exist_ok=True,
        token=token,
    )

    remote_existing = _list_remote_file_sizes(api, args.repo_id, token)
    print(f"[ModelScope] 远端已有 {len(remote_existing)} 个文件（支持断点跳过已完成分片）。", flush=True)

    completed_bundles: list[dict] = []
    manifest_local = args.outputs_dir / MANIFEST_NAME
    for item in plan:
        total_parts = len(item["local_files"])
        for idx, (local_str, remote_path) in enumerate(zip(item["local_files"], item["remote_files"]), 1):
            lp = Path(local_str)
            local_sz = lp.stat().st_size
            if remote_existing.get(remote_path) == local_sz:
                print(f"[ModelScope] [{item['group']} {idx}/{total_parts}] 跳过已上传：{remote_path} ({local_sz / 1048576:.1f} MB)", flush=True)
                continue
            print(f"[ModelScope] [{item['group']} {idx}/{total_parts}] 正在上传 {lp.name} ({local_sz / 1048576:.1f} MB) -> {remote_path} ...", flush=True)
            _upload_file_with_retry(
                api,
                repo_id=args.repo_id,
                local_path=lp,
                remote_path=remote_path,
                commit_message=f"Upload {remote_path}",
                token=token,
                retries=args.retries,
            )
            remote_existing[remote_path] = local_sz

        # 每完成一个包立即刷新远端清单，确保 delivery 先行可用
        completed_bundles.append(item)
        cur_manifest = _build_manifest(completed_bundles)
        manifest_local.write_text(json.dumps(cur_manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")
        print(f"[ModelScope] 包 `{item['group']}` 全部就绪，更新清单 {MANIFEST_NAME}...", flush=True)
        _upload_file_with_retry(
            api,
            repo_id=args.repo_id,
            local_path=manifest_local,
            remote_path=MANIFEST_NAME,
            commit_message=f"Update manifest after {item['group']} upload",
            token=token,
            retries=args.retries,
        )

    print(f"[ModelScope] 全部上传完成！访问地址：https://modelscope.cn/datasets/{args.repo_id}", flush=True)
    return 0


def cmd_download(args: argparse.Namespace) -> int:
    token = _resolve_modelscope_token(args.token)
    if args.scope == "delivery":
        patterns = [MANIFEST_NAME, "delivery/*"]
    elif args.scope == "source":
        patterns = [MANIFEST_NAME, "source/*"]
    else:
        patterns = [MANIFEST_NAME, "delivery/*", "source/*"]

    if args.dry_run:
        print(json.dumps({
            "dry_run": True,
            "repo_id": args.repo_id,
            "scope": args.scope,
            "patterns": patterns,
            "local_dir": str(args.local_dir.resolve()),
            "extract": args.extract,
            "token_configured": bool(token),
        }, ensure_ascii=False, indent=2))
        return 0

    try:
        from modelscope.hub.snapshot_download import dataset_snapshot_download
    except ImportError as exc:
        raise SystemExit("尚未安装 modelscope 依赖，请先执行：uv sync --extra hub") from exc

    args.local_dir.mkdir(parents=True, exist_ok=True)
    print(f"[ModelScope] 正在拉取数据集 {args.repo_id} (scope={args.scope}) 至 {args.local_dir} ...", flush=True)
    downloaded_dir = Path(
        dataset_snapshot_download(
            dataset_id=args.repo_id,
            local_dir=str(args.local_dir),
            allow_file_pattern=patterns,
            token=token or None,
        )
    )

    manifest_path = downloaded_dir / MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else {"bundles": []}

    ready_zips: list[Path] = []
    for bundle in manifest.get("bundles", []):
        grp = bundle.get("group")
        if args.scope != "all" and grp != args.scope:
            continue
        remote_files = [downloaded_dir / rf for rf in bundle.get("remote_files", [])]
        if not all(f.is_file() for f in remote_files):
            continue
        if bundle.get("sharded") and len(remote_files) > 1:
            merged = downloaded_dir / bundle["filename"]
            print(f"[ModelScope] 正在合并 {len(remote_files)} 个分片 -> {merged.name} ...", flush=True)
            reassemble_parts(remote_files, merged)
            target_zip = merged
        else:
            target_zip = remote_files[0]

        expected_sha = bundle.get("sha256", "")
        if expected_sha and not args.skip_verify:
            actual_sha = sha256_file(target_zip)
            if actual_sha != expected_sha:
                raise SystemExit(f"SHA-256 校验失败：{target_zip.name}（期望 {expected_sha[:12]}，实际 {actual_sha[:12]}）")
            print(f"[ModelScope] SHA-256 校验通过：{target_zip.name}", flush=True)
        ready_zips.append(target_zip)

    if args.extract:
        for zp in ready_zips:
            print(f"[ModelScope] 正在解压 {zp.name} 至 {args.extract_root} ...", flush=True)
            cnt = extract_bundle_zip(zp, args.extract_root)
            print(f"[ModelScope] 已解压 {cnt} 个文件。", flush=True)
        fixed = rewrite_latest_pointer_for_local_root(args.extract_root)
        if fixed:
            print(f"[ModelScope] 已自动更新本机指针路径：{fixed}", flush=True)

    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="魔搭社区 ModelScope 私有数据集一键上传与下拉解压工具")
    sub = parser.add_subparsers(dest="command", required=True)

    p_up = sub.add_parser("upload", help="上传压缩包到魔搭私有数据集（自动计算 SHA-256 并写入清单）")
    p_up.add_argument("--repo-id", required=True, help="魔搭数据集 ID，格式：<命名空间>/<数据集名>（例如 muxi/ccnu-kb-data）")
    p_up.add_argument("--scope", choices=["delivery", "source", "all"], default="all", help="上传范围：delivery(341MB) / source(5.79GB) / all(全部)")
    p_up.add_argument("--outputs-dir", type=Path, default=DEFAULT_OUTPUTS_DIR, help="本地压缩包目录（默认 outputs/）")
    p_up.add_argument("--delivery-zip", default=DEFAULT_DELIVERY_ZIP, help="交付包压缩文件名")
    p_up.add_argument("--source-zip", default=DEFAULT_SOURCE_ZIP, help="原件与缓存压缩文件名")
    p_up.add_argument("--max-part-mb", type=int, default=180, help="单分片上限 MiB（默认 180 MiB 规避网关单次 PUT 超时与 5 GB 上限；设 0 表示整包直传）")
    p_up.add_argument("--retries", type=int, default=4, help="单片上传失败后的最大重试次数（默认 4）")
    p_up.add_argument("--allow-public", action="store_true", help="显式设为公开仓库（默认严格 PRIVATE 私有）")
    p_up.add_argument("--token", default="", help="可选临时令牌（默认自动读取环境变量 / .env 中的 MODELSCOPE_API_TOKEN）")
    p_up.add_argument("--dry-run", action="store_true", help="仅预演上传计划与 SHA-256，不发起网络请求")

    p_dn = sub.add_parser("download", help="从魔搭数据集国内满速拉取压缩包，并可选自动校验与解压到 data/")
    p_dn.add_argument("--repo-id", required=True, help="魔搭数据集 ID，例如 <命名空间>/ccnu-kb-data")
    p_dn.add_argument("--scope", choices=["delivery", "source", "all"], default="delivery", help="拉取范围：下游检索默认只拉 delivery(341MB)")
    p_dn.add_argument("--local-dir", type=Path, default=DEFAULT_OUTPUTS_DIR / "modelscope_download", help="压缩包下载暂存目录")
    p_dn.add_argument("--extract", action="store_true", help="校验 SHA-256 后直接解压到仓库根目录 data/ 并修正 LATEST.json 本机路径")
    p_dn.add_argument("--extract-root", type=Path, default=REPO_ROOT, help="解压根目录（默认当前仓库根目录）")
    p_dn.add_argument("--skip-verify", action="store_true", help="跳过 SHA-256 校验（不推荐）")
    p_dn.add_argument("--token", default="", help="可选临时令牌（默认自动读取环境变量 / .env 中的 MODELSCOPE_API_TOKEN）")
    p_dn.add_argument("--dry-run", action="store_true", help="仅预演拉取计划，不发起网络请求")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.command == "upload":
        return cmd_upload(args)
    if args.command == "download":
        return cmd_download(args)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
