"""验证魔搭数据集打包分片合并、SHA-256 校验、安全解压与本机 LATEST.json 路径修正逻辑。"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))

import ccnu_kb_modelscope as ms_cli


class ModelScopeBundleToolTests(unittest.TestCase):
    def test_split_reassemble_sha256_and_safe_extract_with_latest_rewrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src_zip = root / "sample.zip"
            latest_payload = {
                "run_id": "kb-20261126-v2-ocr",
                "delivery_dir": r"C:\OtherMachine\data\ccnu_kb\releases\kb-20261126-v2-ocr\05_delivery",
                "release_dir": r"C:\OtherMachine\data\ccnu_kb\releases\kb-20261126-v2-ocr",
                "verified_ok": True,
            }
            with zipfile.ZipFile(src_zip, "w", compression=zipfile.ZIP_STORED) as zf:
                zf.writestr("data/ccnu_kb/LATEST.json", json.dumps(latest_payload, ensure_ascii=False))
                zf.writestr("data/ccnu_kb/releases/kb-20261126-v2-ocr/05_delivery/payload.bin", os.urandom(1500 * 1024))

            orig_sha = ms_cli.sha256_file(src_zip)
            parts = ms_cli.split_file_if_needed(src_zip, root / "parts", max_part_mb=1)
            self.assertEqual(2, len(parts))

            merged = ms_cli.reassemble_parts(parts, root / "merged.zip")
            self.assertEqual(orig_sha, ms_cli.sha256_file(merged))

            extract_root = root / "teammate_repo"
            cnt = ms_cli.extract_bundle_zip(merged, extract_root)
            self.assertEqual(2, cnt)

            fixed = ms_cli.rewrite_latest_pointer_for_local_root(extract_root)
            self.assertIsNotNone(fixed)
            updated = json.loads(fixed.read_text(encoding="utf-8"))
            self.assertEqual(
                str((extract_root / "data/ccnu_kb/releases/kb-20261126-v2-ocr/05_delivery").resolve()),
                updated["delivery_dir"],
            )

    def test_token_resolution_and_dry_run_modes(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            fake_zip = out_dir / ms_cli.DEFAULT_DELIVERY_ZIP
            fake_zip.write_bytes(b"zip-bytes-placeholder")

            with mock.patch.dict(os.environ, {"MODELSCOPE_API_TOKEN": "ms-fake-token-123"}, clear=True):
                rc_up = ms_cli.main([
                    "upload",
                    "--repo-id", "muxi/ccnu-kb-data",
                    "--scope", "delivery",
                    "--outputs-dir", str(out_dir),
                    "--dry-run",
                ])
                self.assertEqual(0, rc_up)

                rc_dn = ms_cli.main([
                    "download",
                    "--repo-id", "muxi/ccnu-kb-data",
                    "--scope", "delivery",
                    "--local-dir", str(out_dir / "dl"),
                    "--extract",
                    "--dry-run",
                ])
                self.assertEqual(0, rc_dn)


if __name__ == "__main__":
    unittest.main()
