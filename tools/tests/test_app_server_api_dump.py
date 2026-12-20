#!/usr/bin/env python3
"""Unit tests for tools/app-server-api/api_dump.py experimental entry point checks."""

from __future__ import annotations

import importlib.util
import tempfile
import unittest
from pathlib import Path

TOOLS = Path(__file__).resolve().parents[1]
API_DUMP_PATH = TOOLS / "app-server-api" / "api_dump.py"


def load_api_dump():
    spec = importlib.util.spec_from_file_location("app_server_api_dump", API_DUMP_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


api_dump = load_api_dump()


class AppServerApiDumpTest(unittest.TestCase):
    def test_repo_core_and_cross_module_entry_points_carry_experimental_annotation(self):
        self.assertEqual([], api_dump.experimental_entry_point_problems())

    def test_accepts_comments_and_multiline_annotations_before_declaration(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "Core.kt").write_text(
                "\n".join([
                    "package cc.noharry.agent.appserver.core",
                    "@ExperimentalAppServerApi",
                    "// comment between annotation and declaration",
                    "class AppServer",
                    "@Suppress(",
                    '    "UNUSED",',
                    ")",
                    "@cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi",
                    "/* block comment */",
                    "data class AppServerConfig(val name: String)",
                ]) + "\n",
                encoding="utf-8",
            )
            (root / "Plugin.kt").write_text(
                "\n".join([
                    "package cc.noharry.agent.appserver.plugin",
                    "@OptIn(ExperimentalAtomicApi::class)",
                    "@ExperimentalAppServerApi",
                    "interface AppServerPlugin",
                ]) + "\n",
                encoding="utf-8",
            )
            (root / "Discovery.kt").write_text(
                "\n".join([
                    "package cc.noharry.agent.appserver",
                    "@ExperimentalAppServerApi object PluginDiscovery",
                ]) + "\n",
                encoding="utf-8",
            )
            self.assertEqual([], api_dump.experimental_entry_point_problems(root))

    def test_rejects_string_mentions_opt_in_and_stale_annotation_leakage(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "Core.kt").write_text(
                "\n".join([
                    "package cc.noharry.agent.appserver.core",
                    '@Deprecated("Use @ExperimentalAppServerApi")',
                    "class AppServer",
                    "@OptIn(ExperimentalAppServerApi::class)",
                    "data class AppServerConfig(val name: String)",
                ]) + "\n",
                encoding="utf-8",
            )
            (root / "Plugin.kt").write_text(
                "\n".join([
                    "package cc.noharry.agent.appserver.plugin",
                    "@ExperimentalAppServerApi",
                    "interface AppServerPlugin",
                ]) + "\n",
                encoding="utf-8",
            )
            problems = api_dump.experimental_entry_point_problems(root)
            self.assertEqual(3, len(problems))
            self.assertTrue(any("AppServer (custom) must carry @ExperimentalAppServerApi" in p for p in problems))
            self.assertTrue(any("AppServerConfig (custom) must carry @ExperimentalAppServerApi" in p for p in problems))
            self.assertTrue(any("Missing required app-server entry point: cc.noharry.agent.appserver.PluginDiscovery" in p for p in problems))

    def test_cross_module_plugin_missing_experimental_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "AndroidUsePlugin.kt"
            src.write_text(
                "package cc.noharry.agent.androiduse.appserver\nobject AndroidUsePlugin\n",
                encoding="utf-8",
            )
            problems = api_dump.experimental_entry_point_problems(
                Path(tmp),
                required=("cc.noharry.agent.androiduse.appserver.AndroidUsePlugin",),
                check_cross_module=False,
            )
            self.assertEqual(
                ["cc.noharry.agent.androiduse.appserver.AndroidUsePlugin (custom) must carry @ExperimentalAppServerApi"],
                problems,
            )

    def test_closing_annotation_line_consumes_markers_even_on_internal_declarations(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "Client.kt").write_text(
                "package cc.noharry.agent.appserver.protocol.client\n"
                "@ExperimentalAppServerApi\n"
                "@Deprecated(\n"
                '    "old )", ReplaceWith("New()") /* ) */\n'
                ") internal class Helper\n"
                "class ServerClient\n"
                "@InternalAppServerApi @Suppress(\n"
                '    "unused"\n'
                ") @ExperimentalAppServerApi class Marked(val id: String)\n"
                "class Unmarked\n",
                encoding="utf-8",
            )
            pkg = "cc.noharry.agent.appserver.protocol.client"
            problems = api_dump.experimental_entry_point_problems(
                root, required=(f"{pkg}.ServerClient", f"{pkg}.Marked"),
            )
            self.assertEqual([f"{pkg}.ServerClient (custom) must carry @ExperimentalAppServerApi"], problems)
            self.assertEqual([
                f"{pkg}.Marked | test | custom | class Marked(val id: String)",
                f"{pkg}.ServerClient | host | custom | class ServerClient",
                f"{pkg}.Unmarked | host | custom | class Unmarked",
            ], api_dump.entries(root))

    def test_preserves_annotations_across_modifier_only_lines(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "SplitMods.kt").write_text(
                "package cc.noharry.agent.appserver.server\n"
                "@InternalAppServerApi public\n"
                "fun demo(): Unit = Unit\n"
                "@ExperimentalAppServerApi public\n"
                "object AppServer\n"
                "@InternalAppServerApi internal\n"
                "fun hidden(): Unit = Unit\n",
                encoding="utf-8",
            )
            pkg = "cc.noharry.agent.appserver.server"
            self.assertEqual([], api_dump.experimental_entry_point_problems(
                root, required=(f"{pkg}.AppServer",), check_cross_module=False,
            ))
            rows = api_dump.entries(root)
            self.assertIn(f"{pkg}.demo | test | custom | public fun demo(): Unit", rows)
            self.assertFalse(any("hidden" in r for r in rows))

    def test_indented_internal_identifier_does_not_hide_next_public_function(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "ExprBody.kt").write_text(
                "package cc.noharry.agent.appserver.server\n"
                "fun first(internal: Int): Int =\n"
                "    internal\n"
                "fun second(): Unit = Unit\n",
                encoding="utf-8",
            )
            pkg = "cc.noharry.agent.appserver.server"
            rows = api_dump.entries(root)
            self.assertIn(f"{pkg}.second | host | custom | fun second(): Unit", rows)


if __name__ == "__main__":
    unittest.main()
