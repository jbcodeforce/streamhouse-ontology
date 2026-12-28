"""The same assistant, with Claude Code (`claude -p`) as the model and the skill as the ontology.

Arms keep their names so reports line up with the Agno runs: `none` and `ddl` give Claude no tools and no skills;
`ontology` gives it the flink-sql-with-ontology skill and a Bash limited to the `streamhouse-tools` command. The
retry loop, scoring and report are the ones of QueryAssistant: only the model call differs. Claude runs in an
empty temporary directory, with user-level settings left out, and sees none of the cluster credentials.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

from agno.run.base import RunStatus

from query_assistant.ontology_db import DEFAULT_URL
from query_assistant.query_assistant import ARMS, BASE_INSTRUCTIONS, DDL_CONTEXT, Arm, AssistantResult, QueryAssistant
from streamhouse_ontology.enrichment.llm import LLMError

SKILL_NAME = "flink-sql-with-ontology"
SKILL_DIR = Path(__file__).resolve().parents[4] / "skills" / SKILL_NAME  # skills/ at the repository root
TOOLS_COMMAND = "streamhouse-tools"
# Variables Claude needs to log in and reach the API; nothing else of the caller's environment is passed on.
_PASSED_ENV = ("HOME", "USER", "LANG", "LC_ALL", "TMPDIR", "SHELL", "TERM", "HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY",
               "SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS")


class ClaudeError(LLMError):
    """The claude command failed or printed no answer (the model side is down, not the SQL wrong)."""


@dataclass
class ClaudeReply:
    text: str
    session_id: str | None
    tool_calls: int
    skill_used: bool
    cost_usd: float


def parse_stream(stdout: str) -> ClaudeReply:
    """The answer of one `claude -p --output-format stream-json --verbose` run; lines that are not JSON (warnings
    the command prints) are skipped. Raises ClaudeError when the run ended in an error or printed no result."""
    tool_calls, skill_used, result = 0, False, None
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        if event.get("type") == "assistant":
            for block in event.get("message", {}).get("content", []):
                if isinstance(block, dict) and block.get("type") == "tool_use":
                    tool_calls += 1
                    skill_used = skill_used or block.get("name") == "Skill"
        elif event.get("type") == "result":
            result = event
    if result is None:
        raise ClaudeError("claude printed no result")
    if result.get("is_error"):
        raise ClaudeError(f"claude reported an error: {str(result.get('result'))[:300]}")
    return ClaudeReply(text=str(result.get("result") or ""), session_id=result.get("session_id"), tool_calls=tool_calls,
                       skill_used=skill_used, cost_usd=float(result.get("total_cost_usd") or 0.0))


def run_claude_cli(args: list[str], cwd: Path, env: dict[str, str], timeout: float) -> str:
    """Run the command and return its stdout; a missing binary, a timeout or a non-zero exit without output is a ClaudeError."""
    try:
        done = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)
    except FileNotFoundError as exc:
        raise ClaudeError(f"cannot run {args[0]}: {exc}") from exc
    except subprocess.TimeoutExpired as exc:
        raise ClaudeError(f"claude timed out after {timeout:.0f} s") from exc
    if done.returncode != 0 and '"type": "result"' not in done.stdout and '"type":"result"' not in done.stdout:
        raise ClaudeError(f"claude exited with status {done.returncode}: {done.stderr.strip()[:300]}")
    return done.stdout


class _ClaudeAgent:
    """What QueryAssistant calls as its agent: one `claude -p` per prompt, resuming the session after the first."""

    def __init__(self, arm: Arm, instructions: str, model: str, ontology_db_url: str, runner, claude_bin: str, timeout: float):
        self.arm, self.instructions, self.model = arm, instructions, model
        self.runner, self.claude_bin, self.timeout = runner, claude_bin, timeout
        self.session_id: str | None = None
        self.replies: list[ClaudeReply] = []
        self.cwd = Path(tempfile.mkdtemp(prefix=f"claude-{arm}-"))
        self.env = {name: os.environ[name] for name in _PASSED_ENV if name in os.environ}
        self.env["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{os.environ.get('PATH', '')}"
        self.env.update({k: v for k, v in os.environ.items() if k.startswith(("ANTHROPIC_", "CLAUDE_"))})
        if arm == "ontology":
            self.env["ONTOLOGY_DB_URL"] = ontology_db_url
            self.env.update({k: v for k, v in os.environ.items() if k.startswith("EMBEDDING_")})  # for `search`
            shutil.copytree(SKILL_DIR, self.cwd / ".claude" / "skills" / SKILL_NAME)

    def _args(self, prompt: str) -> list[str]:
        args = [self.claude_bin, "-p", prompt, "--output-format", "stream-json", "--verbose", "--model", self.model,
                "--setting-sources", "project", "--append-system-prompt", self.instructions]
        if self.arm == "ontology":
            args += ["--tools", "Bash,Skill", "--allowedTools", f"Bash({TOOLS_COMMAND}:*)", "Skill"]
        else:
            args += ["--tools", "", "--disable-slash-commands"]
        if self.session_id:
            args += ["--resume", self.session_id]
        return args

    def run(self, prompt: str):
        """Ask Claude; the reply is shaped like an Agno run result."""
        reply = parse_stream(self.runner(self._args(prompt), self.cwd, self.env, self.timeout))
        self.session_id = reply.session_id or self.session_id
        self.replies.append(reply)
        return SimpleNamespace(content=reply.text, status=RunStatus.completed)


class ClaudeAssistant(QueryAssistant):
    """QueryAssistant with Claude Code as the model; `usage()` tells how much Claude did."""

    def __init__(self, arm: Arm, execute: Callable[[str], None], model: str = "sonnet", schema_ddl: str = "",
                 ontology_db_url: str = DEFAULT_URL, max_retries: int = 2, claude_bin: str = "claude",
                 timeout: float = 900, runner=run_claude_cli):
        if arm not in ARMS:
            raise ValueError(f"unknown arm {arm!r}; expected one of {ARMS}")
        self.arm, self.execute, self.max_retries = arm, execute, max_retries
        instructions = f"{BASE_INSTRUCTIONS}\n\n{DDL_CONTEXT.format(ddl=schema_ddl)}" if arm == "ddl" else BASE_INSTRUCTIONS
        self.agent = _ClaudeAgent(arm, instructions, model, ontology_db_url, runner, claude_bin, timeout)

    def ask(self, question: str) -> AssistantResult:
        """A new question is a new Claude session; retries within it resume the session."""
        self.agent.session_id = None
        return super().ask(question)

    def usage(self) -> dict:
        """Claude calls, tool calls, calls in which the skill was used, and the cost, since the assistant was built."""
        replies = self.agent.replies
        return {"calls": len(replies), "tool_calls": sum(r.tool_calls for r in replies),
                "skill_used": sum(r.skill_used for r in replies), "cost_usd": sum(r.cost_usd for r in replies)}
