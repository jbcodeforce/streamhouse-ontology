"""ClaudeAssistant runs `claude -p` once per attempt; arms differ only in what Claude is allowed to see and do."""
import json
import os
from pathlib import Path

import pytest

from query_assistant.claude_assistant import ClaudeAssistant, ClaudeError, parse_stream
from query_assistant.query_assistant import BASE_INSTRUCTIONS
from query_assistant.snapshot import InfraError, SnapshotError
from streamhouse_ontology.enrichment.llm import LLMError
from tests.fakes import FakeExecute

QUESTION = "How many transactions are there in total?"
SQL = "SELECT COUNT(*) FROM dim_transactions"


def stream(text="```sql\nSELECT COUNT(*) FROM dim_transactions\n```", *, tools=(), session="sess-1", cost=0.02, error=False):
    """What `claude -p --output-format stream-json --verbose` prints: noise lines, init, tool uses, result."""
    events = [{"type": "system", "subtype": "init", "session_id": session}]
    for name in tools:
        events.append({"type": "assistant", "message": {"content": [{"type": "tool_use", "name": name, "input": {}}]}})
    events.append({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}})
    events.append({"type": "result", "subtype": "success", "is_error": error, "result": text, "session_id": session,
                   "total_cost_usd": cost, "num_turns": 1})
    return "Warning: something on stderr-like noise\n" + "\n".join(json.dumps(e) for e in events) + "\notel helper failed\n"


class FakeClaude:
    """Stands in for the subprocess: records each call, answers from a script of stdout texts (or exceptions)."""

    def __init__(self, *outputs):
        self.outputs, self.calls = list(outputs), []

    def __call__(self, args, cwd, env, timeout):
        self.calls.append({"args": list(args), "cwd": Path(cwd), "env": dict(env), "timeout": timeout,
                           "skill_present": (Path(cwd) / ".claude/skills/flink-sql-with-ontology/SKILL.md").is_file()})
        output = self.outputs.pop(0)
        if isinstance(output, Exception):
            raise output
        return output


def assistant(arm, claude, execute=None, **kwargs):
    return ClaudeAssistant(arm, execute or FakeExecute(), runner=claude, **kwargs)


def flag(call, name):
    args = call["args"]
    return args[args.index(name) + 1]


# --- parse_stream ----------------------------------------------------------------------------------

def test_parse_stream_reads_text_session_cost_and_ignores_non_json_lines():
    reply = parse_stream(stream("hello", session="abc", cost=0.5))
    assert (reply.text, reply.session_id, reply.cost_usd, reply.tool_calls, reply.skill_used) == ("hello", "abc", 0.5, 0, False)


def test_parse_stream_counts_tool_calls_and_notices_the_skill():
    reply = parse_stream(stream(tools=("Skill", "Bash", "Bash")))
    assert reply.tool_calls == 3 and reply.skill_used


def test_parse_stream_raises_on_an_error_result_or_no_result():
    with pytest.raises(ClaudeError, match="boom"):
        parse_stream(stream("boom", error=True))
    with pytest.raises(ClaudeError, match="no result"):
        parse_stream('{"type": "system", "subtype": "init"}\n')


# --- arms ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("arm", ["none", "ddl"])
def test_arms_without_the_ontology_get_no_tools_no_skills_and_no_user_settings(arm):
    claude = FakeClaude(stream())
    assistant(arm, claude, schema_ddl="CREATE TABLE t (a INT)").ask(QUESTION)
    call = claude.calls[0]
    assert flag(call, "--tools") == "" and "--disable-slash-commands" in call["args"]
    assert flag(call, "--setting-sources") == "project" and "--allowedTools" not in call["args"]
    assert not call["skill_present"] and not (call["cwd"] / ".claude").exists()


def test_the_ontology_arm_gets_the_skill_bash_limited_to_the_tools_and_the_database_url():
    claude = FakeClaude(stream(tools=("Skill", "Bash")))
    assistant("ontology", claude, ontology_db_url="postgresql://u@localhost/ontology").ask(QUESTION)
    call = claude.calls[0]
    assert call["skill_present"]
    assert flag(call, "--tools") == "Bash,Skill" and "--disable-slash-commands" not in call["args"]
    allowed = call["args"][call["args"].index("--allowedTools") + 1:call["args"].index("--allowedTools") + 3]
    assert allowed == ["Bash(streamhouse-tools:*)", "Skill"]
    assert call["env"]["ONTOLOGY_DB_URL"] == "postgresql://u@localhost/ontology"
    assert str(Path(os.sys.executable).parent) in call["env"]["PATH"]  # streamhouse-tools is found


def test_the_instructions_are_the_same_in_every_arm_and_only_ddl_adds_the_schema():
    prompts = {}
    for arm in ("none", "ddl", "ontology"):
        claude = FakeClaude(stream())
        assistant(arm, claude, schema_ddl="CREATE TABLE only_in_ddl (a INT)").ask(QUESTION)
        prompts[arm] = flag(claude.calls[0], "--append-system-prompt")
    assert all(BASE_INSTRUCTIONS in text for text in prompts.values())
    assert "only_in_ddl" in prompts["ddl"] and "only_in_ddl" not in prompts["none"] and "only_in_ddl" not in prompts["ontology"]


def test_the_question_is_the_prompt_and_the_model_is_passed():
    claude = FakeClaude(stream())
    assistant("none", claude, model="opus").ask(QUESTION)
    call = claude.calls[0]
    assert QUESTION in call["args"] and flag(call, "--model") == "opus" and "-p" in call["args"]


def test_the_subprocess_gets_no_cluster_credentials(monkeypatch):
    for name in ("FLINK_API_SECRET", "FLINK_API_KEY", "CONFLUENT_CLOUD_API_SECRET", "SCHEMA_REGISTRY_API_SECRET"):
        monkeypatch.setenv(name, "s3cr3t-value")
    claude = FakeClaude(stream())
    assistant("ontology", claude).ask(QUESTION)
    assert "s3cr3t-value" not in "".join(claude.calls[0]["env"].values())
    assert "HOME" in claude.calls[0]["env"]  # needed for Claude's own login


def test_embedding_settings_reach_the_ontology_arm_only(monkeypatch):
    """`streamhouse-tools search` embeds the query through the served model, so only the arm that runs it needs the settings."""
    for name, value in (("EMBEDDING_URL", "http://localhost:7999/v1"), ("EMBEDDING_MODEL", "bge")):
        monkeypatch.setenv(name, value)
    envs = {}
    for arm in ("none", "ddl", "ontology"):
        claude = FakeClaude(stream())
        assistant(arm, claude).ask(QUESTION)
        envs[arm] = claude.calls[0]["env"]
    assert envs["ontology"]["EMBEDDING_URL"] == "http://localhost:7999/v1" and envs["ontology"]["EMBEDDING_MODEL"] == "bge"
    assert not any(name.startswith("EMBEDDING_") for name in envs["none"] | envs["ddl"])


def test_unknown_arm_is_rejected():
    with pytest.raises(ValueError, match="arm"):
        assistant("magic", FakeClaude())


# --- the loop --------------------------------------------------------------------------------------

def test_a_working_answer_is_one_call():
    claude, execute = FakeClaude(stream()), FakeExecute()
    result = assistant("none", claude, execute).ask(QUESTION)
    assert result.sql == SQL and len(claude.calls) == 1 and execute.sent == [SQL]


def test_a_failing_query_resumes_the_same_session_with_the_error():
    claude = FakeClaude(stream("```sql\nSELECT nope\n```", session="s-9"), stream(session="s-9"))
    result = assistant("none", claude, FakeExecute(SnapshotError("Column 'nope' not found"))).ask(QUESTION)
    assert result.sql == SQL and len(result.attempts) == 2
    second = claude.calls[1]
    assert flag(second, "--resume") == "s-9" and any("Column 'nope' not found" in a for a in second["args"])


def test_each_new_question_starts_a_new_session():
    claude = FakeClaude(stream(session="a"), stream(session="b"))
    a = assistant("none", claude)
    a.ask(QUESTION)
    a.ask("Another question?")
    assert "--resume" not in claude.calls[1]["args"]


def test_a_cli_failure_is_an_llm_error_not_a_wrong_answer():
    with pytest.raises(LLMError):
        assistant("none", FakeClaude(ClaudeError("claude exited with status 1"))).ask(QUESTION)
    with pytest.raises(LLMError):
        assistant("none", FakeClaude(TimeoutError("timed out"))).ask(QUESTION)


def test_an_infrastructure_error_from_execute_propagates():
    with pytest.raises(InfraError):
        assistant("none", FakeClaude(stream()), FakeExecute(InfraError("ConnectError"))).ask(QUESTION)


def test_usage_is_summarised_for_the_report():
    claude = FakeClaude(stream(tools=("Skill", "Bash"), cost=0.1), stream(tools=("Bash",), cost=0.2))
    a = assistant("ontology", claude)
    a.ask("one?")
    a.ask("two?")
    assert a.usage() == {"calls": 2, "tool_calls": 3, "skill_used": 1, "cost_usd": pytest.approx(0.3)}
