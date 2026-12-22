import pytest
from pydantic import BaseModel

from streamhouse_ontology.enrichment.llm import (
    AgnoLLM,
    LLMConfig,
    LLMConfigError,
    LLMError,
    LLMOutputError,
    config_from_env,
    make_llm,
)


class Answer(BaseModel):
    items: list[str] = []
    score: float = 0.0


# --- config -------------------------------------------------------------------------------

def test_config_from_env_reads_url_model_and_key():
    env = {"LLM_URL": "http://llm:7999/v1", "LLM_MODEL": "m", "LLM_API_KEY": "secret"}
    assert config_from_env(env) == LLMConfig(url="http://llm:7999/v1", model="m", api_key="secret")


def test_the_api_key_falls_back_to_openai_api_key_and_then_to_a_placeholder():
    assert config_from_env({"LLM_URL": "u", "LLM_MODEL": "m", "OPENAI_API_KEY": "k"}).api_key == "k"
    assert config_from_env({"LLM_URL": "u", "LLM_MODEL": "m"}).api_key == "not-needed"


@pytest.mark.parametrize("env,missing", [({"LLM_MODEL": "m"}, "LLM_URL"), ({"LLM_URL": "u"}, "LLM_MODEL"), ({}, "LLM_URL")])
def test_missing_url_or_model_is_a_config_error_naming_the_variable(env, missing):
    with pytest.raises(LLMConfigError, match=missing):
        config_from_env(env)


def test_overrides_win_over_the_environment():
    config = config_from_env({"LLM_URL": "u", "LLM_MODEL": "m"}, url="http://other", model="other-model")
    assert (config.url, config.model) == ("http://other", "other-model")


def test_make_llm_points_agno_at_the_openai_compatible_endpoint():
    llm = make_llm(LLMConfig(url="http://llm:7999/v1", model="Ornith", api_key="k"))
    assert isinstance(llm, AgnoLLM)
    assert (llm.model.id, llm.model.base_url, llm.model.api_key) == ("Ornith", "http://llm:7999/v1", "k")


def test_the_api_key_never_appears_in_the_config_repr():
    assert "secret" not in repr(LLMConfig(url="u", model="m", api_key="secret"))


# --- AgnoLLM.ask --------------------------------------------------------------------------

@pytest.fixture
def agent(mocker):
    """Patch the Agno Agent; `agent.run.return_value.content` is what the 'model' answers."""
    cls = mocker.patch("streamhouse_ontology.enrichment.llm.Agent")
    cls.instance = cls.return_value
    return cls


def answer(agent, content):
    agent.instance.run.return_value.content = content


def test_ask_returns_the_parsed_object_when_agno_already_parsed_it(agent):
    answer(agent, Answer(items=["a"], score=0.5))
    assert AgnoLLM(model="m").ask("prompt", Answer) == Answer(items=["a"], score=0.5)


def test_ask_configures_a_json_mode_agent_without_telemetry(agent):
    answer(agent, Answer())
    AgnoLLM(model="the-model").ask("the prompt", Answer)
    kwargs = agent.call_args.kwargs
    assert kwargs["model"] == "the-model" and kwargs["output_schema"] is Answer
    assert kwargs["use_json_mode"] is True and kwargs["telemetry"] is False
    agent.instance.run.assert_called_once_with("the prompt")


@pytest.mark.parametrize(
    "content",
    [
        {"items": ["a", "b"], "score": 0.9},
        '{"items": ["a", "b"], "score": 0.9}',
        '```json\n{"items": ["a", "b"], "score": 0.9}\n```',
        '<think>let me think {not json}</think>\n{"items": ["a", "b"], "score": 0.9}',
        'Sure! Here is the answer:\n{"items": ["a", "b"], "score": 0.9}\nHope that helps.',
    ],
)
def test_ask_accepts_dicts_json_text_fences_reasoning_and_chatter(agent, content):
    answer(agent, content)
    assert AgnoLLM(model="m").ask("p", Answer) == Answer(items=["a", "b"], score=0.9)


@pytest.mark.parametrize("content", ["no json here", "{broken", '{"items": "not a list"}', '["a list"]', None, 42])
def test_unusable_answers_raise_llm_output_error(agent, content):
    answer(agent, content)
    with pytest.raises(LLMOutputError):
        AgnoLLM(model="m").ask("p", Answer)


def test_transport_failures_raise_llm_error(agent):
    agent.instance.run.side_effect = ConnectionError("endpoint down")
    with pytest.raises(LLMError, match="endpoint down"):
        AgnoLLM(model="m").ask("p", Answer)


def test_an_output_error_is_an_llm_error():
    assert issubclass(LLMOutputError, LLMError) and issubclass(LLMConfigError, LLMError)


# --- failed runs, timeouts and reasoning ---------------------------------------------------

def test_a_run_agno_reports_as_failed_is_an_llm_error_not_an_unparseable_answer(agent):
    from agno.run.base import RunStatus

    agent.instance.run.return_value.status = RunStatus.error
    answer(agent, "Request timed out.")
    with pytest.raises(LLMError, match="Request timed out") as exc:
        AgnoLLM(model="m").ask("p", Answer)
    assert not isinstance(exc.value, LLMOutputError)


def test_timeout_and_thinking_come_from_the_environment():
    base = {"LLM_URL": "u", "LLM_MODEL": "m"}
    assert config_from_env(base).timeout == 300 and config_from_env(base).disable_thinking is False
    config = config_from_env({**base, "LLM_TIMEOUT": "45.5", "LLM_DISABLE_THINKING": "yes"})
    assert (config.timeout, config.disable_thinking) == (45.5, True)
    assert config_from_env({**base, "LLM_DISABLE_THINKING": "0"}).disable_thinking is False


@pytest.mark.parametrize("value", ["soon", "-3", "0"])
def test_an_unusable_timeout_is_a_config_error(value):
    with pytest.raises(LLMConfigError, match="LLM_TIMEOUT"):
        config_from_env({"LLM_URL": "u", "LLM_MODEL": "m", "LLM_TIMEOUT": value})


def test_make_llm_sets_the_timeout_and_only_disables_thinking_when_asked():
    plain = make_llm(LLMConfig(url="http://x/v1", model="m", timeout=77)).model
    assert plain.timeout == 77 and not plain.extra_body

    quiet = make_llm(LLMConfig(url="http://x/v1", model="m", disable_thinking=True)).model
    assert quiet.extra_body == {"chat_template_kwargs": {"enable_thinking": False}}


def test_every_request_is_capped_in_length_so_a_runaway_generation_cannot_block_the_server():
    base = {"LLM_URL": "u", "LLM_MODEL": "m"}
    assert config_from_env(base).max_tokens == 8192
    assert config_from_env({**base, "LLM_MAX_TOKENS": "1024"}).max_tokens == 1024
    assert make_llm(LLMConfig(url="http://x/v1", model="m", max_tokens=1234)).model.max_tokens == 1234


@pytest.mark.parametrize("value", ["lots", "0", "-5"])
def test_an_unusable_token_limit_is_a_config_error(value):
    with pytest.raises(LLMConfigError, match="LLM_MAX_TOKENS"):
        config_from_env({"LLM_URL": "u", "LLM_MODEL": "m", "LLM_MAX_TOKENS": value})


# --- tolerance for sloppy small models ----------------------------------------------------

def test_stray_non_objects_in_a_list_of_proposals_are_dropped_instead_of_failing_the_whole_answer():
    from streamhouse_ontology.enrichment.models import JoinProposals, MetricProposals, SynonymProposals

    metrics = MetricProposals.model_validate(
        {"metrics": ["order_items_total_quantity", {"name": "a", "definition": "COUNT(*)"}, "again", 7]})
    assert [m.name for m in metrics.metrics] == ["a"]

    joins = JoinProposals.model_validate({"joins": ["noise", {"source_table": "a", "target_table": "b",
                                                              "keys": ["x", {"source_column": "i", "target_column": "j"}]}]})
    assert [(j.source_table, [k.source_column for k in j.keys]) for j in joins.joins] == [("a", ["i"])]

    columns = SynonymProposals.model_validate({"columns": ["amount", {"name": "amount", "synonyms": ["total"]}]})
    assert [c.name for c in columns.columns] == ["amount"]


def test_text_answers_with_stray_strings_in_the_list_are_still_usable():
    from streamhouse_ontology.enrichment.llm import _parse_text
    from streamhouse_ontology.enrichment.models import MetricProposals

    text = '{"metrics": ["name_one", {"name": "n", "definition": "SUM(x)"}, "name_two"]}'
    assert [m.definition for m in _parse_text(text, MetricProposals).metrics] == ["SUM(x)"]
