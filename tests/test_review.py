import pytest

from streamhouse_ontology.enrichment.models import Suggestion
from streamhouse_ontology.enrichment.review import InteractiveReviewer
from tests.fakes import build_ontology


class Script:
    """Scripted answers for the reviewer's prompts; records the prompts and everything it prints."""

    def __init__(self, *answers):
        self.answers, self.prompts, self.lines = list(answers), [], []

    def input(self, prompt):
        self.prompts.append(prompt)
        if not self.answers:
            raise EOFError
        answer = self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer

    def output(self, text=""):
        self.lines.append(text)

    @property
    def text(self):
        return "\n".join(self.lines)


def reviewer(script, ontology="default"):
    ontology = build_ontology() if ontology == "default" else ontology
    return InteractiveReviewer(ontology=ontology, input_fn=script.input, output=script.output)


JOIN = Suggestion("join", "islands", "flink:islands",
                  {"target": "customers", "target_id": "flink:customers", "keys": [["x", "customer_id"]]},
                  "islands look like customers", 0.8)
SYNONYM = Suggestion("synonym", "amount", "flink:orders.amount",
                     {"table": "orders", "description": "Order total", "original_description": "", "synonyms": ["price"]},
                     "money", 0.7)
METRIC = Suggestion("metric", "orders", "flink:orders",
                    {"name": "total_revenue", "description": "Revenue", "definition": "SUM(amount)",
                     "dimensions": ["customer_id"]}, "amounts add up", 0.9)


def review(script, *suggestions, ontology="default"):
    groups = {"joins": [s for s in suggestions if s.type == "join"],
              "synonyms": [s for s in suggestions if s.type == "synonym"],
              "metrics": [s for s in suggestions if s.type == "metric"]}
    return reviewer(script, ontology).review_suggestions(groups)


# --- the basic loop -----------------------------------------------------------------------

def test_yes_and_no_decide_each_suggestion_in_order(mocker):
    mocker.patch("builtins.input", side_effect=["y", "n"])  # the plan's example: the real input() is used by default
    approved = InteractiveReviewer().review_suggestions({"joins": [JOIN], "synonyms": [SYNONYM]})
    assert approved == [JOIN]
    assert approved[0].type == "join"


def test_skip_rest_stops_the_review_and_keeps_what_was_approved():
    script = Script("y", "s")
    assert review(script, JOIN, SYNONYM, METRIC) == [JOIN]
    assert len(script.prompts) == 2 and "total_revenue" not in script.text


def test_all_rest_approves_this_suggestion_and_every_one_after_it_without_asking_again():
    script = Script("n", "a")
    assert review(script, JOIN, SYNONYM, METRIC) == [SYNONYM, METRIC]
    assert len(script.prompts) == 2


def test_answers_are_forgiving_and_anything_else_is_asked_again():
    script = Script("maybe", "", " Y ")
    assert review(script, JOIN) == [JOIN]
    assert len(script.prompts) == 3 and "y, n, e, a or s" in script.text


def test_the_review_follows_the_category_order_it_was_given():
    approved = reviewer(Script("y", "y", "y")).review_suggestions({"metrics": [METRIC], "joins": [JOIN], "synonyms": [SYNONYM]})
    assert approved == [METRIC, JOIN, SYNONYM]


@pytest.mark.parametrize("interruption", [EOFError(), KeyboardInterrupt()])
def test_ctrl_d_or_ctrl_c_ends_the_review_gracefully_keeping_earlier_approvals(interruption):
    script = Script("y", interruption)
    assert review(script, JOIN, SYNONYM) == [JOIN]
    assert "stopped" in script.text


def test_nothing_to_review_says_so():
    script = Script()
    assert reviewer(script).review_suggestions({"joins": [], "metrics": []}) == []
    assert "nothing to review" in script.text and script.prompts == []


def test_each_suggestion_is_shown_with_its_position_reasoning_confidence_and_content():
    script = Script("n", "n", "n")
    review(script, JOIN, SYNONYM, METRIC)
    text = script.text
    assert "[1/3]" in text and "[3/3]" in text
    assert "islands.x = customers.customer_id" in text and "islands look like customers" in text and "0.80" in text
    assert "orders.amount" in text and "Order total" in text and "price" in text
    assert "total_revenue" in text and "SUM(amount)" in text and "customer_id" in text and "amounts add up" in text


# --- editing ------------------------------------------------------------------------------

def test_editing_a_join_changes_its_keys_and_approves_the_edited_version():
    (edited,) = review(Script("e", "x=email"), JOIN)
    assert edited.detail["keys"] == [["x", "email"]] and edited.detail["edited"] is True
    assert JOIN.detail["keys"] == [["x", "customer_id"]] and "edited" not in JOIN.detail  # the original is untouched


def test_join_keys_must_exist_and_the_reviewer_asks_again():
    script = Script("e", "x=ghost", "ghost=email", "x=email")
    (edited,) = review(script, JOIN)
    assert edited.detail["keys"] == [["x", "email"]]
    assert "unknown column 'ghost'" in script.text


def test_malformed_join_keys_are_refused():
    script = Script("e", "just-text", "x=email")
    (edited,) = review(script, JOIN)
    assert edited.detail["keys"] == [["x", "email"]] and "source_column=target_column" in script.text


def test_pressing_enter_keeps_every_field_and_marks_nothing_edited():
    (kept,) = review(Script("e", ""), JOIN)
    assert kept == JOIN
    (kept,) = review(Script("e", "", "", "", ""), METRIC)
    assert kept == METRIC


def test_editing_a_metric_validates_the_definition_and_the_dimensions():
    script = Script("e", "", "", "SUM(ghost)", "AVG(amount)", "customer_id, planet", "customer_id, ts")
    (edited,) = review(script, METRIC)
    assert edited.detail["definition"] == "AVG(amount)" and edited.detail["dimensions"] == ["customer_id", "ts"]
    assert edited.detail["edited"] is True
    assert "unknown column" in script.text and "planet" in script.text


def test_editing_a_metric_name():
    script = Script("e", "revenue", "", "", "")
    (edited,) = review(script, METRIC)
    assert edited.detail["name"] == "revenue"


def test_editing_a_synonym_suggestion_changes_description_and_synonyms():
    (edited,) = review(Script("e", "Total of the order", "price, total ,, cost"), SYNONYM)
    assert edited.detail["description"] == "Total of the order"
    assert edited.detail["synonyms"] == ["price", "total", "cost"] and edited.detail["edited"] is True


def test_edits_are_not_validated_when_there_is_no_ontology_to_check_against():
    (edited,) = review(Script("e", "anything=goes"), JOIN, ontology=None)
    assert edited.detail["keys"] == [["anything", "goes"]]


def test_an_interrupted_edit_stops_the_review_without_approving_it():
    script = Script("y", "e", EOFError())
    assert review(script, JOIN, METRIC) == [JOIN]
