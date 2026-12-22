from streamhouse_ontology.ontology.graph import shortest_path

GRAPH = {"a": ["b", "c"], "b": ["d"], "c": ["d"], "d": ["e"], "x": ["y"]}


def test_shortest_path_between_connected_nodes():
    assert shortest_path(GRAPH, "a", "e") in (["a", "b", "d", "e"], ["a", "c", "d", "e"])
    assert len(shortest_path(GRAPH, "a", "e")) == 4


def test_ties_are_broken_by_the_order_of_the_adjacency_list():
    assert shortest_path(GRAPH, "a", "d") == ["a", "b", "d"]


def test_path_to_itself_is_the_node():
    assert shortest_path(GRAPH, "a", "a") == ["a"]


def test_unreachable_or_unknown_nodes_give_none():
    assert shortest_path(GRAPH, "a", "y") is None
    assert shortest_path(GRAPH, "e", "a") is None  # directed: e has no outgoing edges
    assert shortest_path(GRAPH, "nope", "a") is None
    assert shortest_path({}, "a", "b") is None


def test_cycles_in_the_graph_terminate():
    assert shortest_path({"a": ["b"], "b": ["a", "c"]}, "a", "c") == ["a", "b", "c"]
