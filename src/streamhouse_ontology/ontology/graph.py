"""Small graph helpers shared by the builder, the agent tools and the enrichment agents."""
from collections import deque


# Answer reachability and join-path questions with the fewest-hops route, shared by builder, tools and agents.
def shortest_path(adjacent: dict[str, list[str]], start: str, goal: str) -> list[str] | None:
    """Fewest-hops directed path from start to goal (ties go to the earlier neighbour), or None.

    For an undirected graph list every edge under both endpoints.
    """
    if start != goal and start not in adjacent:
        return None
    previous: dict[str, str | None] = {start: None}
    queue = deque([start])
    while queue:
        node = queue.popleft()
        if node == goal:
            path = []
            while node is not None:
                path.append(node)
                node = previous[node]
            return path[::-1]
        for neighbour in adjacent.get(node, []):
            if neighbour not in previous:
                previous[neighbour] = node
                queue.append(neighbour)
    return None
