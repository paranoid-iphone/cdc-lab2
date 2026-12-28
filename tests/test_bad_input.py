"""Extra test (not from the lab): a broken request is refused and must not break the nodes."""
from cluster import wait


def test_bad_requests_do_not_break_the_key(nodes):
    a, b, c = nodes
    a.request("PUT", "/kv/bad", {"value": "x", "context": {"node-b": "oops"}})
    a.put("bad", "good")                        # comparing the clocks of the two versions used to crash here
    a.say("still alive")
    wait(lambda: b.values("bad") == ["good"], "the good write reaches node-b", 5)
    wait(lambda: "still alive" in c.log(), "the chat still works", 5)


def test_bad_requests_get_400(nodes):
    a = nodes[0]
    for method, path, body in (("PUT", "/kv/bad", {"value": "x", "context": {"node-b": "oops"}}),
                               ("PUT", "/kv/bad", {"value": "x", "context": {"node-b": -1}}),
                               ("PUT", "/kv/bad", {"context": {}}),
                               ("POST", "/say", {}),
                               ("POST", "/say", []),
                               ("POST", "/transfer", {"to": "node-b", "amount": -5}),
                               ("POST", "/transfer", {"to": "node-b", "amount": 10**9}),
                               ("POST", "/transfer", {"to": "nobody", "amount": 5})):
        assert a.request(method, path, body)[0] == 400, f"{method} {path} {body}"
    assert a.ok("GET", "/balance") == {"balance": 1000}
