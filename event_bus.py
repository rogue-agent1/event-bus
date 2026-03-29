#!/usr/bin/env python3
"""event_bus - Publish-subscribe event bus with topic filtering and priority."""
import sys, heapq, re
from collections import defaultdict

class EventBus:
    def __init__(self):
        self.subs = defaultdict(list)  # topic -> [(priority, id, callback)]
        self._id = 0
    def subscribe(self, topic_pattern, callback, priority=0):
        self._id += 1
        self.subs[topic_pattern].append((priority, self._id, callback))
        self.subs[topic_pattern].sort()
        return self._id
    def publish(self, topic, data=None):
        all_handlers = []
        for pattern, handlers in self.subs.items():
            if re.fullmatch(pattern.replace("*", ".*"), topic):
                all_handlers.extend(handlers)
        all_handlers.sort()
        return [cb(topic, data) for pri, sid, cb in all_handlers]
    def unsubscribe(self, sub_id):
        for pattern in list(self.subs):
            self.subs[pattern] = [(p,i,c) for p,i,c in self.subs[pattern] if i != sub_id]
            if not self.subs[pattern]:
                del self.subs[pattern]

def test():
    bus = EventBus()
    log = []
    bus.subscribe("user.*", lambda t,d: log.append(("user", t, d)), priority=1)
    bus.subscribe("user.login", lambda t,d: log.append(("login", t, d)), priority=0)
    bus.publish("user.login", {"id": 1})
    assert len(log) == 2
    assert log[0][0] == "login"  # priority 0 first
    assert log[1][0] == "user"
    bus.publish("order.created", {"id": 99})
    assert len(log) == 2  # no match
    sid = bus.subscribe("order.*", lambda t,d: log.append(("order", t, d)))
    bus.publish("order.created", {"id": 99})
    assert len(log) == 3
    bus.unsubscribe(sid)
    bus.publish("order.created", {"id": 100})
    assert len(log) == 3
    print("event_bus: all tests passed")

if __name__ == "__main__":
    test() if "--test" in sys.argv else print("Usage: event_bus.py --test")
