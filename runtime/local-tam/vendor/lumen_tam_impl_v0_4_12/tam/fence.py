from .enums import Destination
class FenceError(RuntimeError): pass
class CapabilityFence:
    def __init__(self, *, live_allowed_destinations=()):
        self.live_allowed_destinations=frozenset(Destination(x) if not isinstance(x,Destination) else x for x in live_allowed_destinations)
    def assert_live_allowed(self,destination):
        d=Destination(destination) if not isinstance(destination,Destination) else destination
        if d not in self.live_allowed_destinations: raise FenceError(f'live destination blocked by capability fence: {d.value}')
        return True
