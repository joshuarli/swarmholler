"""Run offline unit tests; the Python audit hook permits loopback only."""
import ipaddress
import sys
import unittest


def loopback_only(event: str, args: tuple[object, ...]) -> None:
    """Block external TCP/UDP connects and DNS in the Python test process."""
    if event in ("socket.connect", "socket.sendto") and len(args) > 1:
        endpoint = args[1]
        if isinstance(endpoint, tuple) and endpoint:
            host = endpoint[0]
            if not isinstance(host, str) or not ipaddress.ip_address(host.split("%", 1)[0]).is_loopback:
                raise RuntimeError("non-loopback network is forbidden in offline tests")
    if event == "socket.getaddrinfo" and args and args[0] not in ("localhost", "127.0.0.1", "::1", None):
        raise RuntimeError("external DNS is forbidden in offline tests")


def main() -> int:
    sys.addaudithook(loopback_only)
    suite = unittest.defaultTestLoader.discover(".")
    return int(not unittest.TextTestRunner().run(suite).wasSuccessful())


if __name__ == "__main__":
    sys.path.insert(0, ".")
    raise SystemExit(main())
