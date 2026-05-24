"""
cli.py
------
Interactive command-line interface for a running Peer.
"""

import sys

from .peer import Peer


def run_cli(peer: Peer):
    print("\nCommands:")
    print("  /peers                        - list known peers")
    print("  /msg <peer_id> <text>         - send to a specific peer")
    print("  /broadcast <text>             - send to all peers")
    print("  /add <peer_id> <host> <port>  - manually register a peer")
    print("  /announce <host> <port>       - announce yourself to a peer")
    print("  /quit                         - exit\n")

    while True:
        try:
            line = input("> ").strip()
        except (EOFError, KeyboardInterrupt):
            peer.stop()
            break

        if not line:
            continue

        if line.startswith("/peers"):
            peers = peer.list_peers()
            if peers:
                for pid, (h, p) in peers.items():
                    print(f"  {pid} @ {h}:{p}")
            else:
                print("  (no peers known yet)")

        elif line.startswith("/msg "):
            parts = line.split(maxsplit=2)
            if len(parts) < 3:
                print("Usage: /msg <peer_id> <text>")
            else:
                peer.send_chat(parts[1], parts[2])

        elif line.startswith("/broadcast "):
            peer.broadcast(line[len("/broadcast ") :])

        elif line.startswith("/add "):
            parts = line.split()
            if len(parts) < 4:
                print("Usage: /add <peer_id> <host> <port>")
            else:
                peer.register_peer(parts[1], parts[2], int(parts[3]))

        elif line.startswith("/announce "):
            parts = line.split()
            if len(parts) < 3:
                print("Usage: /announce <host> <port>")
            else:
                peer.announce_to(parts[1], int(parts[2]))

        elif line == "/quit":
            peer.stop()
            sys.exit(0)

        else:
            print("Unknown command.")
