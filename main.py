"""Two-Phase Commit: 1 coordinator + 3 participant (tiến trình riêng), WAL có fsync,
tiêm lỗi (vote abort, khoá xung đột, sập rồi khôi phục từ log)."""
import json, multiprocessing as mp, os, shutil, sys, time
from pathlib import Path
from net import rpc, serve, wait_port

LOGDIR = Path(__file__).parent / "wal"
COORD = 9500
PORTS = {"P1": 9501, "P2": 9502, "P3": 9503}

def say(text): print(text, flush=True)

def append(name, *record):
    with open(LOGDIR / f"{name}.log", "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")
        f.flush(); os.fsync(f.fileno())      # ghi bền TRƯỚC khi gửi thông điệp

def read(name):
    p = LOGDIR / f"{name}.log"
    return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []

# ---------------- Participant ----------------
class Participant:
    def __init__(self, name):
        self.name = name
        self.data, self.locks, self.pending = {}, {}, {}

    def recover(self):
        """Dựng lại trạng thái từ WAL; giao dịch in-doubt thì hỏi coordinator."""
        for rec in read(self.name):
            kind, tx, *rest = rec
            if kind == "VOTE_COMMIT":
                writes = rest[0]; self.pending[tx] = writes
                for k in writes: self.locks[k] = tx
            elif kind == "GLOBAL_COMMIT":
                self.apply(tx)
            elif kind in ("GLOBAL_ABORT", "VOTE_ABORT"):
                self.release(tx)
        for tx in list(self.pending):
            say(f"[{self.name}] RECOVERY: Tx {tx} in-doubt -> hỏi coordinator")
            try:
                decision = rpc(COORD, {"type": "GET_DECISION", "tx": tx})["decision"]
            except OSError:
                say(f"[{self.name}] Coordinator không trả lời -> vẫn BLOCKED, giữ khoá"); continue
            if decision:
                self.decide(tx, decision)
            else:
                say(f"[{self.name}] Coordinator chưa quyết định -> chờ")

    def apply(self, tx):
        self.data.update(self.pending.get(tx, {})); self.release(tx)

    def release(self, tx):
        self.pending.pop(tx, None)
        self.locks = {k: t for k, t in self.locks.items() if t != tx}

    def decide(self, tx, decision):
        append(self.name, decision, tx)
        if decision == "GLOBAL_COMMIT":
            self.apply(tx); say(f"[{self.name}] Recv GLOBAL_COMMIT -> Apply Tx {tx} -> Reply ACK")
        else:
            self.release(tx); say(f"[{self.name}] Recv GLOBAL_ABORT -> Rollback -> Reply ACK")

    def handle(self, m):
        t, tx = m["type"], m.get("tx")
        if t == "VOTE_REQUEST":
            conflict = [k for k in m["writes"] if self.locks.get(k, tx) != tx]
            if conflict or m.get("force_abort"):
                why = "Lock Conflict!" if conflict else "Lỗi ràng buộc (tiêm lỗi)!"
                append(self.name, "VOTE_ABORT", tx)
                say(f"[{self.name}] {why} -> Log VOTE_ABORT -> Reply VOTE_ABORT")
                if m.get("reboot_after_vote"): threading_exit()
                return {"vote": "VOTE_ABORT"}
            for k in m["writes"]: self.locks[k] = tx
            self.pending[tx] = m["writes"]
            append(self.name, "VOTE_COMMIT", tx, m["writes"])
            say(f"[{self.name}] Log VOTE_COMMIT -> Reply VOTE_COMMIT")
            return {"vote": "VOTE_COMMIT"}
        if t in ("GLOBAL_COMMIT", "GLOBAL_ABORT"):
            if m.get("crash_before_apply"):
                say(f"[{self.name}] *** CRASH trước khi nhận quyết định ***"); os._exit(1)
            if tx in self.pending: self.decide(tx, t)
            return {"ack": True}
        if t == "LOCK":   # giả lập giao dịch cục bộ khác đang giữ khoá
            self.locks[m["key"]] = m["owner"]; return {"ok": True}
        if t == "UNLOCK":
            self.release(m["owner"]); return {"ok": True}
        if t == "DUMP":
            return {"data": self.data, "locks": self.locks}

def threading_exit():
    import threading
    threading.Timer(0.1, lambda: os._exit(1)).start()

def run_participant(name):
    p = Participant(name)
    p.recover()
    serve(PORTS[name], p.handle)
    while True: time.sleep(1)

# ---------------- Coordinator ----------------
def decision_of(tx):
    for kind, t in read("COORD"):
        if t == tx and kind.startswith("GLOBAL"): return kind

def coord_handle(m):
    return {"decision": decision_of(m["tx"])}

def multicast(msg_for, timeout=1.0):
    out = {}
    for name, port in PORTS.items():
        try: out[name] = rpc(port, msg_for(name), timeout)
        except (OSError, ValueError): out[name] = None
    return out

def execute_2pc(tx, writes, faults=None):
    faults = faults or {}
    say(f"\n[COORD] Tx {tx} Started -> Log START_2PC")
    append("COORD", "START_2PC", tx)
    say("[COORD] Multicast VOTE_REQUEST")
    votes = multicast(lambda n: {"type": "VOTE_REQUEST", "tx": tx, "writes": writes[n],
                                 **faults.get(n, {}).get("vote", {})})
    bad = [n for n, v in votes.items() if not v or v["vote"] != "VOTE_COMMIT"]
    decision = "GLOBAL_ABORT" if bad else "GLOBAL_COMMIT"
    for n in bad:
        say(f"[COORD] Recv {'VOTE_ABORT' if votes[n] else 'TIMEOUT'} từ {n}")
    append("COORD", decision, tx)          # điểm quyết định
    say(f"[COORD] Log {decision} -> Multicast {decision}")
    acks = multicast(lambda n: {"type": decision, "tx": tx, **faults.get(n, {}).get("decide", {})})
    missing = [n for n, a in acks.items() if not a]
    if missing: say(f"[COORD] Chưa nhận ACK từ {', '.join(missing)} (sẽ tự khôi phục)")
    else: say(f"[SYSTEM] Tx {tx} {'Committed' if decision == 'GLOBAL_COMMIT' else 'Aborted Cleanly'}.")
    return decision

def coordinator_recover():
    started = [t for k, t in read("COORD") if k == "START_2PC"]
    for tx in started:
        if not decision_of(tx):
            append("COORD", "GLOBAL_ABORT", tx)     # presumed abort
            say(f"[COORD] RECOVERY: Tx {tx} chưa có quyết định -> Log GLOBAL_ABORT -> Multicast")
            multicast(lambda n: {"type": "GLOBAL_ABORT", "tx": tx})

def start(name):
    p = mp.Process(target=run_participant, args=(name,), daemon=True); p.start()
    wait_port(PORTS[name]); return p

def dump():
    return {n: rpc(p, {"type": "DUMP"}) for n, p in PORTS.items()}

def main():
    shutil.rmtree(LOGDIR, ignore_errors=True); LOGDIR.mkdir()
    serve(COORD, coord_handle)
    procs = {n: start(n) for n in PORTS}
    w = lambda v: {"P1": {"flight": v}, "P2": {"hotel": v}, "P3": {"car": v}}

    say("=== Kịch bản 1: P3 bị khoá xung đột -> ABORT ===")
    rpc(PORTS["P3"], {"type": "LOCK", "key": "car", "owner": "other"})
    assert execute_2pc(101, w("A")) == "GLOBAL_ABORT"
    rpc(PORTS["P3"], {"type": "UNLOCK", "owner": "other"})
    assert all(not s["data"] for s in dump().values())

    say("\n=== Kịch bản 2: tất cả đồng ý -> COMMIT ===")
    assert execute_2pc(102, w("B")) == "GLOBAL_COMMIT"

    say("\n=== Kịch bản 3: P2 sập sau khi đã vote commit, rồi khởi động lại ===")
    execute_2pc(103, w("C"), {"P2": {"decide": {"crash_before_apply": True}}})
    procs["P2"].join(); procs["P2"] = start("P2")
    assert dump()["P2"]["data"]["hotel"] == "C" and not dump()["P2"]["locks"]

    say("\n=== Kịch bản 4: P1 vote ABORT rồi reboot, khôi phục từ log ===")
    execute_2pc(104, w("D"), {"P1": {"vote": {"force_abort": True, "reboot_after_vote": True}}})
    procs["P1"].join(); procs["P1"] = start("P1")
    s = dump()
    assert s["P1"]["data"]["flight"] == "C" and not s["P1"]["locks"]

    say("\n=== Kịch bản 5: coordinator sập ngay sau Phase 1 (presumed abort) ===")
    append("COORD", "START_2PC", 105)
    multicast(lambda n: {"type": "VOTE_REQUEST", "tx": 105, "writes": w("E")[n]})
    say("[COORD] *** CRASH trước khi ghi quyết định *** (participant đang BLOCKED, giữ khoá)")
    say(f"[SYSTEM] Khoá đang giữ: { {n: s['locks'] for n, s in dump().items()} }")
    coordinator_recover()

    final = dump()
    say(f"\n[SYSTEM] Trạng thái cuối: { {n: s['data'] for n, s in final.items()} }")
    assert all(not s["locks"] for s in final.values())
    assert [list(s["data"].values())[0] for s in final.values()] == ["C", "C", "C"]
    say("[SYSTEM] Kiểm tra nguyên tử: PASS")
    for p in procs.values(): p.kill()

if __name__ == "__main__":
    main()
