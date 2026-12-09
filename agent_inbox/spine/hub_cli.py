#!/usr/bin/env python3
"""hub_cli.py — Lean stdlib CLI for M* hubd (:7701) and gated (:7702)."""
import argparse, json, os, sys, urllib.error, urllib.parse, urllib.request


def _req(url, method="GET", body=None, token=None, timeout=15):
    headers = {}
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"error": raw}


def main(argv=None):
    ap = argparse.ArgumentParser(description="M* colony membrane CLI")
    ap.add_argument("--hub", default=os.environ.get("HUB_URL", "http://127.0.0.1:7701"))
    ap.add_argument("--gate", default=os.environ.get("GATE_URL", "http://127.0.0.1:7702"))
    ap.add_argument("--token", default=os.environ.get("HUB_TOKEN"))
    sub = ap.add_subparsers(dest="cmd", required=True)

    sub.add_parser("health")
    sub.add_parser("truth")

    p_sess = sub.add_parser("session")
    s_sub = p_sess.add_subparsers(dest="action", required=True)
    ps_st = s_sub.add_parser("start")
    ps_st.add_argument("--kind", default="agent")
    ps_st.add_argument("--unit")
    ps_st.add_argument("--parent")
    ps_st.add_argument("--harness")
    ps_st.add_argument("--model")
    s_sub.add_parser("me")
    ps_rv = s_sub.add_parser("revoke")
    ps_rv.add_argument("sid")

    p_log = sub.add_parser("log")
    l_sub = p_log.add_subparsers(dest="action", required=True)
    pl_ap = l_sub.add_parser("append")
    pl_ap.add_argument("kind")
    pl_ap.add_argument("body")
    pl_ap.add_argument("--dedup-key")
    pl_ap.add_argument("--ref", type=int)
    pl_tl = l_sub.add_parser("tail")
    pl_tl.add_argument("--since", type=int, default=0)
    pl_tl.add_argument("--kind")
    pl_tl.add_argument("--area")
    pl_tl.add_argument("--limit", type=int, default=50)

    p_need = sub.add_parser("need")
    n_sub = p_need.add_subparsers(dest="action", required=True)
    pn_op = n_sub.add_parser("open")
    pn_op.add_argument("area")
    pn_op.add_argument("--from", dest="frm", required=True)
    pn_op.add_argument("--what", required=True)
    pn_op.add_argument("--why", default="")
    pn_op.add_argument("--done-when", default="")
    pn_op.add_argument("--need-id")
    pn_op.add_argument("--dedup-key")
    pn_nt = n_sub.add_parser("note")
    pn_nt.add_argument("area")
    pn_nt.add_argument("need_id")
    pn_nt.add_argument("note")
    pn_nt.add_argument("--from", dest="frm", default="cli")
    pn_cl = n_sub.add_parser("close")
    pn_cl.add_argument("area")
    pn_cl.add_argument("need_id")
    pn_cl.add_argument("--how", required=True)
    pn_ls = n_sub.add_parser("list")
    pn_ls.add_argument("--area")
    pn_ls.add_argument("--state", default="open")
    pn_ls.add_argument("--since", type=int, default=0)

    p_ls = sub.add_parser("lease")
    ls_sub = p_ls.add_subparsers(dest="action", required=True)
    la = ls_sub.add_parser("acquire")
    la.add_argument("resource")
    la.add_argument("--ttl-ms", type=int, default=60000)
    lr = ls_sub.add_parser("renew")
    lr.add_argument("resource")
    lr.add_argument("gen", type=int)
    lr.add_argument("--ttl-ms", type=int, default=60000)
    lrel = ls_sub.add_parser("release")
    lrel.add_argument("resource")
    lrel.add_argument("gen", type=int)
    ls_sub.add_parser("list")

    p_ef = sub.add_parser("effect")
    e_sub = p_ef.add_subparsers(dest="action", required=True)
    pe_req = e_sub.add_parser("request")
    pe_req.add_argument("intent_id")
    pe_req.add_argument("sink")
    pe_req.add_argument("payload_json")
    pe_req.add_argument("--lease-res")
    pe_req.add_argument("--lease-gen", type=int)
    pe_ls = e_sub.add_parser("list")
    pe_ls.add_argument("--class", dest="cls")
    pe_ls.add_argument("--state")
    pe_rel = e_sub.add_parser("release")
    pe_rel.add_argument("intent_id")
    pe_rel.add_argument("--sig", required=True)

    p_st = sub.add_parser("stop")
    st_sub = p_st.add_subparsers(dest="action", required=True)
    pst_i = st_sub.add_parser("issue")
    pst_i.add_argument("scope")
    pst_i.add_argument("reason")
    pst_i.add_argument("--kind", default="stop", choices=["stop", "refusal_hold"])
    pst_i.add_argument("--source", default="")
    pst_l = st_sub.add_parser("list")
    pst_l.add_argument("--all", action="store_true")
    pst_c = st_sub.add_parser("clear")
    pst_c.add_argument("stop_id", type=int)
    pst_c.add_argument("--sig")

    a = ap.parse_args(argv)
    hub, gate, tok = a.hub.rstrip("/"), a.gate.rstrip("/"), a.token

    if a.cmd == "health":
        c1, h = _req(f"{hub}/health")
        c2, g = _req(f"{gate}/health")
        print(json.dumps({"hubd": h, "gated": g}, indent=2))
        return 0 if c1 == 200 and c2 == 200 else 1
    if a.cmd == "truth":
        c, res = _req(f"{gate}/truth")
    elif a.cmd == "session":
        if a.action == "start":
            c, res = _req(f"{hub}/sessions", "POST",
                          {k: v for k, v in {"kind": a.kind, "unit": a.unit, "parent": a.parent,
                                             "harness": a.harness, "model": a.model}.items() if v is not None}, tok)
        elif a.action == "me":
            c, res = _req(f"{hub}/sessions/me", "GET", None, tok)
        else:
            c, res = _req(f"{hub}/sessions/{a.sid}/revoke", "POST", {}, tok)
    elif a.cmd == "log":
        if a.action == "append":
            c, res = _req(f"{hub}/log", "POST",
                          {"kind": a.kind, "body": a.body, "dedup_key": a.dedup_key, "ref": a.ref}, tok)
        else:
            q = urllib.parse.urlencode({k: v for k, v in {"since": a.since, "kind": a.kind, "area": a.area, "limit": a.limit}.items() if v is not None})
            c, res = _req(f"{hub}/log?{q}")
    elif a.cmd == "need":
        if a.action == "open":
            body = {"area": a.area, "from": a.frm, "what": a.what, "why": a.why, "done_when": a.done_when}
            if a.need_id:
                body["need_id"] = a.need_id
            c, res = _req(f"{hub}/log", "POST", {"kind": "need.open", "body": body, "dedup_key": a.dedup_key}, tok)
        elif a.action == "note":
            c, res = _req(f"{hub}/log", "POST", {"kind": "need.note", "body": {"area": a.area, "need_id": a.need_id, "from": a.frm, "note": a.note}}, tok)
        elif a.action == "close":
            c, res = _req(f"{hub}/log", "POST", {"kind": "need.close", "body": {"area": a.area, "need_id": a.need_id, "how": a.how}}, tok)
        else:
            q = urllib.parse.urlencode({k: v for k, v in {"area": a.area, "state": a.state, "since": a.since}.items() if v is not None})
            c, res = _req(f"{hub}/needs?{q}")
    elif a.cmd == "lease":
        if a.action == "acquire":
            c, res = _req(f"{hub}/leases/acquire", "POST", {"resource": a.resource, "ttl_ms": a.ttl_ms}, tok)
        elif a.action == "renew":
            c, res = _req(f"{hub}/leases/renew", "POST", {"resource": a.resource, "gen": a.gen, "ttl_ms": a.ttl_ms}, tok)
        elif a.action == "release":
            c, res = _req(f"{hub}/leases/release", "POST", {"resource": a.resource, "gen": a.gen}, tok)
        else:
            c, res = _req(f"{hub}/leases")
    elif a.cmd == "effect":
        if a.action == "request":
            lease = [a.lease_res, a.lease_gen] if a.lease_res and a.lease_gen is not None else None
            c, res = _req(f"{gate}/effects", "POST", {"intent_id": a.intent_id, "sink": a.sink, "payload": json.loads(a.payload_json), "lease": lease}, tok)
        elif a.action == "list":
            q = urllib.parse.urlencode({k: v for k, v in {"class": a.cls, "state": a.state}.items() if v is not None})
            c, res = _req(f"{gate}/effects?{q}")
        else:
            c, res = _req(f"{gate}/effects/{a.intent_id}/release", "POST", {"release_sig": a.sig}, tok)
    else:
        if a.action == "issue":
            c, res = _req(f"{gate}/stop", "POST", {"scope": a.scope, "reason": a.reason, "kind": a.kind, "source": a.source}, tok)
        elif a.action == "list":
            c, res = _req(f"{gate}/stops?active={'0' if a.all else '1'}")
        else:
            c, res = _req(f"{gate}/stops/{a.stop_id}/clear", "POST", {"sig": a.sig}, tok)

    print(json.dumps(res, indent=2))
    return 0 if 200 <= c < 300 else 1


if __name__ == "__main__":
    sys.exit(main())
