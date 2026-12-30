#!/usr/bin/env python3
"""Reference verifier for chronos.flight-bundle/v1 (spec: docs/spec/FLIGHT_BUNDLE_V1.md).

Zero-dependency Python 3.9+ implementation of bundle verification layers L0-L3:
  L0 format version, L1 SHA-256 integrity checksum, L2 workflow-hash identity,
  L3 Ed25519 provenance attestation.

L4 (deterministic replay legality) requires a conformant engine and is not
performed by this verifier; the report sets replay_checked=false.

Faithfulness note: canonicalization reproduces Go's encoding/json semantics
byte-exactly, including HTML escaping (<,>,&) and json.RawMessage compaction
(payloads are re-emitted compacted + HTML-escaped, never verbatim). Missing
non-omitempty fields canonicalize as zero values, mirroring Go's decode of
absent struct fields.

Usage:
  verify.py BUNDLE.json [--pubkey KEY.pub.pem | --pubkey-hex HEX] [--json]
Exit: 0 = all performed checks pass, 1 = verification failure, 2 = usage/IO error.
"""

import argparse
import hashlib
import hmac
import json
import sys

FORMAT_VERSION = "chronos.flight-bundle/v1"
PKIX_ED25519_PREFIX = bytes.fromhex("302a300506032b6570032100")


# ---------------------------------------------------------------------------
# Minimal JSON parser retaining raw source spans (for RawMessage semantics).
# ---------------------------------------------------------------------------

class JNode:
    __slots__ = ("kind", "val", "raw")


class JErr(ValueError):
    pass


def _skip_ws(text, i):
    n = len(text)
    while i < n and text[i] in " \t\n\r":
        i += 1
    return i


def _parse_string(text, i):
    # text[i] == '"'; returns (decoded_str, end_index)
    i += 1
    out = []
    n = len(text)
    while True:
        if i >= n:
            raise JErr("unterminated string")
        c = text[i]
        if c == '"':
            return "".join(out), i + 1
        if c == "\\":
            i += 1
            if i >= n:
                raise JErr("unterminated escape")
            e = text[i]
            if e == "u":
                cp = int(text[i + 1:i + 5], 16)
                i += 5
                if 0xD800 <= cp <= 0xDBFF and text[i:i + 2] == "\\u":
                    lo = int(text[i + 2:i + 6], 16)
                    if 0xDC00 <= lo <= 0xDFFF:
                        cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00)
                        i += 6
                out.append(chr(cp))
            else:
                out.append({"b": "\b", "f": "\f", "n": "\n", "r": "\r",
                            "t": "\t", '"': '"', "\\": "\\", "/": "/"}[e])
                i += 1
        else:
            out.append(c)
            i += 1


def _parse_value(text, i):
    i = _skip_ws(text, i)
    start = i
    c = text[i]
    node = JNode()
    if c == "{":
        pairs = []
        i = _skip_ws(text, i + 1)
        if text[i] == "}":
            node.kind, node.val, node.raw = "obj", [], text[start:i + 1]
            return node, i + 1
        while True:
            i = _skip_ws(text, i)
            key, i = _parse_string(text, i)
            i = _skip_ws(text, i)
            if text[i] != ":":
                raise JErr("expected ':'")
            child, i = _parse_value(text, i + 1)
            pairs.append((key, child))
            i = _skip_ws(text, i)
            if text[i] == ",":
                i += 1
                continue
            if text[i] == "}":
                node.kind, node.val, node.raw = "obj", pairs, text[start:i + 1]
                return node, i + 1
            raise JErr("expected ',' or '}'")
    if c == "[":
        items = []
        i = _skip_ws(text, i + 1)
        if text[i] == "]":
            node.kind, node.val, node.raw = "arr", [], text[start:i + 1]
            return node, i + 1
        while True:
            child, i = _parse_value(text, i)
            items.append(child)
            i = _skip_ws(text, i)
            if text[i] == ",":
                i += 1
                continue
            if text[i] == "]":
                node.kind, node.val, node.raw = "arr", items, text[start:i + 1]
                return node, i + 1
            raise JErr("expected ',' or ']'")
    if c == '"':
        s, i = _parse_string(text, i)
        node.kind, node.val, node.raw = "str", s, text[start:i]
        return node, i
    for lit in ("null", "true", "false"):
        if text.startswith(lit, i):
            node.kind, node.val, node.raw = "lit", lit, lit
            return node, i + len(lit)
    # number
    j = i
    n = len(text)
    while j < n and text[j] in "-+0123456789.eE":
        j += 1
    if j == i:
        raise JErr("unexpected character %r at %d" % (text[i], i))
    node.kind, node.val, node.raw = "num", text[i:j], text[i:j]
    return node, j


def parse_document(text):
    """Parse a whole JSON document; returns root JNode with raw spans."""
    node, i = _parse_value(text, 0)
    i = _skip_ws(text, i)
    if i != len(text):
        raise JErr("trailing data at %d" % i)
    return node


def obj_get(node, key):
    """First value for key in an obj node, or None (matches Go decode: last wins
    in Go, but conforming bundles never duplicate keys; we take first)."""
    if node.kind != "obj":
        return None
    for k, v in node.val:
        if k == key:
            return v
    return None


# ---------------------------------------------------------------------------
# Go encoding/json-compatible canonical serialization.
# ---------------------------------------------------------------------------

def go_str(s):
    """Encode a Python str exactly as Go's json.Marshal (escapeHTML=true)."""
    out = ['"']
    for ch in s:
        o = ord(ch)
        if ch == '"':
            out.append('\\"')
        elif ch == "\\":
            out.append("\\\\")
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\r":
            out.append("\\r")
        elif ch == "\t":
            out.append("\\t")
        elif ch in "<>&" or o < 0x20 or o in (0x2028, 0x2029):
            out.append("\\u%04x" % o)
        elif 0xD800 <= o <= 0xDFFF:
            out.append("\\ufffd")  # lone surrogate -> replacement char, as Go
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


def _enc_raw(node):
    """Re-encode an arbitrary JSON value as Go's json.RawMessage marshal does:
    insignificant whitespace removed, strings HTML-escaped, document order and
    number literals preserved."""
    if node.kind == "str":
        return go_str(node.val)
    if node.kind in ("num", "lit"):
        return node.val
    if node.kind == "arr":
        return "[" + ",".join(_enc_raw(x) for x in node.val) + "]"
    if node.kind == "obj":
        return "{" + ",".join(go_str(k) + ":" + _enc_raw(v) for k, v in node.val) + "}"
    raise JErr("bad node kind %r" % node.kind)


def _int_text(node):
    """Canonical integer text for a num node (Go int64 marshaling)."""
    v = node.val
    if any(c in v for c in ".eE"):
        raise JErr("expected integer, got %r" % v)
    return str(int(v))


# (name, kind, omit_empty) — declaration order per spec sections 2-3.
RUN_FIELDS = [
    ("run_id", "str", False), ("parent_run_id", "str", True),
    ("fork_from_seq", "int", True), ("workflow_name", "str", False),
    ("workflow_hash", "str", False), ("workflow_yaml", "str", False),
    ("status", "str", False), ("created_at_ns", "int", False),
]

EVENT_FIELDS = [
    ("run_id", "str", False), ("seq", "int", False), ("ts_ns", "int", False),
    ("event_type", "str", False), ("task_id", "str", True),
    ("attempt", "int", True), ("fencing_token", "int", True),
    ("worker_id", "str", True), ("payload", "raw", True),
]


def _enc_obj(node, fields):
    """Re-encode an object node in canonical field order. Missing non-omitempty
    fields serialize as zero values (Go decode semantics); omitempty fields
    serialize only when present and non-zero."""
    parts = []
    for name, kind, omit_empty in fields:
        child = obj_get(node, name) if node is not None else None
        if kind == "str":
            if child is None:
                if omit_empty:
                    continue
                parts.append(go_str(name) + ":" + '""')
                continue
            s = child.val if child.kind == "str" else ""
            if omit_empty and s == "":
                continue
            parts.append(go_str(name) + ":" + go_str(s))
        elif kind == "int":
            if child is None:
                if omit_empty:
                    continue
                parts.append(go_str(name) + ":0")
                continue
            t = _int_text(child)
            if omit_empty and t == "0":
                continue
            parts.append(go_str(name) + ":" + t)
        else:  # raw — compact + HTML-escape (json.RawMessage marshal semantics)
            if child is None:
                continue
            parts.append(go_str(name) + ":" + _enc_raw(child))
    return "{" + ",".join(parts) + "}"


def canonical_payload_bytes(bundle):
    """The exact byte string covered by checksum_sha256 and the Ed25519 signature."""
    run = obj_get(bundle, "run")
    evs = obj_get(bundle, "events")
    if run is not None and run.kind != "obj":
        run = None
    ev_texts = []
    if evs is not None and evs.kind == "arr":
        for ev in evs.val:
            ev_texts.append(_enc_obj(ev if ev.kind == "obj" else None, EVENT_FIELDS))
    elif evs is not None:
        raise JErr("events is not an array")
    out = "{\"run\":" + _enc_obj(run, RUN_FIELDS) + ",\"events\":[" + ",".join(ev_texts) + "]}"
    return out.encode("utf-8")


# ---------------------------------------------------------------------------
# Ed25519 (RFC 8032 reference implementation, pure Python).
# ---------------------------------------------------------------------------

_Q = 2 ** 255 - 19
_L = 2 ** 252 + 27742317777372353535851937790883648493
_D = (-121665 * pow(121666, _Q - 2, _Q)) % _Q
_I = pow(2, (_Q - 1) // 4, _Q)


def _xrecover(y):
    xx = (y * y - 1) * pow(_D * y * y + 1, _Q - 2, _Q) % _Q
    x = pow(xx, (_Q + 3) // 8, _Q)
    if (x * x - xx) % _Q != 0:
        x = x * _I % _Q
    if x % 2:
        x = _Q - x
    return x


_BY = 4 * pow(5, _Q - 2, _Q) % _Q
_BX = _xrecover(_BY)
_B = (_BX % _Q, _BY % _Q, 1, _BX * _BY % _Q)  # extended coords (x, y, z, t)


def _edwards_add(P, Q):
    x1, y1, z1, t1 = P
    x2, y2, z2, t2 = Q
    a = (y1 - x1) * (y2 - x2) % _Q
    b = (y1 + x1) * (y2 + x2) % _Q
    c = 2 * _D * t1 * t2 % _Q
    dd = 2 * z1 * z2 % _Q
    e = b - a
    f = dd - c
    g = dd + c
    h = b + a
    return (e * f % _Q, g * h % _Q, f * g % _Q, e * h % _Q)


def _scalarmult(P, e):
    if e == 0:
        return (0, 1, 1, 0)
    Q = _scalarmult(P, e // 2)
    Q = _edwards_add(Q, Q)
    if e & 1:
        Q = _edwards_add(Q, P)
    return Q


def _decodeint(s):
    return int.from_bytes(s, "little")


def _decodepoint(s):
    if len(s) != 32:
        raise JErr("point must be 32 bytes")
    y = _decodeint(s) & ((1 << 255) - 1)
    x = _xrecover(y)
    if bool(x & 1) != bool(s[31] & 0x80):
        x = _Q - x
    if (x * x - (y * y - 1) * pow(_D * y * y + 1, _Q - 2, _Q)) % _Q != 0:
        raise JErr("point is not on curve")
    return (x, y, 1, x * y % _Q)


def _hint(m):
    return _decodeint(hashlib.sha512(m).digest())


def ed25519_verify(sig, msg, pk):
    """RFC 8032 verification equation: s*B == R + H(R,A,m)*A."""
    if len(sig) != 64:
        return False
    if len(pk) != 32:
        return False
    try:
        R = _decodepoint(sig[:32])
        A = _decodepoint(pk)
    except JErr:
        return False
    s = _decodeint(sig[32:])
    if s >= _L:
        return False
    h = _hint(sig[:32] + pk + msg)
    left = _scalarmult(_B, s)
    right = _edwards_add(R, _scalarmult(A, h))
    lx, ly, lz, _ = left
    rx, ry, rz, _ = right
    # Compare affine coordinates: x1/z1 == x2/z2 and y1/z1 == y2/z2 (mod q)
    return (lx * rz - rx * lz) % _Q == 0 and (ly * rz - ry * lz) % _Q == 0


def public_key_id(pk):
    return hashlib.sha256(pk).hexdigest()[:16]


def load_pubkey_pem(path):
    with open(path, "rb") as f:
        data = f.read()
    body = b""
    in_block = False
    for line in data.splitlines():
        if line.strip() == b"-----BEGIN PUBLIC KEY-----":
            in_block = True
        elif line.strip() == b"-----END PUBLIC KEY-----":
            break
        elif in_block:
            body += line.strip()
    import base64
    der = base64.b64decode(body)
    if not der.startswith(PKIX_ED25519_PREFIX) or len(der) != len(PKIX_ED25519_PREFIX) + 32:
        raise JErr("not a PKIX Ed25519 public key")
    return der[-32:]


# ---------------------------------------------------------------------------
# Verification (layers L0-L3).
# ---------------------------------------------------------------------------

def inspect_bundle(doc_text, pubkey=None):
    rep = {
        "format_version": "",
        "run_id": "",
        "workflow_name": "",
        "workflow_hash": "",
        "final_status": "",
        "events": 0,
        "checksum_sha256": "",
        "checksum_valid": False,
        "workflow_hash_valid": False,
        "signed": False,
        "signer_key_id": "",
        "signature_checked": False,
        "signature_valid": False,
        "replay_checked": False,  # L4 requires a conformant engine (Go toolchain)
        "errors": [],
    }
    errors = rep["errors"]
    try:
        bundle = parse_document(doc_text)
    except JErr as e:
        errors.append("parse: %s" % e)
        return rep, False
    if bundle.kind != "obj":
        errors.append("bundle is not a JSON object")
        return rep, False

    def get_str(key):
        n = obj_get(bundle, key)
        return n.val if n is not None and n.kind == "str" else ""

    rep["format_version"] = get_str("format_version")
    rep["checksum_sha256"] = get_str("checksum_sha256")
    rep["signer_key_id"] = get_str("signer_key_id")
    sig_hex = get_str("signature_ed25519")
    rep["signed"] = sig_hex != ""

    run = obj_get(bundle, "run")
    evs = obj_get(bundle, "events")
    if run is not None and run.kind == "obj":
        rep["run_id"] = (obj_get(run, "run_id") or JNode()).val or ""
        rep["workflow_name"] = (obj_get(run, "workflow_name") or JNode()).val or ""
        rep["workflow_hash"] = (obj_get(run, "workflow_hash") or JNode()).val or ""
        rep["final_status"] = (obj_get(run, "status") or JNode()).val or ""
    rep["events"] = len(evs.val) if evs is not None and evs.kind == "arr" else 0

    if rep["format_version"] != FORMAT_VERSION:
        errors.append("format_version: got %r, want %r" % (rep["format_version"], FORMAT_VERSION))

    payload = canonical_payload_bytes(bundle)
    expected = hashlib.sha256(payload).hexdigest()
    if hmac.compare_digest(rep["checksum_sha256"], expected):
        rep["checksum_valid"] = True
    else:
        errors.append("checksum: got %r, expected %r" % (rep["checksum_sha256"], expected))

    if run is not None and run.kind == "obj":
        y = obj_get(run, "workflow_yaml")
        ytext = y.val if y is not None and y.kind == "str" else ""
        computed = hashlib.sha256(ytext.encode("utf-8")).hexdigest()
        if rep["workflow_hash"] == "" or rep["workflow_hash"] == computed:
            rep["workflow_hash_valid"] = True
        else:
            errors.append("workflow_hash: bundle=%s parsed=%s" % (rep["workflow_hash"], computed))

    if pubkey is not None:
        rep["signature_checked"] = True
        if not rep["signed"]:
            errors.append("signature: bundle has no signature")
        else:
            kid = public_key_id(pubkey)
            if rep["signer_key_id"] and rep["signer_key_id"] != kid:
                errors.append("signature: signer key id %r != verifier key %r"
                              % (rep["signer_key_id"], kid))
            else:
                try:
                    sig = bytes.fromhex(sig_hex)
                except ValueError:
                    sig = b""
                if len(sig) != 64 or not ed25519_verify(sig, payload, pubkey):
                    errors.append("signature: signature does not match payload or key")
                else:
                    rep["signature_valid"] = True

    return rep, not errors


def main():
    ap = argparse.ArgumentParser(
        description="Reference verifier for chronos.flight-bundle/v1 (L0-L3).")
    ap.add_argument("bundle", help="path to flight bundle JSON")
    key = ap.add_mutually_exclusive_group()
    key.add_argument("--pubkey", help="PKIX PEM Ed25519 public key file")
    key.add_argument("--pubkey-hex", help="raw 32-byte Ed25519 public key, hex")
    ap.add_argument("--json", action="store_true", help="emit machine-readable report")
    args = ap.parse_args()

    try:
        with open(args.bundle, "r", encoding="utf-8") as f:
            doc = f.read()
    except OSError as e:
        print("verify: cannot read bundle: %s" % e, file=sys.stderr)
        return 2

    pubkey = None
    try:
        if args.pubkey:
            pubkey = load_pubkey_pem(args.pubkey)
        elif args.pubkey_hex:
            pubkey = bytes.fromhex(args.pubkey_hex)
    except (OSError, JErr, ValueError) as e:
        print("verify: bad public key: %s" % e, file=sys.stderr)
        return 2

    rep, ok = inspect_bundle(doc, pubkey)
    if args.json:
        print(json.dumps(rep, indent=2))
    else:
        print("format_version : %s" % rep["format_version"])
        print("run_id         : %s" % rep["run_id"])
        print("events         : %d" % rep["events"])
        print("checksum       : %s" % ("OK" if rep["checksum_valid"] else "FAIL"))
        print("workflow_hash  : %s" % ("OK" if rep["workflow_hash_valid"] else "FAIL"))
        if rep["signature_checked"]:
            print("signature      : %s (signer %s)"
                  % ("OK" if rep["signature_valid"] else "FAIL", rep["signer_key_id"] or "?"))
        elif rep["signed"]:
            print("signature      : present, not checked (no --pubkey)")
        else:
            print("signature      : unsigned bundle")
        print("replay legality: not checked (L4 requires the Go toolchain)")
        for e in rep["errors"]:
            print("error: %s" % e, file=sys.stderr)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
