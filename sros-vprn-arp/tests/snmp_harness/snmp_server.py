"""Declarative SNMPv3 agent for custom integration tests.

SNMP is BER over UDP, so neither `FixtureServer` (HTTP) nor `GMPServer` (XML
over TLS) can drive an integration that speaks it. This module serves one or
more User-based Security Model agents (RFC 3414, authNoPriv) from a scenario
block, and records every request so the runner's `requests_include` matchers
work unchanged: a request is recorded with method "SNMP" and path set to
"<PDU> <context>", e.g. "GETBULK vprn100".

Modelled agent behaviour, in the order the real USM applies it:

  * Engine discovery: a request with an empty engine id draws an unauthenticated
    usmStatsUnknownEngineIDs Report carrying the engine id, boots and time.
  * Unknown user, missing auth flag and bad HMAC draw the matching USM Report.
  * A request outside the 150 second time window draws an authenticated
    usmStatsNotInTimeWindows Report with the agent's clock, which a client must
    adopt and retry. Set "start_out_of_window" to force one round of that.
  * An unknown context draws an snmpUnknownContexts Report (the SR OS behaviour
    for a VPRN the access group cannot see), or an authorizationError response
    when "unknown_context" is "authorization_error".
  * GETBULK replies are trimmed to whole varbinds within "max_reply_bytes"
    (default 1400, the SR OS default packet size). With "trim_partial_row" the
    agent drops one more varbind whenever the trimmed reply ends on a complete
    row, so a multi-column walk is guaranteed to see a partial final row and
    has to refetch it, which RFC 3416 4.2.3 allows an agent to do.

A context is a map of OID -> value. Values are typed objects
({"type": "string"|"int"|"hex"|"oid"|"ipaddress"|"counter32"|"gauge32"|
"timeticks"|"counter64", "value": ...}) or the shorthand of a bare string or
int. Because ARP tables are tedious to write as OIDs, a context may also carry
these shorthands, which expand to the standard tables the integration reads:

  "system":     {"name": "pe1", "descr": "TiMOS-C-22.10.R1 ...", "object_id": "1.3.6.1.4.1.6527.1.3.1"}
  "vrtrs":      [{"id": 1, "name": "Base", "type": 1, "service_id": 0}, ...]   TIMETRA-VRTR-MIB vRtrConfTable
  "interfaces": [{"ifindex": 3, "name": "to-cust-a", "mac": "00:..."}]       IF-MIB ifName + ifPhysAddress
  "arp":        [{"ifindex": 3, "ip": "10.1.0.5", "mac": "00:...", "type": 3}] IP-MIB ipNetToPhysicalTable
  "arp_media":  [{"ifindex": 3, "ip": "10.1.0.5", "mac": "00:...", "type": 3}] IP-MIB ipNetToMediaTable (legacy)
  "arp_range":  [{"ifindex": 3, "start_ip": "10.1.5.1", "count": 120, "mac_prefix": "00:50:56:cc:00"}]
                 expands to count consecutive ipNetToPhysicalTable rows whose MAC
                 ends in the row number, for walks that span many GETBULK pages

Scenario shape:

  "snmp": {
    "engine_id": "80000bbe03001122334455",
    "users": [{"name": "runzero", "auth": "sha1", "password": "fixture-pass"}],
    "contexts": {"": {...}, "vprn100": {...}}
  }

or, for several routers, "snmp": {"agents": [{...}, {...}]}. The runner expands
$SNMP_HOST / $SNMP_PORT for the first agent and $SNMP_PORT_2, $SNMP_PORT_3 ...
for the rest.
"""

import hashlib
import hmac
import ipaddress
import socket
import threading
import time

TAG_INTEGER = 0x02
TAG_OCTET_STRING = 0x04
TAG_NULL = 0x05
TAG_OID = 0x06
TAG_SEQUENCE = 0x30
TAG_IPADDRESS = 0x40
TAG_COUNTER32 = 0x41
TAG_GAUGE32 = 0x42
TAG_TIMETICKS = 0x43
TAG_COUNTER64 = 0x46
TAG_NO_SUCH_OBJECT = 0x80
TAG_NO_SUCH_INSTANCE = 0x81
TAG_END_OF_MIB_VIEW = 0x82
PDU_GET = 0xA0
PDU_GET_NEXT = 0xA1
PDU_RESPONSE = 0xA2
PDU_GET_BULK = 0xA5
PDU_REPORT = 0xA8

PDU_NAMES = {PDU_GET: "GET", PDU_GET_NEXT: "GETNEXT", PDU_GET_BULK: "GETBULK"}

REPORT_UNSUPPORTED_LEVEL = "1.3.6.1.6.3.15.1.1.1.0"
REPORT_NOT_IN_TIME_WINDOW = "1.3.6.1.6.3.15.1.1.2.0"
REPORT_UNKNOWN_USER = "1.3.6.1.6.3.15.1.1.3.0"
REPORT_UNKNOWN_ENGINE = "1.3.6.1.6.3.15.1.1.4.0"
REPORT_WRONG_DIGEST = "1.3.6.1.6.3.15.1.1.5.0"
REPORT_UNKNOWN_CONTEXT = "1.3.6.1.6.3.12.1.5.0"

ERR_TOO_BIG = 1
ERR_AUTHORIZATION = 16

TIME_WINDOW = 150

AUTH = {
    "md5": (hashlib.md5, 12),
    "sha1": (hashlib.sha1, 12),
    "sha": (hashlib.sha1, 12),
    "sha256": (hashlib.sha256, 24),
}

OID_SYS_DESCR = "1.3.6.1.2.1.1.1.0"
OID_SYS_OBJECT_ID = "1.3.6.1.2.1.1.2.0"
OID_SYS_NAME = "1.3.6.1.2.1.1.5.0"
OID_IF_DESCR = "1.3.6.1.2.1.2.2.1.2"
OID_IF_PHYS_ADDRESS = "1.3.6.1.2.1.2.2.1.6"
OID_IF_NAME = "1.3.6.1.2.1.31.1.1.1.1"
OID_NET_TO_MEDIA_PHYS = "1.3.6.1.2.1.4.22.1.2"
OID_NET_TO_MEDIA_TYPE = "1.3.6.1.2.1.4.22.1.4"
OID_NET_TO_PHYSICAL_PHYS = "1.3.6.1.2.1.4.35.1.4"
OID_NET_TO_PHYSICAL_TYPE = "1.3.6.1.2.1.4.35.1.6"
OID_VRTR_NAME = "1.3.6.1.4.1.6527.3.1.2.3.1.1.4"
OID_VRTR_TYPE = "1.3.6.1.4.1.6527.3.1.2.3.1.1.28"
OID_VRTR_SERVICE_ID = "1.3.6.1.4.1.6527.3.1.2.3.1.1.29"


# --------------------------------------------------------------------------
# BER
# --------------------------------------------------------------------------

def _length(n):
    if n < 0x80:
        return bytes([n])
    out = []
    while n:
        out.insert(0, n & 0xff)
        n >>= 8
    return bytes([0x80 | len(out)]) + bytes(out)


def tlv(tag, body):
    return bytes([tag]) + _length(len(body)) + body


def enc_int(value, tag=TAG_INTEGER):
    if value == 0:
        return tlv(tag, b"\x00")
    out = []
    n = value
    if n > 0:
        while n:
            out.insert(0, n & 0xff)
            n >>= 8
        if out[0] & 0x80:
            out.insert(0, 0)
    else:
        size = 1
        while value < -(1 << (8 * size - 1)):
            size += 1
        n = (1 << (8 * size)) + value
        for _ in range(size):
            out.insert(0, n & 0xff)
            n >>= 8
    return tlv(tag, bytes(out))


def enc_uint(value, tag):
    out = []
    n = value
    while n:
        out.insert(0, n & 0xff)
        n >>= 8
    if not out or out[0] & 0x80:
        out.insert(0, 0)
    return tlv(tag, bytes(out))


def enc_octets(value):
    if isinstance(value, str):
        value = value.encode()
    return tlv(TAG_OCTET_STRING, bytes(value))


def _base128(n):
    out = [n & 0x7f]
    n >>= 7
    while n:
        out.insert(0, 0x80 | (n & 0x7f))
        n >>= 7
    return bytes(out)


def enc_oid(parts):
    if isinstance(parts, str):
        parts = oid_tuple(parts)
    body = _base128(40 * parts[0] + parts[1])
    for sub in parts[2:]:
        body += _base128(sub)
    return tlv(TAG_OID, body)


def oid_tuple(text):
    return tuple(int(p) for p in str(text).split(".") if p != "")


def oid_text(parts):
    return ".".join(str(p) for p in parts)


def read_tlv(data, pos, end):
    if pos + 2 > end:
        raise ValueError("truncated")
    tag = data[pos]
    length = data[pos + 1]
    header = 2
    if length & 0x80:
        count = length & 0x7f
        length = int.from_bytes(data[pos + 2:pos + 2 + count], "big")
        header = 2 + count
    start = pos + header
    stop = start + length
    if stop > end:
        raise ValueError("truncated value")
    return tag, start, stop


def read_int(data, start, stop):
    return int.from_bytes(data[start:stop], "big", signed=True) if stop > start else 0


def read_oid(data, start, stop):
    subids = []
    n = 0
    for b in data[start:stop]:
        n = (n << 7) | (b & 0x7f)
        if not b & 0x80:
            subids.append(n)
            n = 0
    if not subids:
        return ()
    first = subids[0]
    if first < 40:
        head = [0, first]
    elif first < 80:
        head = [1, first - 40]
    else:
        head = [2, first - 80]
    return tuple(head + subids[1:])


def read_seq_items(data, start, stop):
    """Yield (tag, vstart, vstop) for each TLV inside a constructed value."""
    pos = start
    while pos < stop:
        tag, vstart, vstop = read_tlv(data, pos, stop)
        yield tag, vstart, vstop
        pos = vstop


def encode_value(spec):
    """Encode a scenario value. Bare str/int are shorthand for string/int."""
    if isinstance(spec, bool):
        return enc_int(1 if spec else 2)
    if isinstance(spec, int):
        return enc_int(spec)
    if isinstance(spec, str):
        return enc_octets(spec)
    kind = spec.get("type", "string")
    value = spec.get("value")
    if kind == "int":
        return enc_int(int(value))
    if kind == "string":
        return enc_octets(str(value))
    if kind == "hex":
        return enc_octets(bytes.fromhex(str(value).replace(":", "").replace("-", "")))
    if kind == "oid":
        return enc_oid(value)
    if kind == "ipaddress":
        return tlv(TAG_IPADDRESS, ipaddress.ip_address(value).packed)
    if kind == "counter32":
        return enc_uint(int(value), TAG_COUNTER32)
    if kind == "gauge32":
        return enc_uint(int(value), TAG_GAUGE32)
    if kind == "timeticks":
        return enc_uint(int(value), TAG_TIMETICKS)
    if kind == "counter64":
        return enc_uint(int(value), TAG_COUNTER64)
    raise ValueError("unsupported fixture value type %r" % kind)


# --------------------------------------------------------------------------
# Table shorthands
# --------------------------------------------------------------------------

def _mac_hex(mac):
    return {"type": "hex", "value": mac.replace(":", "").replace("-", "").replace(".", "")}


def _inet_index(ip):
    addr = ipaddress.ip_address(ip)
    kind = 1 if addr.version == 4 else 2
    packed = addr.packed
    return "%d.%d.%s" % (kind, len(packed), ".".join(str(b) for b in packed))


def expand_context(spec):
    """Turn a context spec (raw oids plus shorthands) into {oid: value}."""
    table = dict(spec.get("oids", {}))
    system = spec.get("system")
    if system:
        if system.get("descr") is not None:
            table[OID_SYS_DESCR] = system["descr"]
        if system.get("object_id"):
            table[OID_SYS_OBJECT_ID] = {"type": "oid", "value": system["object_id"]}
        if system.get("name") is not None:
            table[OID_SYS_NAME] = system["name"]
    for row in spec.get("vrtrs", []):
        rid = int(row["id"])
        table["%s.%d" % (OID_VRTR_NAME, rid)] = row.get("name", "")
        table["%s.%d" % (OID_VRTR_TYPE, rid)] = int(row.get("type", 2))
        table["%s.%d" % (OID_VRTR_SERVICE_ID, rid)] = int(row.get("service_id", 0))
    for row in spec.get("interfaces", []):
        idx = int(row["ifindex"])
        if row.get("name") is not None:
            table["%s.%d" % (OID_IF_NAME, idx)] = row["name"]
        if row.get("descr") is not None:
            table["%s.%d" % (OID_IF_DESCR, idx)] = row["descr"]
        if row.get("mac"):
            table["%s.%d" % (OID_IF_PHYS_ADDRESS, idx)] = _mac_hex(row["mac"])
    for row in spec.get("arp", []):
        suffix = "%d.%s" % (int(row["ifindex"]), _inet_index(row["ip"]))
        mac = row.get("mac", "")
        table["%s.%s" % (OID_NET_TO_PHYSICAL_PHYS, suffix)] = _mac_hex(mac) if mac else {"type": "hex", "value": ""}
        table["%s.%s" % (OID_NET_TO_PHYSICAL_TYPE, suffix)] = int(row.get("type", 3))
    for block in spec.get("arp_range", []):
        start = ipaddress.ip_address(block["start_ip"])
        prefix = block["mac_prefix"].replace(":", "")
        for n in range(int(block["count"])):
            ip = start + n
            suffix = "%d.%s" % (int(block["ifindex"]), _inet_index(str(ip)))
            table["%s.%s" % (OID_NET_TO_PHYSICAL_PHYS, suffix)] = {"type": "hex", "value": prefix + "%02x" % (n % 256)}
            table["%s.%s" % (OID_NET_TO_PHYSICAL_TYPE, suffix)] = int(block.get("type", 3))
    for row in spec.get("arp_media", []):
        suffix = "%d.%s" % (int(row["ifindex"]), row["ip"])
        mac = row.get("mac", "")
        table["%s.%s" % (OID_NET_TO_MEDIA_PHYS, suffix)] = _mac_hex(mac) if mac else {"type": "hex", "value": ""}
        table["%s.%s" % (OID_NET_TO_MEDIA_TYPE, suffix)] = int(row.get("type", 3))
    return table


class MIBView(object):
    """One context's OID table, sorted for GETNEXT/GETBULK."""

    def __init__(self, table):
        self.values = {}
        for oid, value in table.items():
            self.values[oid_tuple(oid)] = encode_value(value)
        self.order = sorted(self.values)

    def get(self, oid):
        if oid in self.values:
            return oid, self.values[oid]
        # noSuchObject when nothing lives under the OID at all, noSuchInstance
        # when the column exists but not that row.
        for known in self.order:
            if known[:len(oid)] == oid:
                return oid, tlv(TAG_NO_SUCH_INSTANCE, b"")
        return oid, tlv(TAG_NO_SUCH_OBJECT, b"")

    def next(self, oid):
        for known in self.order:
            if known > oid:
                return known, self.values[known]
        return oid, tlv(TAG_END_OF_MIB_VIEW, b"")


# --------------------------------------------------------------------------
# Agent
# --------------------------------------------------------------------------

class SNMPAgent(object):
    def __init__(self, spec, record):
        self.spec = spec
        self.record = record
        self.engine_id = bytes.fromhex(spec.get("engine_id", "80000bbe03001122334455"))
        self.boots = int(spec.get("boots", 3))
        self.time_base = int(spec.get("time", 90000))
        self.started = time.monotonic()
        self.users = {}
        for user in spec.get("users", []):
            proto = user.get("auth", "sha1").lower()
            if proto not in AUTH:
                raise ValueError("unsupported fixture auth protocol %r" % proto)
            self.users[user["name"]] = (proto, user["password"])
        self.contexts = {name: MIBView(expand_context(ctx)) for name, ctx in spec.get("contexts", {}).items()}
        self.max_reply_bytes = int(spec.get("max_reply_bytes", 1400))
        self.drop_all = bool(spec.get("drop_all", False))
        self.drop_first = int(spec.get("drop_first", 0))
        self.unknown_context = spec.get("unknown_context", "report")
        self.trim_partial_row = bool(spec.get("trim_partial_row", False))
        # When set, the first authenticated request is answered with a
        # notInTimeWindows report even though its clock may be fine, which
        # proves the client adopts the agent's boots/time and retries.
        self.force_time_reports = 1 if spec.get("start_out_of_window") else 0
        self.seen = 0
        self.key_cache = {}
        self._sock = None
        self._thread = None
        self._stop = False

    # -- USM ----------------------------------------------------------------

    def engine_time(self):
        return self.time_base + int(time.monotonic() - self.started)

    def localized_key(self, proto, password):
        cache = (proto, password)
        if cache not in self.key_cache:
            hashfn = AUTH[proto][0]
            expanded = (password.encode() * (1048576 // len(password) + 1))[:1048576]
            ku = hashfn(expanded).digest()
            self.key_cache[cache] = hashfn(ku + self.engine_id + ku).digest()
        return self.key_cache[cache]

    def mac(self, proto, password, message):
        hashfn, size = AUTH[proto]
        return hmac.new(self.localized_key(proto, password), message, hashfn).digest()[:size]

    # -- message handling ---------------------------------------------------

    def handle(self, data):
        """Return the reply bytes for one request, or None to stay silent."""
        self.seen += 1
        if self.drop_all or self.seen <= self.drop_first:
            self.record({"method": "SNMP", "path": "DROPPED", "query": "", "body": "", "headers": {}})
            return None
        try:
            req = self.parse(data)
        except (ValueError, IndexError):
            return None
        if req["security_model"] != 3 or req["version"] != 3:
            return None

        if not req["engine_id"]:
            self.record_request(req, "DISCOVERY")
            return self.report(req, REPORT_UNKNOWN_ENGINE, auth=None)

        user = req["user"].decode("latin-1")
        if user not in self.users:
            self.record_request(req, "UNKNOWN-USER")
            return self.report(req, REPORT_UNKNOWN_USER, auth=None)
        proto, password = self.users[user]
        if not req["flags"] & 0x01:
            self.record_request(req, "NOAUTH")
            return self.report(req, REPORT_UNSUPPORTED_LEVEL, auth=None)
        off, size = req["auth_offset"], len(req["auth_params"])
        zeroed = data[:off] + b"\x00" * size + data[off + size:]
        if size != AUTH[proto][1] or not hmac.compare_digest(self.mac(proto, password, zeroed), req["auth_params"]):
            self.record_request(req, "BAD-DIGEST")
            return self.report(req, REPORT_WRONG_DIGEST, auth=None)
        auth = (proto, password, user)

        if req["engine_id"] != self.engine_id:
            self.record_request(req, "WRONG-ENGINE")
            return self.report(req, REPORT_UNKNOWN_ENGINE, auth=None)
        if (req["boots"] != self.boots or abs(req["time"] - self.engine_time()) > TIME_WINDOW
                or self.force_time_reports > 0):
            if self.force_time_reports > 0:
                self.force_time_reports -= 1
            self.record_request(req, "TIME-WINDOW")
            return self.report(req, REPORT_NOT_IN_TIME_WINDOW, auth=auth)

        pdu_name = PDU_NAMES.get(req["pdu_type"], "PDU-%02x" % req["pdu_type"])
        self.record_request(req, pdu_name)
        view = self.contexts.get(req["context"])
        if view is None:
            if self.unknown_context == "authorization_error":
                return self.respond(req, auth, ERR_AUTHORIZATION, 1, [(oid, tlv(TAG_NULL, b"")) for oid, _ in req["varbinds"]])
            return self.report(req, REPORT_UNKNOWN_CONTEXT, auth=auth)

        if req["pdu_type"] == PDU_GET:
            results = [view.get(oid) for oid, _ in req["varbinds"]]
        elif req["pdu_type"] == PDU_GET_NEXT:
            results = [view.next(oid) for oid, _ in req["varbinds"]]
        elif req["pdu_type"] == PDU_GET_BULK:
            results = self.bulk(view, req)
        else:
            return None
        return self.respond(req, auth, 0, 0, results)

    def bulk(self, view, req):
        non_repeaters = max(0, req["error_status"])
        max_reps = max(0, req["error_index"])
        names = [oid for oid, _ in req["varbinds"]]
        results = []
        for oid in names[:non_repeaters]:
            results.append(view.next(oid))
        repeaters = names[non_repeaters:]
        cursors = list(repeaters)
        for _ in range(max_reps):
            row = []
            for i, oid in enumerate(cursors):
                nxt = view.next(oid)
                row.append(nxt)
                cursors[i] = nxt[0]
            results.extend(row)
            if all(r[1][0] == TAG_END_OF_MIB_VIEW for r in row):
                break
        # Trim whole varbinds from the end until the reply fits the packet
        # size, exactly as RFC 3416 4.2.3 allows. This can split a row.
        trimmed = False
        while len(results) > 1 and self.reply_size(results) > self.max_reply_bytes:
            results.pop()
            trimmed = True
        if trimmed and self.trim_partial_row and len(repeaters) > 1:
            kept = len(results) - non_repeaters
            if kept % len(repeaters) == 0 and kept > len(repeaters):
                results.pop()
        return results

    def reply_size(self, results):
        return len(self.varbind_list(results)) + 200

    # -- encoding -----------------------------------------------------------

    @staticmethod
    def varbind_list(results):
        body = b""
        for oid, encoded in results:
            body += tlv(TAG_SEQUENCE, enc_oid(oid) + encoded)
        return tlv(TAG_SEQUENCE, body)

    def respond(self, req, auth, error_status, error_index, results):
        pdu = tlv(PDU_RESPONSE, enc_int(req["request_id"]) + enc_int(error_status) + enc_int(error_index) + self.varbind_list(results))
        return self.envelope(req, pdu, auth, req["context"])

    def report(self, req, oid, auth):
        counter = enc_uint(1, TAG_COUNTER32)
        pdu = tlv(PDU_REPORT, enc_int(req["request_id"]) + enc_int(0) + enc_int(0) + self.varbind_list([(oid_tuple(oid), counter)]))
        return self.envelope(req, pdu, auth, "")

    def envelope(self, req, pdu, auth, context):
        flags = 0x01 if auth else 0x00
        header = tlv(TAG_SEQUENCE, enc_int(req["msg_id"]) + enc_int(65507) + enc_octets(bytes([flags])) + enc_int(3))
        user = auth[2].encode() if auth else b""
        size = AUTH[auth[0]][1] if auth else 0
        usm_head = enc_octets(self.engine_id) + enc_int(self.boots) + enc_int(self.engine_time()) + enc_octets(user)
        usm_body = usm_head + enc_octets(b"\x00" * size) + enc_octets(b"")
        usm_seq = tlv(TAG_SEQUENCE, usm_body)
        security = enc_octets(usm_seq)
        scoped = tlv(TAG_SEQUENCE, enc_octets(self.engine_id) + enc_octets(context) + pdu)
        body = enc_int(3) + header + security + scoped
        message = tlv(TAG_SEQUENCE, body)
        if not auth:
            return message
        offset = (1 + len(_length(len(body))) + len(enc_int(3)) + len(header)
                  + 1 + len(_length(len(usm_seq))) + 1 + len(_length(len(usm_body)))
                  + len(usm_head) + 2)
        digest = self.mac(auth[0], auth[1], message)
        return message[:offset] + digest + message[offset + size:]

    # -- decoding -----------------------------------------------------------

    def parse(self, data):
        end = len(data)
        tag, pos, end = read_tlv(data, 0, end)
        if tag != TAG_SEQUENCE:
            raise ValueError("not a sequence")
        req = {}
        tag, s, e = read_tlv(data, pos, end)
        req["version"] = read_int(data, s, e)
        tag, hs, he = read_tlv(data, e, end)
        fields = list(read_seq_items(data, hs, he))
        req["msg_id"] = read_int(data, fields[0][1], fields[0][2])
        req["flags"] = data[fields[2][1]] if fields[2][2] > fields[2][1] else 0
        req["security_model"] = read_int(data, fields[3][1], fields[3][2])
        tag, ss, se = read_tlv(data, he, end)
        tag, us, ue = read_tlv(data, ss, se)
        ufields = list(read_seq_items(data, us, ue))
        req["engine_id"] = bytes(data[ufields[0][1]:ufields[0][2]])
        req["boots"] = read_int(data, ufields[1][1], ufields[1][2])
        req["time"] = read_int(data, ufields[2][1], ufields[2][2])
        req["user"] = bytes(data[ufields[3][1]:ufields[3][2]])
        req["auth_params"] = bytes(data[ufields[4][1]:ufields[4][2]])
        req["auth_offset"] = ufields[4][1]
        tag, ps, pe = read_tlv(data, se, end)
        if tag != TAG_SEQUENCE:
            raise ValueError("encrypted scoped pdu")
        items = list(read_seq_items(data, ps, pe))
        req["context"] = bytes(data[items[1][1]:items[1][2]]).decode("latin-1")
        req["pdu_type"] = items[2][0]
        pfields = list(read_seq_items(data, items[2][1], items[2][2]))
        req["request_id"] = read_int(data, pfields[0][1], pfields[0][2])
        req["error_status"] = read_int(data, pfields[1][1], pfields[1][2])
        req["error_index"] = read_int(data, pfields[2][1], pfields[2][2])
        varbinds = []
        if len(pfields) > 3:
            for _, vs, ve in read_seq_items(data, pfields[3][1], pfields[3][2]):
                parts = list(read_seq_items(data, vs, ve))
                varbinds.append((read_oid(data, parts[0][1], parts[0][2]), parts[1][0]))
        req["varbinds"] = varbinds
        return req

    def record_request(self, req, kind):
        first = oid_text(req["varbinds"][0][0]) if req["varbinds"] else ""
        self.record({
            "method": "SNMP",
            "path": "%s %s" % (kind, req["context"]) if req["context"] else kind,
            "query": "",
            "body": first,
            "headers": {"user": req["user"].decode("latin-1")},
        })

    # -- socket -------------------------------------------------------------

    def start(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.settimeout(0.5)
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        return "127.0.0.1", self._sock.getsockname()[1]

    def _loop(self):
        while not self._stop:
            try:
                data, peer = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                reply = self.handle(data)
            except Exception as exc:  # a fixture bug must surface, not hang the client
                self.record({"method": "SNMP", "path": "FIXTURE-ERROR", "query": "", "body": repr(exc), "headers": {}})
                continue
            if reply:
                try:
                    self._sock.sendto(reply, peer)
                except OSError:
                    return

    def stop(self):
        self._stop = True
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass


class SNMPServer(object):
    """One or more agents from a scenario's `snmp` block, with a shared log."""

    def __init__(self, spec, basedir=None):
        self.requests = []
        self.lock = threading.Lock()
        specs = spec.get("agents") or [spec]
        self.agents = [SNMPAgent(s, self._record) for s in specs]

    def _record(self, entry):
        with self.lock:
            self.requests.append(entry)

    def start(self):
        """Start every agent; returns [(host, port), ...] in scenario order."""
        return [agent.start() for agent in self.agents]

    def stop(self):
        for agent in self.agents:
            agent.stop()

    def snapshot(self):
        with self.lock:
            return list(self.requests)
