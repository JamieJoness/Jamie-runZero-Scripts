# This is a runZero Custom Integration, please see https://github.com/runZeroInc/runzero-custom-integrations for details.

CONFIG = {
    "id": "runzero-nutanix-prism-central-v4",
    "name": "Nutanix Prism Central (v4 API)",
    "type": "inbound",
    "description": "Imports AHV guest VMs and hypervisor hosts from Nutanix Prism Central through the v4 REST API (vmm, clustermgmt and prism namespaces), for every cluster Prism Central manages. Replaces the Prism Element v2.0 based Nutanix Prism integration.",
    "version": "1",
    "maturity": "alpha",
    "minVersion": "5.1.260818.0",
    # Bound for every paged walk. At the 100-row maximum $limit this allows
    # 100,000 records per listing; a walk that needs more raises rather than
    # returning a truncated inventory.
    "maxPages": 1000,
    # No integration-wide matchBehavior: hypervisor hosts keep the default,
    # with every break flag on. Their management address is static and their
    # name is the cluster-assigned node name AHV also reports as its hostname,
    # so there is no churn to defend against, and the neighbours a host could
    # be confused with (its own Controller VM and its BMC, on the same subnet)
    # are exactly what a disagreeing MAC or hostname should be able to veto.
    "assetTypeBehavior": {
        # A guest's address is learned by the hypervisor, absent while the
        # guest is off and stale between polls, and its name is the Prism
        # label rather than the guest's own hostname. Neither disagreement is
        # evidence of a different machine. mac-break stays on: the virtual MAC
        # is the one strong, stable signal a guest record carries.
        "vm": "no-ip-break no-name-break",
        # The Controller VM record is built from the host record, so it has no
        # MAC and no guest hostname, only the CVM's external address. The
        # address is static, but the name is synthesised, so it must not veto.
        "cvm": "no-name-break",
    },
    "params": [
        {
            "key": "url",
            "label": "Prism Central URL",
            "type": "url",
            "required": True,
            "placeholder": "https://prism-central.example.com:9440",
            "description": "Base URL of Prism Central, including the port (9440). Use the Prism Central virtual IP or FQDN on a scale-out deployment.",
        },
        {
            "key": "username",
            "label": "Username",
            "type": "string",
            "required": True,
            "description": "Prism Central user with read access to VMs, clusters, hosts and categories. The built-in Prism Viewer role is sufficient; this integration only issues GET requests.",
        },
        {
            "key": "password",
            "label": "Password",
            "type": "secret",
            "required": True,
            "description": "Password for the Prism Central user.",
        },
        {
            "key": "import_vms",
            "label": "Import guest VMs",
            "type": "bool",
            "required": False,
            "default": True,
            "description": "Import AHV guest VMs from the vmm API.",
        },
        {
            "key": "import_esxi_vms",
            "label": "Import ESXi guest VMs",
            "type": "bool",
            "required": False,
            "default": True,
            "description": "Also import guest VMs on ESXi-backed clusters from the vmm ESXi API. A failure here is logged and does not fail the task.",
        },
        {
            "key": "import_hosts",
            "label": "Import hypervisor hosts",
            "type": "bool",
            "required": False,
            "default": True,
            "description": "Import the hypervisor hosts of every managed cluster from the clustermgmt API.",
        },
        {
            "key": "import_host_nics",
            "label": "Read host NIC MAC addresses",
            "type": "bool",
            "required": False,
            "default": True,
            "description": "Read each host's physical NICs so host assets carry their MAC addresses. Costs one paged request per host.",
        },
        {
            "key": "import_cvms",
            "label": "Import Controller VMs",
            "type": "bool",
            "required": False,
            "default": False,
            "description": "Also import each node's Controller VM (CVM) as its own asset, built from the CVM address on the host record. Off by default because the Prism Element integration this replaces never created CVM assets.",
        },
        {
            "key": "categories_as_tags",
            "label": "Import categories as tags",
            "type": "bool",
            "required": False,
            "default": True,
            "description": "Resolve each VM's Prism Central categories and add them as key=value tags. The v4 host model carries no categories.",
        },
        {
            "key": "page_size",
            "label": "Records per page",
            "type": "int",
            "required": False,
            "default": 100,
            "min": 1,
            "max": 100,
            "description": "Value sent as $limit on every list call. The v4 list APIs accept 1 to 100.",
        },
    ],
    "includes": {
        "tls_": OPTIONS_TLS,
        "http_": OPTIONS_HTTP,
    },
}

load("runzero.types", "ImportAsset", "to_custom_attributes")
load("net", "routable_ip", "network_interface", "clean_hostnames")
load("http", "get_json", "basic")
load("kwargs", "require", "get_url_base", "get_http_options", "get_string", "get_int", "get_bool")
load("time", "now", "parse_ts")
load("coerce", "as_text", "as_list", "as_int", "dicts")

# Asset ids keep the scheme of the Prism Element v2.0 integration this replaces
# (nutanix:<cluster-uuid>:<kind>:<uuid>). The v4 extId is expected to be the
# same UUID the v2.0 API called uuid, which would let an existing custom
# integration switch scripts in place without duplicating assets. Nutanix does
# not state this, so confirm it on the first run (see README, Asset identity).
VENDOR = "nutanix"
LOG = "nutanix-pc-v4"
ATTR_PREFIX = "nutanix"
ATTR_SEPARATOR = "_"

API_VERSION = "v4.0"
CLUSTERS_PATH = "/api/clustermgmt/" + API_VERSION + "/config/clusters"
HOSTS_PATH = "/api/clustermgmt/" + API_VERSION + "/config/hosts"
HOST_NICS_PATH = "/api/clustermgmt/" + API_VERSION + "/config/clusters/{}/hosts/{}/host-nics"
VMS_PATH = "/api/vmm/" + API_VERSION + "/ahv/config/vms"
ESXI_VMS_PATH = "/api/vmm/" + API_VERSION + "/esxi/config/vms"
CATEGORIES_PATH = "/api/prism/" + API_VERSION + "/config/categories"

DEFAULT_PAGE_SIZE = 100
MAX_PAGE_SIZE = 100
MAX_INTERFACES = 99
MAX_TAGS = 200
DIGITS = "0123456789"

# clusterFunction value that marks the Prism Central instance itself, which the
# clusters list returns beside the AOS clusters it manages.
PRISM_CENTRAL_FUNCTION = "PRISM_CENTRAL"

HYPERVISOR_NAMES = {
    "AHV": "Nutanix AHV",
    "ESX": "VMware ESXi",
    "HYPERV": "Microsoft Hyper-V",
    "XEN": "Citrix XenServer",
}

# ---------------------------------------------------------------------------
# Small helpers.
# ---------------------------------------------------------------------------

def _dig(record, *path):
    """Walk nested dicts by key, returning None as soon as a step is missing."""
    current = record
    for key in path:
        if type(current) != "dict":
            return None
        current = current.get(key)
    return current

def _ip_value(address):
    """Read an IPAddress object ({ipv4: {value}, ipv6: {value}}) or a bare
    IPv4Address/IPv6Address object ({value}) into a list of address strings."""
    if type(address) == "string":
        return [address.strip()] if address.strip() else []
    if type(address) != "dict":
        return []
    out = []
    if "value" in address:
        out.append(as_text(address.get("value")))
    for family in ["ipv4", "ipv6"]:
        inner = address.get(family)
        if type(inner) == "dict":
            out.append(as_text(inner.get("value")))
    return [a for a in out if a]

def _routable(values):
    """Routable, de-duplicated addresses. Loopback, link-local and unspecified
    addresses identify nothing and are dropped."""
    kept = []
    seen = {}
    for value in values:
        canonical = routable_ip(value)
        if not canonical or canonical in seen:
            continue
        seen[canonical] = True
        kept.append(canonical)
    return kept

def _tag_text(value):
    """Tags are key=value with no whitespace; squeeze anything else to _."""
    return "_".join(as_text(value).split())

def _auth_failure(err):
    return err.startswith("status 401") or err.startswith("status 403")

def _boot_time(usecs_value):
    """bootTimeUsecs is MICROseconds since the epoch. parse_ts clamps a future
    value to now, because an ImportAsset with a future timestamp is rejected
    whole, and returns None for a zero or malformed value."""
    parsed = parse_ts(usecs_value, unit="us")
    if parsed == None:
        return ""
    return parsed.format("2006-01-02T15:04:05Z07:00")

# ---------------------------------------------------------------------------
# v4 list paging.
# ---------------------------------------------------------------------------

def walk(ctx, path, label, handle=None):
    """Read every page of a v4 list endpoint, handing each page to handle().

    v4 lists page with $page (0-based) and $limit, and wrap the rows in
    {"data": [...], "metadata": {"totalAvailableResults": N, ...}}. The query
    string is written out by hand so the parameter names keep their literal
    "$"; get_json's params= would send them as %24page, which is equivalent on
    the wire but harder to read in a request log next to the docs.

    Returns (rows, err). With handle, rows are streamed and not kept. An error
    is returned rather than raised so the caller can choose between failing
    and degrading; rows already handled stay handled.
    """
    rows = []
    seen = 0
    total = -1
    page = 0
    prev_signature = None
    guard = pager(LOG + "-" + label)
    while guard.next():
        url = "{}{}?$page={}&$limit={}".format(ctx["base_url"], path, page, ctx["page_size"])
        data, err = get_json(url, **ctx["http_options"])
        if err:
            return rows, "{} page {}: {}".format(label, page, err)
        if type(data) == "list" and not data:
            # Not a v4 shape, but unambiguous: nothing to read.
            break
        if type(data) != "dict":
            return rows, "{} page {}: response is not a JSON object".format(label, page)
        batch = data.get("data")
        if batch == None:
            # An empty result set omits data entirely.
            break
        if type(batch) != "list":
            return rows, "{} page {}: data is not a list".format(label, page)
        if not batch:
            break

        # A server that ignores $page answers every request with page 0, and
        # neither a short page nor an empty page would ever end the loop.
        first = batch[0] if type(batch[0]) == "dict" else {}
        signature = (len(batch), as_text(first.get("extId")))
        if signature == prev_signature:
            print("{}: {} listing repeated page {}; stopping to avoid re-reading it".format(LOG, label, page))
            break
        prev_signature = signature

        if total < 0:
            total = as_int(_dig(data, "metadata", "totalAvailableResults"), -1)
        if handle != None:
            handle(batch)
        else:
            rows.extend(batch)
        seen += len(batch)
        if total >= 0 and seen >= total:
            break
        if len(batch) < ctx["page_size"]:
            break
        page += 1
    return rows, None

# ---------------------------------------------------------------------------
# Clusters and categories (context, not assets).
# ---------------------------------------------------------------------------

def load_clusters(ctx):
    """Map cluster extId to its name, version and hypervisor types, and note
    which extId is Prism Central itself. Prism Central is a hard dependency:
    a refused credential shows up here first, so this is where it fails."""
    rows, err = walk(ctx, CLUSTERS_PATH, "clusters")
    if err:
        if _auth_failure(err.split(": ", 1)[-1]):
            fail("{}: Prism Central rejected the credential, check the username, password and role: {}".format(LOG, err))
        fail("{}: could not read the cluster list: {}".format(LOG, err))

    for record in rows:
        if type(record) != "dict":
            continue
        ext_id = as_text(record.get("extId"))
        if not ext_id:
            continue
        functions = [as_text(f) for f in as_list(_dig(record, "config", "clusterFunction"))]
        is_pc = PRISM_CENTRAL_FUNCTION in functions
        ctx["clusters"][ext_id] = {
            "name": as_text(record.get("name")) or ext_id,
            "version": as_text(_dig(record, "config", "buildInfo", "version")),
            "hypervisors": ",".join([as_text(h) for h in as_list(_dig(record, "config", "hypervisorTypes"))]),
            "is_pc": is_pc,
        }
    managed = len([c for c in ctx["clusters"].values() if not c["is_pc"]])
    print("{}: Prism Central manages {} clusters".format(LOG, managed))

def load_categories(ctx):
    """Map category extId to "key=value". Optional enrichment: a failure costs
    the tags, not the run."""
    rows, err = walk(ctx, CATEGORIES_PATH, "categories")
    if err:
        print("{}: could not read categories, assets will carry no category tags: {}".format(LOG, err))
    for record in rows:
        if type(record) != "dict":
            continue
        ext_id = as_text(record.get("extId"))
        key = _tag_text(record.get("key"))
        if not ext_id or not key:
            continue
        ctx["categories"][ext_id] = key + "=" + _tag_text(record.get("value"))
    print("{}: resolved {} categories".format(LOG, len(ctx["categories"])))

def category_tags(ctx, refs):
    """Turn a list of category references into key=value tags."""
    tags = []
    if not ctx["categories_as_tags"]:
        return tags
    for ref in as_list(refs):
        ext_id = as_text(ref.get("extId")) if type(ref) == "dict" else as_text(ref)
        tag = ctx["categories"].get(ext_id)
        if tag and tag not in tags:
            tags.append(tag)
        elif ext_id and not tag:
            ctx["stats"]["unresolved_categories"] += 1
    return tags

def cluster_info(ctx, cluster_ext_id):
    return ctx["clusters"].get(cluster_ext_id) or {"name": cluster_ext_id, "version": "", "hypervisors": "", "is_pc": False}

# ---------------------------------------------------------------------------
# VMs.
# ---------------------------------------------------------------------------

def _nic_parts(nic):
    """Return (mac, [addresses]) for one AHV VM NIC.

    v4.0 describes a NIC with backingInfo and networkInfo. v4.1 keeps both and
    adds nicBackingInfo and nicNetworkInfo (polymorphic, with a $objectType),
    which is also where v4.1 first publishes learned IPv6 addresses. Both
    shapes are read, so raising API_VERSION later needs no change here.
    """
    backings = [b for b in [nic.get("backingInfo"), nic.get("nicBackingInfo")] if type(b) == "dict"]
    networks = [n for n in [nic.get("networkInfo"), nic.get("nicNetworkInfo")] if type(n) == "dict"]

    mac = ""
    for backing in backings:
        mac = mac or as_text(backing.get("macAddress"))

    candidates = []
    for network in networks:
        # Learned addresses are what the hypervisor saw the guest use; the
        # configured address is what AHV IPAM assigned on a managed subnet.
        for learned in as_list(_dig(network, "ipv4Info", "learnedIpAddresses")):
            candidates.extend(_ip_value(learned))
        candidates.extend(_ip_value(_dig(network, "ipv4Config", "ipAddress")))
        for secondary in as_list(_dig(network, "ipv4Config", "secondaryIpAddressList")):
            candidates.extend(_ip_value(secondary))
        for learned in as_list(_dig(network, "ipv6Info", "learnedIpv6Addresses")):
            candidates.extend(_ip_value(learned))
    return mac, candidates

def _esxi_nic_parts(nic):
    """Return (mac, [addresses]) for one ESXi VM NIC. IPv4 entries are
    {value, prefixLength}; IPv6 entries are plain strings."""
    mac = as_text(_dig(nic, "backingInfo", "macAddress"))
    info = _dig(nic, "networkInfo", "ipAddressInfo")
    candidates = []
    for entry in as_list(_dig(info, "ipv4Addresses")) + as_list(_dig(info, "ipv6Addresses")):
        candidates.extend(_ip_value(entry))
    return mac, candidates

def build_vm_interfaces(record, parts):
    netifs = []
    macs = []
    for nic in as_list(record.get("nics")):
        if type(nic) != "dict":
            continue
        mac, candidates = parts(nic)
        ips = _routable(candidates)
        if not mac and not ips:
            continue
        iface = network_interface(mac=mac or None, ips=ips)
        if iface:
            netifs.append(iface)
            if mac:
                macs.append(mac)
    return netifs[:MAX_INTERFACES], macs

def build_vm_asset(ctx, record, hypervisor):
    """One guest VM. hypervisor is "ahv" or "esxi": the two v4 VM models share
    extId, name, powerState, cluster, host and categories, and differ in NIC
    layout, CPU fields and where the guest OS is reported."""
    if type(record) != "dict":
        ctx["stats"]["malformed"] += 1
        return None
    ext_id = as_text(record.get("extId"))
    cluster_id = as_text(_dig(record, "cluster", "extId"))
    name = as_text(record.get("name"))
    if not ext_id or not cluster_id:
        ctx["stats"]["malformed"] += 1
        print("{}: skipping VM with no extId or cluster: name={}".format(LOG, name))
        return None

    cluster = cluster_info(ctx, cluster_id)
    host_id = as_text(_dig(record, "host", "extId"))
    if hypervisor == "esxi":
        netifs, macs = build_vm_interfaces(record, _esxi_nic_parts)
        # guestOsName is what vCenter reports for the guest.
        guest_os = as_text(record.get("guestOsName"))
    else:
        netifs, macs = build_vm_interfaces(record, _nic_parts)
        # Only populated when Nutanix Guest Tools runs in the guest. v4.0 has
        # no fuller guest OS field (guestInfo.guestOsFullName is v4.2+).
        guest_os = as_text(_dig(record, "guestTools", "guestOsVersion"))
    power = as_text(record.get("powerState")).lower()

    cat_tags = category_tags(ctx, record.get("categories"))
    tags = [VENDOR, "vm", "cluster=" + _tag_text(cluster["name"])]
    if power:
        tags.append("power=" + power)
    tags.extend(cat_tags)

    attrs = {
        "asset_kind": "vm",
        "hypervisor": hypervisor,
        "uuid": ext_id,
        "name": name,
        "description": as_text(record.get("description")),
        "power_state": power,
        "cluster_name": cluster["name"],
        "cluster_scope_uuid": cluster_id,
        "host_uuid": host_id,
        "host_name": ctx["host_names"].get(host_id, ""),
        "machine_type": as_text(record.get("machineType")),
        "bios_uuid": as_text(record.get("biosUuid")),
        "memory_size_bytes": as_text(record.get("memorySizeBytes")),
        "num_sockets": as_text(record.get("numSockets")),
        "num_cpus": as_text(record.get("numCpus")),
        "num_cores_per_socket": as_text(record.get("numCoresPerSocket")),
        "num_threads_per_core": as_text(record.get("numThreadsPerCore")),
        "virtual_hardware_version": as_text(record.get("virtualHardwareVersion")),
        "guest_os": guest_os,
        "create_time": as_text(record.get("createTime")),
        "update_time": as_text(record.get("updateTime")),
        "nic_count": len(as_list(record.get("nics"))),
        "mac_addresses": ",".join(macs),
        "categories": ",".join(cat_tags),
    }

    asset = ImportAsset(
        # The id never contains the host the guest runs on: live migration
        # moves host.extId routinely and must not mint a second asset.
        id="{}:{}:vm:{}".format(VENDOR, cluster_id, ext_id),
        hostnames=clean_hostnames([name]),
        networkInterfaces=netifs,
        os=guest_os,
        manufacturer="Nutanix" if hypervisor == "ahv" else "VMware",
        deviceType="Virtual Machine",
        tags=tags[:MAX_TAGS],
        assetType="vm",
        customAttributes=to_custom_attributes({k: v for k, v in attrs.items() if v != ""}, prefix=ATTR_PREFIX, separator=ATTR_SEPARATOR),
    )
    asset.lastSeenTS = ctx["now"]
    return asset

def _report_once(ctx, asset):
    """Report an asset unless its id was already reported in this run. Offset
    paging over a list that changes mid-walk (a VM created or deleted between
    two page reads) can return the same row on two pages; the second copy is
    dropped rather than sent twice."""
    if asset == None:
        return 0
    if asset.id in ctx["reported_ids"]:
        ctx["stats"]["duplicates"] += 1
        return 0
    ctx["reported_ids"][asset.id] = True
    return report_asset(asset)

def import_vms(ctx, path, hypervisor):
    counter = {"reported": 0}

    def handle(batch):
        for record in batch:
            counter["reported"] += _report_once(ctx, build_vm_asset(ctx, record, hypervisor))

    _rows, err = walk(ctx, path, hypervisor + "-vms", handle)
    print("{}: reported {} {} guest VMs".format(LOG, counter["reported"], hypervisor.upper()))
    return counter["reported"], err

# ---------------------------------------------------------------------------
# Hosts.
# ---------------------------------------------------------------------------

def host_nics(ctx, cluster_id, host_id):
    """Physical NICs of one host as [(mac, [addresses], name)]. Optional
    enrichment: a failure costs this host its MACs, not the run."""
    if not ctx["import_host_nics"]:
        return []
    rows, err = walk(ctx, HOST_NICS_PATH.format(cluster_id, host_id), "host-nics")
    if err:
        ctx["stats"]["host_nic_failures"] += 1
        if ctx["stats"]["host_nic_failures"] <= 5:
            print("{}: could not read NICs of host {}: {}".format(LOG, host_id, err))
    out = []
    for nic in rows:
        if type(nic) != "dict":
            continue
        mac = as_text(nic.get("macAddress"))
        addrs = []
        for entry in as_list(nic.get("ipv4Addresses")) + as_list(nic.get("ipv6Addresses")):
            addrs.extend(_ip_value(entry))
        out.append((mac, addrs, as_text(nic.get("name"))))
    return out

def split_hypervisor(record):
    """Return (os, version) from hypervisor.type and hypervisor.fullName.
    fullName reads like "AHV 10.0.1" or "Nutanix 20230302.100173"; only a
    trailing token that starts with a digit is taken as the version."""
    hv_type = as_text(_dig(record, "hypervisor", "type"))
    full = as_text(_dig(record, "hypervisor", "fullName"))
    named = HYPERVISOR_NAMES.get(hv_type, "")
    if not full:
        return named or hv_type, ""
    parts = full.split(" ")
    tail = parts[-1] if len(parts) > 1 else ""
    if tail and tail[0] in DIGITS:
        return named or " ".join(parts[:-1]), tail
    return named or full, ""

def build_host_asset(ctx, record):
    if type(record) != "dict":
        ctx["stats"]["malformed"] += 1
        return None, None
    ext_id = as_text(record.get("extId"))
    cluster_id = as_text(_dig(record, "cluster", "uuid"))
    name = as_text(record.get("hostName"))
    if not ext_id or not cluster_id:
        ctx["stats"]["malformed"] += 1
        print("{}: skipping host with no extId or cluster: name={}".format(LOG, name))
        return None, None
    cluster = cluster_info(ctx, cluster_id)
    if not cluster["name"] or cluster["name"] == cluster_id:
        cluster["name"] = as_text(_dig(record, "cluster", "name")) or cluster_id

    # The host's own management address only. The Controller VM and IPMI
    # addresses on the same record belong to separate machines (the CVM
    # guest and the BMC) that runZero scans as their own assets.
    mgmt_ips = _routable(_ip_value(_dig(record, "hypervisor", "externalAddress")))
    netifs = []
    nic_names = []
    macs = []
    for mac, addrs, nic_name in host_nics(ctx, cluster_id, ext_id):
        ips = _routable(addrs)
        if not mac and not ips:
            continue
        iface = network_interface(mac=mac or None, ips=ips)
        if iface:
            netifs.append(iface)
            if mac:
                macs.append(mac)
            if nic_name:
                nic_names.append(nic_name)
    if mgmt_ips:
        iface = network_interface(ips=mgmt_ips)
        if iface:
            netifs.insert(0, iface)

    os_name, os_version = split_hypervisor(record)
    state = as_text(_dig(record, "hypervisor", "state"))
    tags = [VENDOR, "hypervisor", "cluster=" + _tag_text(cluster["name"])]
    if state:
        tags.append("state=" + _tag_text(state.lower()))

    cvm_ips = _routable(_ip_value(_dig(record, "controllerVm", "externalAddress")))
    ipmi_ips = _ip_value(_dig(record, "ipmi", "ip"))
    attrs = {
        "asset_kind": "host",
        "uuid": ext_id,
        "name": name,
        "cluster_name": cluster["name"],
        "cluster_scope_uuid": cluster_id,
        "cluster_version": cluster["version"],
        "host_type": as_text(record.get("hostType")),
        "hypervisor_type": as_text(_dig(record, "hypervisor", "type")),
        "hypervisor_full_name": as_text(_dig(record, "hypervisor", "fullName")),
        "hypervisor_state": state,
        "hypervisor_address": ",".join(mgmt_ips),
        "num_vms": as_text(_dig(record, "hypervisor", "numberOfVms")),
        "block_model": as_text(record.get("blockModel")),
        "block_serial": as_text(record.get("blockSerial")),
        "cpu_model": as_text(record.get("cpuModel")),
        "num_cpu_cores": as_text(record.get("numberOfCpuCores")),
        "num_cpu_sockets": as_text(record.get("numberOfCpuSockets")),
        "num_cpu_threads": as_text(record.get("numberOfCpuThreads")),
        "memory_size_bytes": as_text(record.get("memorySizeBytes")),
        "maintenance_state": as_text(record.get("maintenanceState")),
        "node_status": as_text(record.get("nodeStatus")),
        "is_degraded": as_text(record.get("isDegraded")),
        "is_secure_booted": as_text(record.get("isSecureBooted")),
        "reboot_pending": as_text(record.get("isRebootPending")),
        "boot_time_usecs": as_text(record.get("bootTimeUsecs")),
        "boot_time_normalized": _boot_time(record.get("bootTimeUsecs")),
        "controller_vm_address": ",".join(cvm_ips),
        "ipmi_address": ",".join(ipmi_ips),
        "nic_names": ",".join(nic_names),
        "mac_addresses": ",".join(macs),
        "addresses_not_imported": ",".join(cvm_ips + ipmi_ips),
    }

    asset = ImportAsset(
        id="{}:{}:host:{}".format(VENDOR, cluster_id, ext_id),
        hostnames=clean_hostnames([name]),
        networkInterfaces=netifs[:MAX_INTERFACES],
        os=os_name,
        osVersion=os_version,
        manufacturer="Nutanix",
        model=as_text(record.get("blockModel")),
        deviceType="Hypervisor",
        tags=tags[:MAX_TAGS],
        assetType="host",
        customAttributes=to_custom_attributes({k: v for k, v in attrs.items() if v != ""}, prefix=ATTR_PREFIX, separator=ATTR_SEPARATOR),
    )
    asset.lastSeenTS = ctx["now"]

    cvm = None
    if ctx["import_cvms"] and cvm_ips:
        cvm = build_cvm_asset(ctx, record, ext_id, cluster_id, cluster, name, cvm_ips)
    return asset, cvm

def build_cvm_asset(ctx, record, host_id, cluster_id, cluster, host_name, cvm_ips):
    """The Controller VM, as described by its host's record. It is keyed on
    the host extId because a node runs exactly one CVM, and the host record
    publishes no CVM identifier (controllerVm carries addresses only)."""
    attrs = {
        "asset_kind": "cvm",
        "host_uuid": host_id,
        "host_name": host_name,
        "cluster_name": cluster["name"],
        "cluster_scope_uuid": cluster_id,
        "cluster_version": cluster["version"],
        "nat_port": as_text(_dig(record, "controllerVm", "natPort")),
        "backplane_address": ",".join(_ip_value(_dig(record, "controllerVm", "backplaneAddress"))),
        "nat_ip": ",".join(_ip_value(_dig(record, "controllerVm", "natIp"))),
    }
    asset = ImportAsset(
        id="{}:{}:cvm:{}".format(VENDOR, cluster_id, host_id),
        hostnames=[],
        networkInterfaces=[network_interface(ips=cvm_ips)],
        os="Nutanix AOS",
        osVersion=cluster["version"],
        manufacturer="Nutanix",
        deviceType="Virtual Machine",
        tags=[VENDOR, "cvm", "cluster=" + _tag_text(cluster["name"])],
        assetType="cvm",
        customAttributes=to_custom_attributes({k: v for k, v in attrs.items() if v != ""}, prefix=ATTR_PREFIX, separator=ATTR_SEPARATOR),
    )
    asset.lastSeenTS = ctx["now"]
    return asset

def import_hosts(ctx):
    # The host list is read whole rather than streamed: each host needs its
    # own host-nics walk, and Starlark forbids calling walk() from inside a
    # walk() handler. It is bounded by node count (a few hundred at most), not
    # by guest count, and only the rows are held, not the built assets.
    rows, err = walk(ctx, HOSTS_PATH, "hosts")
    for record in dicts(rows):
        ext_id = as_text(record.get("extId"))
        if ext_id:
            # Read by the VM import, which runs after this, to name each
            # guest's current host.
            ctx["host_names"][ext_id] = as_text(record.get("hostName"))
    hosts = 0
    cvms = 0
    for record in rows:
        asset, cvm = build_host_asset(ctx, record)
        hosts += _report_once(ctx, asset)
        cvms += _report_once(ctx, cvm)
    print("{}: reported {} hypervisor hosts and {} Controller VMs".format(LOG, hosts, cvms))
    return hosts + cvms, err

# ---------------------------------------------------------------------------
# Entry point.
# ---------------------------------------------------------------------------

def main(**kwargs):
    require(kwargs, "url", "username", "password")
    base_url = get_url_base(kwargs)
    if not base_url:
        fail("{}: could not determine the Prism Central URL".format(LOG))

    page_size = get_int(kwargs, "page_size", default=DEFAULT_PAGE_SIZE)
    if page_size < 1 or page_size > MAX_PAGE_SIZE:
        page_size = DEFAULT_PAGE_SIZE

    ctx = {
        "base_url": base_url,
        "http_options": get_http_options(kwargs, headers={
            "Accept": "application/json",
            "Authorization": basic(get_string(kwargs, "username"), get_string(kwargs, "password")),
        }),
        "page_size": page_size,
        "now": now(),
        "import_host_nics": get_bool(kwargs, "import_host_nics", default=True),
        "import_cvms": get_bool(kwargs, "import_cvms", default=False),
        "categories_as_tags": get_bool(kwargs, "categories_as_tags", default=True),
        "clusters": {},
        "categories": {},
        "host_names": {},
        "reported_ids": {},
        "stats": {"malformed": 0, "duplicates": 0, "unresolved_categories": 0, "host_nic_failures": 0},
    }

    load_clusters(ctx)
    if ctx["categories_as_tags"]:
        load_categories(ctx)

    reported = 0
    errors = []
    if get_bool(kwargs, "import_hosts", default=True):
        count, err = import_hosts(ctx)
        reported += count
        if err:
            errors.append(err)
    if get_bool(kwargs, "import_vms", default=True):
        count, err = import_vms(ctx, VMS_PATH, "ahv")
        reported += count
        if err:
            errors.append(err)
    if get_bool(kwargs, "import_esxi_vms", default=True):
        # ESXi guests only exist on ESXi-backed clusters, and Nutanix does not
        # document how this list behaves where there are none, so a failure
        # here is logged rather than ending the task.
        count, err = import_vms(ctx, ESXI_VMS_PATH, "esxi")
        reported += count
        if err:
            print("{}: could not read ESXi VMs, AHV results are unaffected: {}".format(LOG, err))

    stats = ctx["stats"]
    print("{}: {} assets reported, {} malformed records skipped, {} duplicate records dropped, {} category references unresolved, {} hosts without NIC data".format(
        LOG, reported, stats["malformed"], stats["duplicates"], stats["unresolved_categories"], stats["host_nic_failures"]))
    if errors:
        # Assets already reported are kept. A listing that broke part way
        # still ends the task in error, so a truncated estate is never filed
        # as a complete one.
        fail("{}: {}".format(LOG, "; ".join(errors)))
    if not reported:
        print("{}: no assets retrieved".format(LOG))
    return None
