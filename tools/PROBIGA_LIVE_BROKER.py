# encoding:utf-8
"""ProBigA 国金大 QMT 零网络本地文件 IPC 实盘桥接策略 (PROBIGA_LIVE_BROKER).

架构说明（彻底杜绝国金 QMT "非法IP" 拦截）：
- 本策略运行在大 QMT 进程内，【不发起任何网络连接/Socket/HTTP请求】。
- 每 10 秒仅读写本机目录 D:\\国金证券QMT交易端\\userdata\\probiga_live_broker\\ 下的
  state_out.json（输出资产/持仓/委托回执）与 orders_in.json（读取待执行指令）。
- 与 ProBigA 云端的 HTTP 通信由独立外部进程 tools/gj_live_relay.py 负责。
"""

import hashlib
import json
import math
import os
import time
import uuid

IPC_DIR = r"D:\国金证券QMT交易端\userdata\probiga_live_broker"
ACCOUNT_CFG_PATH = os.path.join(IPC_DIR, "account_config.json")
ARM_FLAG_PATH = os.path.join(IPC_DIR, "ARM_LIVE.flag")
STATE_OUT_PATH = os.path.join(IPC_DIR, "state_out.json")
ORDERS_IN_PATH = os.path.join(IPC_DIR, "orders_in.json")
HANDLED_UIDS_PATH = os.path.join(IPC_DIR, "handled_uids.json")
MODEL_VERSION = "gj-live-bound-v2.20261231.1"
SYNC_INTERVAL_SEC = 10
HARD_MAX_SINGLE_ORDER_YUAN = 200000.0


def _load_account_id():
    env_acc = str(os.environ.get("PROBIGA_GJ_ACCOUNT_ID") or "").strip()
    if env_acc:
        return env_acc
    try:
        if os.path.exists(ACCOUNT_CFG_PATH):
            with open(ACCOUNT_CFG_PATH, "r", encoding="utf-8") as f:
                cfg = json.load(f) or {}
            acc = str(cfg.get("account_id") or "").strip()
            if acc:
                return acc
    except Exception:
        pass
    return ""


ACCOUNT_ID = ""
BRIDGE_INSTANCE = ""
SOURCE_SHA256 = ""
_READONLY_THROUGH = 0.0


def account_reference(account_id):
    if not account_id:
        return ""
    return hashlib.sha256(("gj-stock:" + account_id).encode("utf-8")).hexdigest()


def _load_handled_uids():
    try:
        if os.path.exists(HANDLED_UIDS_PATH):
            with open(HANDLED_UIDS_PATH, "r", encoding="utf-8") as f:
                raw = json.load(f) or []
            if isinstance(raw, list):
                ordered = []
                seen = set()
                for x in raw[-500:]:
                    s = str(x)
                    if s and s not in seen:
                        ordered.append(s)
                        seen.add(s)
                return ordered
    except Exception:
        pass
    return []


def _save_handled_uids(uid_list):
    # Fail closed: propagate write errors so caller refuses passorder() rather than risking duplicate real orders
    _atomic_write_json(HANDLED_UIDS_PATH, list(uid_list)[-500:])


_HANDLED_UID_LIST = []
_HANDLED_UIDS = set(_HANDLED_UID_LIST)
_ORDER_ACKS = {}


def _mask_account(acc):
    s = str(acc or "").strip()
    return s if len(s) <= 4 else (s[:2] + "****" + s[-4:])


def _is_local_armed():
    try:
        if not os.path.exists(ARM_FLAG_PATH) or os.path.getmtime(ARM_FLAG_PATH) <= _READONLY_THROUGH:
            return False
        with open(ARM_FLAG_PATH, "r", encoding="utf-8") as f:
            txt = f.read()
        return txt.lstrip("\ufeff").strip() == "ARM_LIVE=1"
    except Exception:
        return False


def _to_qmt_code(code6):
    c = str(code6 or "").strip()[:6]
    if c.startswith("92"):
        return c + ".BJ"
    if c.startswith(("6", "9", "5")):
        return c + ".SH"
    if c.startswith(("4", "8")):
        return c + ".BJ"
    return c + ".SZ"


def _atomic_write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, path)


def _read_json(path):
    try:
        if not os.path.exists(path):
            return {}
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f) or {}
    except Exception:
        return {}


def check_broker_account(account_id, asset, positions):
    if asset is None or positions is None:
        raise ValueError("账户或持仓查询失败")
    for item in [asset] + list(positions):
        returned = getattr(item, "account_id", None) or getattr(item, "m_strAccountID", None)
        if returned and str(returned).strip() != account_id:
            raise ValueError("柜台返回账户与绑定账户不一致")


def _read_account_and_positions():
    positions = []

    accs = get_trade_detail_data(ACCOUNT_ID, "STOCK", "ACCOUNT") or []
    a = accs[0] if len(accs) == 1 else None
    raw_pos = get_trade_detail_data(ACCOUNT_ID, "STOCK", "POSITION")
    check_broker_account(ACCOUNT_ID, a, raw_pos)
    total_asset = float(getattr(a, "m_dBalance", 0.0) or 0.0)
    cash = float(getattr(a, "m_dAvailable", 0.0) or 0.0)
    market_value = float(getattr(a, "m_dInstrumentValue", 0.0) or 0.0)
    frozen_cash = float(getattr(a, "m_dFrozenCash", 0.0) or 0.0)

    for p in raw_pos:
        vol = int(getattr(p, "m_nVolume", 0) or 0)
        if vol <= 0:
            continue
        code = str(getattr(p, "m_strInstrumentID", "") or "").split(".")[0][:6]
        name = str(getattr(p, "m_strInstrumentName", "") or code)
        can_use = int(getattr(p, "m_nCanUseVolume", 0) or 0)
        avg_px = float(getattr(p, "m_dOpenPrice", 0.0) or 0.0)
        mv = float(getattr(p, "m_dMarketValue", 0.0) or 0.0)
        cur_px = (mv / vol) if (vol > 0 and mv > 0) else avg_px
        pnl_pct = round((cur_px / avg_px - 1.0) * 100.0, 2) if (avg_px > 0 and cur_px > 0) else None
        positions.append({
            "stock_code": code,
            "stock_name": name,
            "qty": vol,
            "can_use_qty": can_use,
            "avg_price": round(avg_px, 3),
            "market_value": round(mv, 2),
            "pnl_pct": pnl_pct,
        })

    return total_asset, cash, market_value, frozen_cash, positions


def execution_rejection(order, inbox, account_ref, instance, armed, now, total_asset, cash, positions):
    """Final, local-only checks shared by the two Windows execution clients."""
    if (not armed or not account_ref or not instance or inbox.get("live_switch_enabled") is not True
            or inbox.get("execution_mode") != "SEMI_AUTO" or order.get("status") != "DISPATCHED"
            or not order.get("order_uid") or order["order_uid"] != inbox.get("active_uid")
            or not order.get("confirmation_id") or order.get("account_ref") != account_ref
            or order.get("bridge_instance") != instance or inbox.get("account_ref") != account_ref
            or inbox.get("bridge_instance") != instance):
        return "执行授权、账户或实例不符"
    local = time.gmtime(now + 8 * 3600)
    hhmm = local.tm_hour * 100 + local.tm_min
    if (local.tm_wday >= 5 or not (926 <= hhmm <= 1130 or 1300 <= hhmm <= 1455)
            or not 0 <= now - inbox.get("source_at", 0) <= 45
            or not 0 < order.get("expires_ts", 0) - now <= 180):
        return "快照、委托或交易时段失效"
    side, qty, price = order.get("side"), order.get("quantity"), order.get("limit_price")
    code = str(order.get("stock_code") or "")
    if (side not in ("BUY", "SELL") or len(code) != 6 or not code.isdigit()
            or order.get("price_type") != "LIMIT" or type(qty) is not int or qty <= 0
            or not all(math.isfinite(v) for v in (price, total_asset, cash))
            or price <= 0 or total_asset <= 0 or cash < 0):
        return "委托或账户无效"
    amount = qty * price
    limits = inbox["risk_limits"]
    single_cap = min(limits["max_single_order_yuan"], HARD_MAX_SINGLE_ORDER_YUAN)
    if side == "BUY":
        peak = inbox["peak_asset"]
        daily = inbox["today_buy_yuan"]
        if (not peak > 0 or qty % 100 or not amount <= min(single_cap, cash)
                or not round(amount, 2) <= daily <= limits["max_daily_buy_yuan"]
                or not (1 - total_asset / peak) * 100 < limits["max_daily_loss_pct"]):
            return "资金、手数、买入限额或回撤不满足"
    else:
        sellable = sum(min(p["qty"], p["can_use_qty"]) for p in positions if p["stock_code"] == code)
        if qty > sellable or amount > max(single_cap * 5, 200000.0):
            return "可卖股数或卖出限额不满足"
    return ""


def sync_live_broker(ContextInfo):
    try:
        if not ACCOUNT_ID:
            print("[PROBIGA_LIVE_BROKER] missing PROBIGA_GJ_ACCOUNT_ID or account_config.json; refusing live sync")
            return
        armed = _is_local_armed()
        mode = "LIVE_ARMED" if armed else "READONLY_SYNC"
        source_at = time.time()
        account_ref = account_reference(ACCOUNT_ID)
        total_asset, cash, market_value, frozen_cash, positions = _read_account_and_positions()

        # Process queued orders from local orders_in.json (written by external gj_live_relay.py)
        inbox = _read_json(ORDERS_IN_PATH)
        inbox_ts = float(inbox.get("ts") or 0)
        if inbox and 0 <= time.time() - inbox_ts <= 45 and len(inbox.get("bound_orders") or []) == 1:
            inbox["source_at"] = min(inbox.get("source_at", 0), source_at)
            for o in inbox["bound_orders"]:
                uid = str(o.get("order_uid") or "")
                if not uid or uid in _HANDLED_UIDS:
                    continue
                side = str(o.get("side") or "").upper()
                code6 = str(o.get("stock_code") or "").strip()
                qty = int(o.get("quantity") or 0)
                px = float(o.get("limit_price") or 0.0)
                _HANDLED_UID_LIST.append(uid)
                if len(_HANDLED_UID_LIST) > 500:
                    del _HANDLED_UID_LIST[:-500]
                _HANDLED_UIDS.clear()
                _HANDLED_UIDS.update(_HANDLED_UID_LIST)
                try:
                    _save_handled_uids(_HANDLED_UID_LIST)
                except Exception as save_ex:
                    _ORDER_ACKS[uid] = {
                        "order_uid": uid,
                        "status": "BLOCKED",
                        "broker_order_id": "",
                        "broker_msg": "防重单状态落盘失败，为防重复真实报单已拒绝执行: %s" % str(save_ex)[:120],
                    }
                    continue
                reason = execution_rejection(
                    o, inbox, account_ref, BRIDGE_INSTANCE, _is_local_armed(), time.time(),
                    total_asset, cash, positions,
                )
                if reason:
                    _ORDER_ACKS[uid] = {"order_uid": uid, "status": "BLOCKED", "broker_msg": reason}
                    continue
                qcode = _to_qmt_code(code6)
                op_type = 23 if side == "BUY" else 24
                pr_type = 11  # LIMIT only; LATEST disabled for safety
                try:
                    passorder(op_type, 1101, ACCOUNT_ID, qcode, pr_type, px, qty, "PROBIGA_LIVE", 2, uid, ContextInfo)
                    _ORDER_ACKS[uid] = {
                        "order_uid": uid,
                        "status": "SUBMITTED",
                        "broker_order_id": "",
                        "broker_msg": "大QMT已调用 passorder 报送国金柜台（%s %s %d股 @ %.2f）" % (side, qcode, qty, px),
                    }
                    print("[PROBIGA_LIVE_BROKER] SUBMITTED", side, qcode, qty, px, uid)
                except Exception:
                    _ORDER_ACKS[uid] = {
                        "order_uid": uid,
                        "status": "UNKNOWN",
                        "broker_order_id": "",
                        "broker_msg": "报送结果未知，须先核对柜台",
                    }

        # Trim ack cache to latest 30 entries
        ack_list = [dict({"bridge_instance": BRIDGE_INSTANCE}, **ack)
                    for ack in list(_ORDER_ACKS.values())[-30:]]
        _atomic_write_json(
            STATE_OUT_PATH,
            {
                "ts": source_at,
                "protocol": "gj-live-bound-v2",
                "model_version": MODEL_VERSION,
                "host_pid": os.getpid(),
                "source_sha256": SOURCE_SHA256,
                "bridge_instance": BRIDGE_INSTANCE,
                "account_ref": account_ref,
                "account_mask": _mask_account(ACCOUNT_ID),
                "total_asset": round(total_asset, 2),
                "cash": round(cash, 2),
                "market_value": round(market_value, 2),
                "frozen_cash": round(frozen_cash, 2),
                "positions": positions,
                "bridge_mode": mode,
                "bridge_note": "大QMT本地文件安全桥接正常（持仓 %d 只 · 可用 %.2f元）" % (len(positions), cash),
                "order_acks": ack_list,
            },
        )
    except Exception as exc:
        print("[PROBIGA_LIVE_BROKER] local ipc error:", exc)


def init(ContextInfo):
    global ACCOUNT_ID, BRIDGE_INSTANCE, SOURCE_SHA256, _READONLY_THROUGH
    ACCOUNT_ID = _load_account_id()
    if not ACCOUNT_ID:
        print("[PROBIGA_LIVE_BROKER] account not configured")
        return
    BRIDGE_INSTANCE = uuid.uuid4().hex
    _HANDLED_UID_LIST[:] = _load_handled_uids()
    _HANDLED_UIDS.update(_HANDLED_UID_LIST)
    _ORDER_ACKS.clear()
    previous = _read_json(STATE_OUT_PATH)
    # A stale file must not turn a running read-only instance into an armed one on reload.
    same_account = previous.get("account_ref") == account_reference(ACCOUNT_ID)
    now = time.time()
    stamp = previous.get("ts")
    fresh = isinstance(stamp, (int, float)) and 0 <= now - stamp <= 45
    if not fresh or not same_account or previous.get("bridge_mode") != "LIVE_ARMED":
        _READONLY_THROUGH = now
    else:
        _READONLY_THROUGH = 0.0
    if same_account:
        for ack in previous.get("order_acks", []):
            if ack.get("bridge_instance") and ack.get("order_uid"):
                _ORDER_ACKS[ack["order_uid"]] = ack
    source = os.path.join(os.path.dirname(os.path.dirname(IPC_DIR)), "python", "PROBIGA_LIVE_BROKER.py")
    if os.path.isfile(source):
        with open(source, "rb") as script:
            SOURCE_SHA256 = hashlib.sha256(script.read()).hexdigest()
    ContextInfo.set_account(ACCOUNT_ID)
    print("[PROBIGA_LIVE_BROKER] local-IPC initialized for", _mask_account(ACCOUNT_ID), "armed=", _is_local_armed())
    sync_live_broker(ContextInfo)
    ContextInfo.run_time("sync_live_broker", "%dnSecond" % SYNC_INTERVAL_SEC, "2024-01-01 09:00:00")


def handlebar(ContextInfo):
    pass
