# encoding:gbk
"""ProBigA 国金大 QMT 零网络本地文件 IPC 实盘桥接策略 (PROBIGA_LIVE_BROKER).

架构说明（彻底杜绝国金 QMT "非法IP" 拦截）：
- 本策略运行在大 QMT 进程内，【不发起任何网络连接/Socket/HTTP请求】。
- 每 10 秒仅读写本机目录 D:\\国金证券QMT交易端\\userdata\\probiga_live_broker\\ 下的
  state_out.json（输出资产/持仓/委托回执）与 orders_in.json（读取待执行指令）。
- 与 ProBigA 云端的 HTTP 通信由独立外部进程 tools/gj_live_relay.py 负责。
"""

import json
import os
import time

IPC_DIR = r"D:\国金证券QMT交易端\userdata\probiga_live_broker"
ACCOUNT_CFG_PATH = os.path.join(IPC_DIR, "account_config.json")
ARM_FLAG_PATH = os.path.join(IPC_DIR, "ARM_LIVE.flag")
STATE_OUT_PATH = os.path.join(IPC_DIR, "state_out.json")
ORDERS_IN_PATH = os.path.join(IPC_DIR, "orders_in.json")
HANDLED_UIDS_PATH = os.path.join(IPC_DIR, "handled_uids.json")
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


ACCOUNT_ID = _load_account_id()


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


_HANDLED_UID_LIST = _load_handled_uids()
_HANDLED_UIDS = set(_HANDLED_UID_LIST)
_ORDER_ACKS = {}


def _mask_account(acc):
    s = str(acc or "").strip()
    return s if len(s) <= 4 else (s[:2] + "****" + s[-4:])


def _is_local_armed():
    try:
        if not os.path.exists(ARM_FLAG_PATH):
            return False
        with open(ARM_FLAG_PATH, "r", encoding="utf-8") as f:
            txt = f.read()
        return "ARM_LIVE=1" in txt
    except Exception:
        return False


def _to_qmt_code(code6):
    c = str(code6 or "").strip()[:6]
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


def _read_account_and_positions():
    total_asset = 0.0
    cash = 0.0
    market_value = 0.0
    frozen_cash = 0.0
    positions = []

    accs = get_trade_detail_data(ACCOUNT_ID, "STOCK", "ACCOUNT") or []
    if accs:
        a = accs[0]
        total_asset = float(getattr(a, "m_dBalance", 0.0) or 0.0)
        cash = float(getattr(a, "m_dAvailable", 0.0) or 0.0)
        market_value = float(getattr(a, "m_dInstrumentValue", 0.0) or 0.0)
        frozen_cash = float(getattr(a, "m_dFrozenCash", 0.0) or 0.0)

    raw_pos = get_trade_detail_data(ACCOUNT_ID, "STOCK", "POSITION") or []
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


def sync_live_broker(ContextInfo):
    try:
        if not ACCOUNT_ID:
            print("[PROBIGA_LIVE_BROKER] missing PROBIGA_GJ_ACCOUNT_ID or account_config.json; refusing live sync")
            return
        armed = _is_local_armed()
        mode = "LIVE_ARMED" if armed else "READONLY_SYNC"
        total_asset, cash, market_value, frozen_cash, positions = _read_account_and_positions()

        # Process queued orders from local orders_in.json (written by external gj_live_relay.py)
        inbox = _read_json(ORDERS_IN_PATH)
        inbox_ts = float(inbox.get("ts") or 0)
        if inbox and (time.time() - inbox_ts) <= 120:
            queued = inbox.get("queued_orders") or []
            switch_on = bool(inbox.get("live_switch_enabled"))
            limits = inbox.get("risk_limits") or {}
            single_cap = min(float(limits.get("max_single_order_yuan") or 20000.0), HARD_MAX_SINGLE_ORDER_YUAN)
            for o in queued:
                uid = str(o.get("order_uid") or "")
                if not uid or uid in _HANDLED_UIDS:
                    continue
                side = str(o.get("side") or "").upper()
                code6 = str(o.get("stock_code") or "").strip()
                qty = int(o.get("quantity") or 0)
                px = float(o.get("limit_price") or 0.0)
                ptype = str(o.get("price_type") or "LIMIT").upper()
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
                if not armed:
                    _ORDER_ACKS[uid] = {
                        "order_uid": uid,
                        "status": "BLOCKED",
                        "broker_order_id": "",
                        "broker_msg": "本机安全锁未开启（缺少 ARM_LIVE.flag），大QMT已拦截",
                    }
                    continue
                if not switch_on:
                    _ORDER_ACKS[uid] = {
                        "order_uid": uid,
                        "status": "BLOCKED",
                        "broker_order_id": "",
                        "broker_msg": "网页实盘总开关未开启，大QMT已拦截",
                    }
                    continue
                # Local fail-closed risk gate inside Big-QMT before passorder()
                if (
                    ptype != "LIMIT"
                    or side not in ("BUY", "SELL")
                    or not (len(code6) == 6 and code6.isdigit())
                    or qty <= 0
                    or px <= 0
                    or (side == "BUY" and (qty % 100 != 0 or qty * px > single_cap))
                    or (side == "SELL" and qty * px > HARD_MAX_SINGLE_ORDER_YUAN * 5.0)
                ):
                    _ORDER_ACKS[uid] = {
                        "order_uid": uid,
                        "status": "BLOCKED",
                        "broker_order_id": "",
                        "broker_msg": "大QMT本地硬风控拦截（仅允许合法限价单且不得超单笔上限）",
                    }
                    continue
                qcode = _to_qmt_code(code6)
                op_type = 23 if side == "BUY" else 24
                pr_type = 11  # LIMIT only; LATEST disabled for safety
                try:
                    passorder(op_type, 1101, ACCOUNT_ID, qcode, pr_type, px, qty, "PROBIGA_LIVE", 2, uid, ContextInfo)
                    _ORDER_ACKS[uid] = {
                        "order_uid": uid,
                        "status": "SUBMITTED",
                        "broker_order_id": uid,
                        "broker_msg": "大QMT已调用 passorder 报送国金柜台（%s %s %d股 @ %.2f）" % (side, qcode, qty, px),
                    }
                    print("[PROBIGA_LIVE_BROKER] SUBMITTED", side, qcode, qty, px, uid)
                except Exception as ex:
                    _ORDER_ACKS[uid] = {
                        "order_uid": uid,
                        "status": "REJECTED",
                        "broker_order_id": "",
                        "broker_msg": "大QMT passorder 异常: %s" % str(ex)[:180],
                    }

        # Trim ack cache to latest 30 entries
        ack_list = list(_ORDER_ACKS.values())[-30:]
        _atomic_write_json(
            STATE_OUT_PATH,
            {
                "ts": time.time(),
                "account_mask": _mask_account(ACCOUNT_ID),
                "total_asset": round(total_asset, 2),
                "cash": round(cash, 2),
                "market_value": round(market_value, 2),
                "frozen_cash": round(frozen_cash, 2),
                "positions": positions,
                "bridge_mode": mode,
                "bridge_note": "大QMT本地文件安全桥接正常（持仓 %d 只 · 可用 ¥%.2f）" % (len(positions), cash),
                "order_acks": ack_list,
            },
        )
    except Exception as exc:
        print("[PROBIGA_LIVE_BROKER] local ipc error:", exc)


def init(ContextInfo):
    ContextInfo.set_account(ACCOUNT_ID)
    print("[PROBIGA_LIVE_BROKER] local-IPC initialized for", _mask_account(ACCOUNT_ID), "armed=", _is_local_armed())
    sync_live_broker(ContextInfo)
    ContextInfo.run_time("sync_live_broker", "%dnSecond" % SYNC_INTERVAL_SEC, "2024-01-01 09:00:00")


def handlebar(ContextInfo):
    pass
