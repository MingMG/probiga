# -*- coding: utf-8 -*-
"""ProBigA 国金大 QMT 实盘同步与半自动确认下单桥接策略 (PROBIGA_LIVE_BROKER).

特点：
1. 与现有 PROBIGA_BIGQMT_BRIDGE 行情桥完全独立并行，无需切极简模式、无需重登 QMT。
2. 纯 Python 标准库（urllib/json），零第三方依赖。
3. 双保险安全锁：
   - 默认只读同步（READONLY_SYNC）：每 10 秒同步国金真实资产、可用资金、持仓到 ProBigA 网页。
   - 仅当【网页端国金实盘总开关=开启】且【本机锁文件 ARM_LIVE.flag 含 ARM_LIVE=1】时，
     才会对你在网页二次确认的半自动委托调用 passorder 下单。
"""

import json
import os
import urllib.request

ACCOUNT_ID = "8886378846"
PROBIGA_API_BASE = "http://47.113.123.190"
ARM_FLAG_PATH = r"D:\国金证券QMT交易端\userdata\probiga_live_broker\ARM_LIVE.flag"
SYNC_INTERVAL_SEC = 10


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
    if c.startswith(("6", "9")):
        return c + ".SH"
    if c.startswith(("4", "8")):
        return c + ".BJ"
    return c + ".SZ"


def _post_json(url, payload, timeout=8):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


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
        armed = _is_local_armed()
        mode = "LIVE_ARMED" if armed else "READONLY_SYNC"
        total_asset, cash, market_value, frozen_cash, positions = _read_account_and_positions()

        res = _post_json(
            PROBIGA_API_BASE + "/api/live-broker/bridge/sync",
            {
                "account_mask": _mask_account(ACCOUNT_ID),
                "total_asset": round(total_asset, 2),
                "cash": round(cash, 2),
                "market_value": round(market_value, 2),
                "frozen_cash": round(frozen_cash, 2),
                "positions": positions,
                "bridge_mode": mode,
                "bridge_note": "大QMT并行桥接正常（持仓 %d 只 · 可用 ¥%.2f）" % (len(positions), cash),
            },
        )

        queued = res.get("queued_orders") or []
        switch_on = bool(res.get("live_switch_enabled"))
        for o in queued:
            uid = str(o.get("order_uid") or "")
            side = str(o.get("side") or "").upper()
            code6 = str(o.get("stock_code") or "")
            qty = int(o.get("quantity") or 0)
            px = float(o.get("limit_price") or 0.0)
            if not armed:
                _post_json(
                    PROBIGA_API_BASE + "/api/live-broker/bridge/order-ack",
                    {
                        "order_uid": uid,
                        "status": "BLOCKED",
                        "broker_msg": "本机安全锁未开启（缺少 ARM_LIVE.flag），大QMT已拦截",
                    },
                )
                continue
            if not switch_on:
                _post_json(
                    PROBIGA_API_BASE + "/api/live-broker/bridge/order-ack",
                    {
                        "order_uid": uid,
                        "status": "BLOCKED",
                        "broker_msg": "网页实盘总开关未开启，大QMT已拦截",
                    },
                )
                continue

            qcode = _to_qmt_code(code6)
            op_type = 23 if side == "BUY" else 24  # 23=证券买入, 24=证券卖出
            pr_type = 5 if str(o.get("price_type") or "").upper() == "LATEST" else 11  # 11=指定价, 5=最新价
            try:
                passorder(op_type, 1101, ACCOUNT_ID, qcode, pr_type, px, qty, "PROBIGA_LIVE", 2, uid, ContextInfo)
                _post_json(
                    PROBIGA_API_BASE + "/api/live-broker/bridge/order-ack",
                    {
                        "order_uid": uid,
                        "status": "SUBMITTED",
                        "broker_order_id": uid,
                        "broker_msg": "大QMT已调用 passorder 报送国金柜台（%s %s %d股 @ %.2f）" % (side, qcode, qty, px),
                    },
                )
                print("[PROBIGA_LIVE_BROKER] SUBMITTED", side, qcode, qty, px, uid)
            except Exception as ex:
                _post_json(
                    PROBIGA_API_BASE + "/api/live-broker/bridge/order-ack",
                    {
                        "order_uid": uid,
                        "status": "REJECTED",
                        "broker_msg": "大QMT passorder 异常: %s" % str(ex)[:180],
                    },
                )
    except Exception as exc:
        print("[PROBIGA_LIVE_BROKER] sync error:", exc)


def init(ContextInfo):
    ContextInfo.set_account(ACCOUNT_ID)
    print("[PROBIGA_LIVE_BROKER] initialized for account", _mask_account(ACCOUNT_ID), "armed=", _is_local_armed())
    sync_live_broker(ContextInfo)
    ContextInfo.run_time("sync_live_broker", "%dnSecond" % SYNC_INTERVAL_SEC, "2024-01-01 09:00:00")


def handlebar(ContextInfo):
    pass
