import asyncio
import json
import math
import os
import time
from datetime import datetime
import aiohttp
from aiohttp import web
import websockets

INITIAL_BALANCE = 137.46
FEE_RATE = 0.002

wallet = {
    "balance": INITIAL_BALANCE,
    "positions": [],
    "open_orders": [],
    "closed": []
}

clients = set()

market_state = {
    "price_to_beat": 0.0,
    "current_price": 0.0,
    "expiration_str": "--:--:--",
    "expiration_ts": 0,
    "round_id": "",
    "history": [],
    "up_ask": 0.50,
    "up_bid": 0.49,
    "down_ask": 0.50,
    "down_bid": 0.49,
    "fee_rate": FEE_RATE,
    "orderbook": {
        "UP": {"bids": [], "asks": []},
        "DOWN": {"bids": [], "asks": []}
    }
}

def get_round_window(now_ts=None):
    if now_ts is None:
        now_ts = time.time()
    start_ts = int(now_ts // 300) * 300
    end_ts = start_ts + 300
    exp_dt = datetime.fromtimestamp(end_ts)
    exp_str = exp_dt.strftime("%Y-%m-%d %H:%M:%S")
    round_id = f"btc-5m-{end_ts}"
    return start_ts, end_ts, exp_str, round_id

async def fetch_candle_open(session, start_ts):
    url = "https://api.binance.com/api/v3/klines"
    params = {
        "symbol": "BTCUSDT",
        "interval": "5m",
        "startTime": start_ts * 1000,
        "limit": 1
    }
    try:
        async with session.get(url, params=params, timeout=5) as resp:
            if resp.status == 200:
                data = await resp.json()
                if data and len(data) > 0:
                    return float(data[0][1])
    except Exception as e:
        print(f"[candle] error: {e}")
    return 0.0

def norm_cdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def compute_real_prediction_book(spot, target, rem_sec):
    if target <= 0 or spot <= 0:
        return 0.50, 0.49, 0.50, 0.49, {"UP": {"bids": [], "asks": []}, "DOWN": {"bids": [], "asks": []}}

    t_years = max(rem_sec, 0.5) / 31536000.0
    sigma = 0.58
    d2 = math.log(spot / target) / (sigma * math.sqrt(t_years))
    fair_up = min(0.99, max(0.01, norm_cdf(d2)))
    fair_dn = max(0.01, min(0.99, 1.0 - fair_up))

    spread = 0.01
    up_ask = min(0.99, max(0.01, round(fair_up + spread / 2, 2)))
    up_bid = min(0.98, max(0.01, round(up_ask - spread, 2)))
    dn_ask = min(0.99, max(0.01, round(fair_dn + spread / 2, 2)))
    dn_bid = min(0.98, max(0.01, round(dn_ask - spread, 2)))

    def build_levels(best_bid, best_ask):
        bids, asks = [], []
        sizes = [120.0, 280.0, 540.0, 950.0, 1800.0]
        for i, sz in enumerate(sizes):
            bp = round(max(0.01, best_bid - i * 0.01), 2)
            ap = round(min(0.99, best_ask + i * 0.01), 2)
            bids.append({"price": bp, "size": sz})
            asks.append({"price": ap, "size": sz})
        return {"bids": bids, "asks": asks}

    ob = {
        "UP": build_levels(up_bid, up_ask),
        "DOWN": build_levels(dn_bid, dn_ask)
    }
    return up_ask, up_bid, dn_ask, dn_bid, ob

async def binance_spot_stream():
    # Endpoint público de datos (más permisivo con IPs de datacenter como Render)
    ws_url = "wss://data-stream.binance.vision/ws/btcusdt@trade"
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                print(f"[spot] conectando a {ws_url} ...")
                async with websockets.connect(ws_url, ping_interval=20, open_timeout=15) as ws:
                    print("[spot] ✅ conectado a Binance")
                    async for raw in ws:
                        msg = json.loads(raw)
                        price = float(msg.get("p", 0))
                        if price <= 0:
                            continue

                        now_ts = time.time()
                        start_ts, end_ts, exp_str, round_id = get_round_window(now_ts)

                        if market_state["round_id"] != round_id:
                            if market_state["round_id"] != "" and market_state["price_to_beat"] > 0:
                                await settle_round(market_state["round_id"], market_state["price_to_beat"], price)
                            open_p = await fetch_candle_open(session, start_ts)
                            market_state["price_to_beat"] = open_p if open_p > 0 else price
                            market_state["round_id"] = round_id
                            market_state["expiration_ts"] = end_ts
                            market_state["expiration_str"] = exp_str
                            market_state["history"] = []
                            print(f"[spot] nueva ronda {round_id}, target={market_state['price_to_beat']:.2f}")

                        market_state["current_price"] = price
                        t_str = datetime.fromtimestamp(now_ts).strftime("%H:%M:%S")
                        hist = market_state["history"]
                        if not hist or hist[-1]["time"] != t_str:
                            hist.append({"time": t_str, "price": price})
                            if len(hist) > 120:
                                hist.pop(0)
                        else:
                            hist[-1]["price"] = price

                        rem = max(0.0, end_ts - now_ts)
                        ua, ub, da, db, ob = compute_real_prediction_book(
                            price, market_state["price_to_beat"], rem
                        )
                        market_state["up_ask"] = ua
                        market_state["up_bid"] = ub
                        market_state["down_ask"] = da
                        market_state["down_bid"] = db
                        market_state["orderbook"] = ob
            except Exception as e:
                print(f"[spot] ❌ reconectando en 3s: {type(e).__name__}: {e}")
                await asyncio.sleep(3)

async def broadcast(payload):
    if not clients:
        return
    data = json.dumps(payload)
    dead = []
    for ws in list(clients):
        try:
            await ws.send_str(data)
        except Exception:
            dead.append(ws)
    for d in dead:
        clients.discard(d)

def walk_buy_book(outcome, usdt_amount, slippage_pct):
    asks = market_state["orderbook"][outcome]["asks"]
    if not asks:
        return 0.0, 0.0, "Libro de órdenes vacío"
    best_ask = asks[0]["price"]
    max_price = best_ask * (1.0 + slippage_pct / 100.0)
    rem_usdt = usdt_amount * (1.0 - FEE_RATE)
    total_shares = 0.0
    for lvl in asks:
        if rem_usdt <= 0:
            break
        if lvl["price"] > max_price:
            return 0.0, 0.0, f"Orden rechazada: Slippage excede {slippage_pct}%"
        lvl_cost = lvl["price"] * lvl["size"]
        if rem_usdt >= lvl_cost:
            total_shares += lvl["size"]
            rem_usdt -= lvl_cost
        else:
            total_shares += rem_usdt / lvl["price"]
            rem_usdt = 0.0
    avg_price = (usdt_amount * (1.0 - FEE_RATE)) / total_shares if total_shares > 0 else 0.0
    return total_shares, avg_price, ""

def walk_sell_book(outcome, shares_to_sell, slippage_pct):
    bids = market_state["orderbook"][outcome]["bids"]
    if not bids:
        return 0.0, "Libro de órdenes vacío"
    best_bid = bids[0]["price"]
    min_price = best_bid * (1.0 - slippage_pct / 100.0)
    rem_shares = shares_to_sell
    gross_usdt = 0.0
    for lvl in bids:
        if rem_shares <= 0:
            break
        if lvl["price"] < min_price:
            return 0.0, f"Orden rechazada: Slippage excede {slippage_pct}%"
        take = min(rem_shares, lvl["size"])
        gross_usdt += take * lvl["price"]
        rem_shares -= take
    net_usdt = gross_usdt * (1.0 - FEE_RATE)
    return net_usdt, ""

def execute_order(data):
    side = data.get("side", "BUY")
    otype = data.get("order_type", "MARKET")
    outcome = data.get("outcome", "UP")
    amount = float(data.get("amount", 0))
    limit_price = float(data.get("limit_price", 0.5))
    slippage_pct = float(data.get("slippage_pct", 10))
    rid = market_state["round_id"]
    rlabel = market_state["expiration_str"][-8:-3]

    if side == "BUY":
        if otype == "MARKET":
            if amount > wallet["balance"] + 1e-6:
                return "Saldo USDT insuficiente"
            shares, avg_p, err = walk_buy_book(outcome, amount, slippage_pct)
            if err:
                return err
            wallet["balance"] = round(wallet["balance"] - amount, 4)
            pos = next((p for p in wallet["positions"] if p["round_id"] == rid and p["outcome"] == outcome), None)
            if pos:
                total_cost = pos["cost"] + amount
                total_sh = pos["shares"] + shares
                pos["avg_price"] = total_cost / total_sh
                pos["shares"] = total_sh
                pos["cost"] = total_cost
            else:
                wallet["positions"].append({
                    "round_id": rid, "round_label": rlabel, "outcome": outcome,
                    "shares": shares, "avg_price": avg_p, "cost": amount
                })
            return f"Buy {outcome} Filled: {shares:.2f} Shares @ {round(avg_p*100)}¢"
        else:
            locked = round(amount * limit_price, 4)
            if locked > wallet["balance"] + 1e-6:
                return "Saldo insuficiente para orden Limit"
            wallet["balance"] = round(wallet["balance"] - locked, 4)
            wallet["open_orders"].append({
                "id": f"ord-{int(time.time()*1000)}", "round_id": rid, "round_label": rlabel,
                "side": "BUY", "outcome": outcome, "shares": amount,
                "limit_price": limit_price, "locked_usdt": locked
            })
            return f"Buy Limit colocada: {amount:.2f} {outcome} @ {round(limit_price*100)}¢"
    else:
        pos = next((p for p in wallet["positions"] if p["round_id"] == rid and p["outcome"] == outcome), None)
        if not pos or pos["shares"] + 1e-6 < amount:
            return "No tienes suficientes Shares para vender"
        if otype == "MARKET":
            net_usdt, err = walk_sell_book(outcome, amount, slippage_pct)
            if err:
                return err
            ratio = min(1.0, amount / pos["shares"])
            cost_sold = pos["cost"] * ratio
            pnl = net_usdt - cost_sold
            pos["shares"] -= amount
            pos["cost"] -= cost_sold
            if pos["shares"] <= 0.001:
                wallet["positions"].remove(pos)
            wallet["balance"] = round(wallet["balance"] + net_usdt, 4)
            wallet["closed"].append({
                "outcome": outcome, "round_label": f"{rlabel} (Early Sell)",
                "pnl": pnl, "detail": f"Vendidas {amount:.2f} Shares por ${net_usdt:.2f}"
            })
            return f"Sell {outcome} Filled: +${net_usdt:.2f} USDT"
        else:
            wallet["open_orders"].append({
                "id": f"ord-{int(time.time()*1000)}", "round_id": rid, "round_label": rlabel,
                "side": "SELL", "outcome": outcome, "shares": amount,
                "limit_price": limit_price, "locked_usdt": 0.0
            })
            return f"Sell Limit colocada: {amount:.2f} {outcome} @ {round(limit_price*100)}¢"

async def check_limit_orders():
    try:
        rid = market_state["round_id"]
        filled = []
        for o in list(wallet["open_orders"]):
            if o["round_id"] != rid:
                continue
            if o["side"] == "BUY":
                cur_ask = market_state["up_ask"] if o["outcome"] == "UP" else market_state["down_ask"]
                if cur_ask <= o["limit_price"]:
                    net_sh = o["shares"] * (1.0 - FEE_RATE * 0.5)
                    pos = next((p for p in wallet["positions"] if p["round_id"] == rid and p["outcome"] == o["outcome"]), None)
                    if pos:
                        pos["shares"] += net_sh
                        pos["cost"] += o["locked_usdt"]
                        pos["avg_price"] = pos["cost"] / pos["shares"]
                    else:
                        wallet["positions"].append({
                            "round_id": rid, "round_label": o["round_label"], "outcome": o["outcome"],
                            "shares": net_sh, "avg_price": o["limit_price"], "cost": o["locked_usdt"]
                        })
                    wallet["open_orders"].remove(o)
                    filled.append(f"Limit Filled: {net_sh:.2f} {o['outcome']} @ {round(o['limit_price']*100)}¢")
            else:
                cur_bid = market_state["up_bid"] if o["outcome"] == "UP" else market_state["down_bid"]
                if cur_bid >= o["limit_price"]:
                    pos = next((p for p in wallet["positions"] if p["round_id"] == rid and p["outcome"] == o["outcome"]), None)
                    if pos and pos["shares"] >= o["shares"] - 1e-6:
                        net_usdt = o["shares"] * o["limit_price"] * (1.0 - FEE_RATE * 0.5)
                        ratio = min(1.0, o["shares"] / pos["shares"])
                        cost_sold = pos["cost"] * ratio
                        pos["shares"] -= o["shares"]
                        pos["cost"] -= cost_sold
                        if pos["shares"] <= 0.001:
                            wallet["positions"].remove(pos)
                        wallet["balance"] = round(wallet["balance"] + net_usdt, 4)
                        wallet["closed"].append({
                            "outcome": o["outcome"], "round_label": f"{o['round_label']} (Limit Sell)",
                            "pnl": net_usdt - cost_sold, "detail": f"Limit Sell ejecutada @ {round(o['limit_price']*100)}¢"
                        })
                    wallet["open_orders"].remove(o)
                    filled.append(f"Sell Limit Filled @ {round(o['limit_price']*100)}¢")
        if filled:
            for msg in filled:
                await broadcast({"type": "ORDER_RESULT", "message": msg, "wallet": wallet})
    except Exception as e:
        print(f"[check_limit_orders] error: {e}")

async def settle_round(old_rid, target_price, final_price):
    winner = "UP" if final_price >= target_price else "DOWN"
    for o in list(wallet["open_orders"]):
        if o["round_id"] == old_rid:
            if o["side"] == "BUY":
                wallet["balance"] = round(wallet["balance"] + o["locked_usdt"], 4)
            wallet["open_orders"].remove(o)

    settled_msgs = []
    for pos in list(wallet["positions"]):
        if pos["round_id"] == old_rid:
            won = pos["outcome"] == winner
            payout = pos["shares"] * 1.0 if won else 0.0
            pnl = payout - pos["cost"]
            wallet["balance"] = round(wallet["balance"] + payout, 4)
            wallet["closed"].append({
                "outcome": pos["outcome"],
                "round_label": f"{pos['round_label']} ({winner} Won)",
                "pnl": pnl,
                "detail": f"Target ${target_price:,.2f} -> Close ${final_price:,.2f}"
            })
            wallet["positions"].remove(pos)
            settled_msgs.append(f"Ronda cerrada ({winner}): {'+' if pnl>=0 else ''}${pnl:.2f} USDT")
    for m in settled_msgs:
        await broadcast({"type": "SETTLED", "message": m, "wallet": wallet})

async def broadcaster_loop():
    n = 0
    while True:
        try:
            await check_limit_orders()
            await broadcast({"type": "TICK", "market": market_state, "wallet": wallet})
            n += 1
            if n % 40 == 0:
                print(f"[bcast] tick {n}, clients={len(clients)}, price={market_state['current_price']:.2f}")
        except Exception as e:
            print(f"[broadcast] error: {e}")
        await asyncio.sleep(0.25)

async def handle_index(request):
    return web.FileResponse("index.html")

async def handle_ws(request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    clients.add(ws)
    print(f"[ws] cliente conectado, total={len(clients)}")
    try:
        await ws.send_str(json.dumps({"type": "TICK", "market": market_state, "wallet": wallet}))
    except (ConnectionResetError, RuntimeError):
        clients.discard(ws)
        return ws
    try:
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                data = json.loads(msg.data)
                act = data.get("action")
                if act == "PLACE_ORDER":
                    res_msg = execute_order(data)
                    try:
                        await ws.send_str(json.dumps({"type": "ORDER_RESULT", "message": res_msg, "wallet": wallet}))
                    except (ConnectionResetError, RuntimeError):
                        break
                elif act == "CANCEL_ORDER":
                    oid = data.get("order_id")
                    for o in list(wallet["open_orders"]):
                        if o["id"] == oid:
                            if o["side"] == "BUY":
                                wallet["balance"] = round(wallet["balance"] + o["locked_usdt"], 4)
                            wallet["open_orders"].remove(o)
                            try:
                                await ws.send_str(json.dumps({"type": "ORDER_RESULT", "message": "Orden Limit cancelada", "wallet": wallet}))
                            except (ConnectionResetError, RuntimeError):
                                pass
                            break
                elif act == "RESET_WALLET":
                    wallet["balance"] = INITIAL_BALANCE
                    wallet["positions"] = []
                    wallet["open_orders"] = []
                    wallet["closed"] = []
                    try:
                        await ws.send_str(json.dumps({"type": "ORDER_RESULT", "message": f"Billetera reiniciada a {INITIAL_BALANCE} USDT", "wallet": wallet}))
                    except (ConnectionResetError, RuntimeError):
                        pass
    finally:
        clients.discard(ws)
        print(f"[ws] cliente desconectado, total={len(clients)}")
    return ws

async def handle_health(request):
    return web.Response(text="OK")

async def start_background_tasks(app):
    app["spot_task"] = asyncio.create_task(binance_spot_stream())
    app["bcast_task"] = asyncio.create_task(broadcaster_loop())

async def cleanup_background_tasks(app):
    app["spot_task"].cancel()
    app["bcast_task"].cancel()

def main():
    app = web.Application()
    app.router.add_get("/", handle_index)
    app.router.add_get("/ws", handle_ws)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/favicon.ico", lambda r: web.Response(status=204))
    app.on_startup.append(start_background_tasks)
    app.on_cleanup.append(cleanup_background_tasks)
    port = int(os.environ.get("PORT", 8080))
    print(f"\n=== BINANCE SIM en puerto {port} ===\n")
    web.run_app(app, host="0.0.0.0", port=port, print=None)

if __name__ == "__main__":
    main()
