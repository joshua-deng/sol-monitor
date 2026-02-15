#!/usr/bin/env python3
"""Interactive signal analyzer - OKX-style UI.
Tabs: 单笔分析 / 全量回测
Features: adjustable filters, trade params, KOL/smart money tracking.
"""

import json, time, threading, traceback, os
from datetime import datetime, timedelta
from collections import defaultdict
from flask import Flask, Response, request, jsonify, render_template_string
from clickhouse_driver import Client

app = Flask(__name__)
CH = dict(
    host=os.environ.get('CH_HOST', ''),
    port=int(os.environ.get('CH_PORT', '9000')),
    user=os.environ.get('CH_USER', 'default'),
    password=os.environ.get('CH_PASSWORD', ''),
    database=os.environ.get('CH_DATABASE', 'solpump'),
)

_local = threading.local()

def get_ch():
    if not hasattr(_local, 'ch') or _local.ch is None:
        _local.ch = Client(**CH, send_receive_timeout=300, connect_timeout=30)
    return _local.ch

def ch_query(sql, params=None, retries=3):
    for attempt in range(retries):
        try:
            return get_ch().execute(sql, params or {})
        except Exception as e:
            _local.ch = None
            if attempt < retries - 1: time.sleep(3*(attempt+1))
            else: raise

# ── Core analysis ────────────────────────────────────────────────────────────

def clean_bars(bars):
    """Remove bars with outlier prices (e.g. graduation artifacts).
    Checks open, close, AND high columns against median."""
    if len(bars) < 5: return bars
    prices = sorted(float(b[1]) for b in bars if float(b[1]) > 0)
    if not prices: return bars
    median_p = prices[len(prices) // 2]
    lo, hi = median_p / 100, median_p * 100
    out = []
    for b in bars:
        op, cp = float(b[1]), float(b[2])
        if not (lo <= op <= hi and lo <= cp <= hi): continue
        # Also check high price (b[8]) if present
        if len(b) > 8 and b[8]:
            hp = float(b[8])
            if hp > hi:
                # Clip high to max of open/close instead of discarding bar
                b = list(b)
                b[8] = max(op, cp)
                b = tuple(b)
        # Check low price (b[9]) if present
        if len(b) > 9 and b[9]:
            lp = float(b[9])
            if lp < lo:
                b = list(b)
                b[9] = min(op, cp)
                b = tuple(b)
        out.append(b)
    return out


def sliding_window_scan(bars, bar_sec=10, window_sec=60, slide_sec=10,
                        rise_min=0.10, vol_min=5000, cooldown=0):
    """Sliding window scan with configurable params.
    bar_sec: raw bar granularity (10s from ClickHouse)
    window_sec: window size
    slide_sec: how often to evaluate (>= bar_sec, multiples of bar_sec)
    rise_min: minimum rise ratio (0.10 = 10%)
    vol_min: minimum volume in USD
    cooldown: dedup cooldown in seconds (0=disabled)
    """
    bar_list = sorted(clean_bars(bars), key=lambda b: b[0])
    if not bar_list: return []
    window_span = window_sec - bar_sec
    # Determine which bars to use as right endpoints (slide_sec controls step)
    step = max(1, slide_sec // bar_sec)
    out = []
    left = 0
    for ri in range(0, len(bar_list), step):
        end_ts = int(bar_list[ri][0])
        start_ts = end_ts - window_span
        # Advance left pointer
        while left <= ri and int(bar_list[left][0]) < start_ts:
            left += 1
        wb = bar_list[left:ri+1]
        if not wb: continue
        op, cp = float(wb[0][1]), float(wb[-1][2])
        if op <= 0 or cp <= 0: continue
        rise = (cp - op) / op
        if rise < rise_min: continue
        vol = sum(float(b[3] or 0) for b in wb)
        if vol < vol_min: continue
        bv = sum(float(b[4] or 0) for b in wb)
        sv = sum(float(b[5] or 0) for b in wb)
        ntx = sum(int(b[6] or 0) for b in wb)
        big = sum(int(b[7] or 0) for b in wb)
        mcap = cp * 1e9
        out.append({
            'ws': int(wb[0][0]), 'we': end_ts + bar_sec,
            'rise': round(rise*100, 1), 'mcap': round(mcap),
            'vol': round(vol), 'vol_mcap': round(vol/mcap, 3) if mcap > 0 else 0,
            'net_mcap': round((bv-sv)/mcap, 4) if mcap > 0 else 0,
            'ntx': ntx, 'big': big,
        })
    # Cooldown dedup: keep first signal, suppress within cooldown window
    if cooldown > 0 and out:
        deduped = [out[0]]
        last_ts = out[0]['we']
        for s in out[1:]:
            if s['we'] - last_ts >= cooldown:
                deduped.append(s)
                last_ts = s['we']
        out = deduped
    return out


def smart_money_scan(sm_addrs, window_sec=300, min_buyers=2, cooldown=0, cb=None):
    """Scan for tokens where multiple smart money wallets buy within a time window.
    Returns dict of {token_addr: list_of_triggers}.
    """
    if not sm_addrs:
        return {}
    if cb: cb(f"查询聪明钱交易 ({len(sm_addrs)}个地址)...")
    rows = ch_query("""
        SELECT mintAddress, toUnixTimestamp(trade_time), maker, buy_PriceInUSD, buy_AmountInUSD
        FROM pump_trade_data_3d
        WHERE maker IN %(addrs)s AND method='buy' AND buy_PriceInUSD > 0
        ORDER BY mintAddress, trade_time
    """, {'addrs': list(sm_addrs)})
    if cb: cb(f"聪明钱买入记录: {len(rows)}笔")
    if not rows:
        return {}

    # Group by token
    token_trades = defaultdict(list)
    for mint, ts, maker, price, amt in rows:
        token_trades[mint].append((int(ts), maker, float(price), float(amt)))

    if cb: cb(f"涉及 {len(token_trades)} 个代币, 扫描聚集买入...")

    results = {}
    for mint, trades in token_trades.items():
        trades.sort(key=lambda x: x[0])
        # Sliding window: find clusters of min_buyers unique SM wallets
        triggers = []
        left = 0
        for right in range(len(trades)):
            # Shrink window from left
            while left < right and trades[right][0] - trades[left][0] > window_sec:
                left += 1
            window = trades[left:right+1]
            unique_buyers = set(t[1] for t in window)
            if len(unique_buyers) >= min_buyers:
                ws = window[0][0]
                we = window[-1][0]
                prices = [t[2] for t in window]
                vols = [t[3] for t in window]
                cp = prices[-1]
                mcap = cp * 1e9
                triggers.append({
                    'ws': ws, 'we': we + 1,
                    'rise': 0,  # not applicable for SM signals
                    'mcap': round(mcap),
                    'vol': round(sum(vols)),
                    'vol_mcap': round(sum(vols)/mcap, 3) if mcap > 0 else 0,
                    'net_mcap': 0,
                    'ntx': len(window),
                    'big': sum(1 for t in window if t[3] >= 100),
                    'sm_buyers': len(unique_buyers),
                    'sm_names': list(unique_buyers)[:5],
                    'sm_total_amt': round(sum(vols), 1),
                })
        # Cooldown dedup
        if cooldown > 0 and triggers:
            deduped = [triggers[0]]
            last_ts = triggers[0]['we']
            for s in triggers[1:]:
                if s['we'] - last_ts >= cooldown:
                    deduped.append(s)
                    last_ts = s['we']
            triggers = deduped
        elif triggers:
            # Even without cooldown, dedup overlapping windows (keep first per cluster)
            deduped = [triggers[0]]
            last_ts = triggers[0]['we']
            for s in triggers[1:]:
                if s['ws'] >= last_ts:
                    deduped.append(s)
                    last_ts = s['we']
            triggers = deduped

        if triggers:
            results[mint] = triggers
    if cb: cb(f"找到 {sum(len(v) for v in results.values())} 个聪明钱信号, {len(results)} 个代币")
    return results


def compute_behavior(taddr, triggers, kol_set, sm_set, cb):
    if not triggers: return
    gws = min(t['ws'] for t in triggers)
    gwe = max(t['we'] for t in triggers)

    raw = ch_query("""
        SELECT toUnixTimestamp(trade_time), maker, method, buy_AmountInUSD
        FROM pump_trade_data_3d WHERE mintAddress=%(t)s
        AND trade_time >= toDateTime(%(t0)s) AND trade_time < toDateTime(%(t1)s)
    """, {'t': taddr, 't0': gws, 't1': gwe})
    rt = sorted([(int(r[0]), r[1], r[2], float(r[3] or 0)) for r in raw])

    all_buyers, all_makers = set(), set()
    for _, mk, mt, _ in rt:
        all_makers.add(mk)
        if mt == 'buy': all_buyers.add(mk)

    buyer_avg = {}
    if all_buyers:
        bl = list(all_buyers)
        for i in range(0, len(bl), 2000):
            for m, a in ch_query("""
                SELECT maker, avg(buy_AmountInUSD) FROM pump_trade_data_3d
                WHERE maker IN %(m)s AND method='buy'
                AND trade_time >= toDateTime(%(t0)s) AND trade_time < toDateTime(%(t1)s)
                GROUP BY maker
            """, {'m': bl[i:i+2000], 't0': gws-48*3600, 't1': gws}):
                buyer_avg[m] = float(a)

    maker_24h = {}
    if all_makers:
        ml = list(all_makers)
        for i in range(0, len(ml), 2000):
            for m, c in ch_query("""
                SELECT maker, count() FROM pump_trade_data_3d
                WHERE maker IN %(m)s
                AND trade_time >= toDateTime(%(t0)s) AND trade_time < toDateTime(%(t1)s)
                GROUP BY maker
            """, {'m': ml[i:i+2000], 't0': gws-24*3600, 't1': gws}):
                maker_24h[m] = int(c)

    for trig in triggers:
        ws, we = trig['ws'], trig['we']
        wt = [(ts, mk, mt, amt) for ts, mk, mt, amt in rt if ws <= ts < we]
        mk_s = defaultdict(lambda: {'bc':0,'sc':0,'bt':0.0,'st':0.0,'mb':0.0})
        for _, mk, mt, amt in wt:
            m = mk_s[mk]
            if mt=='buy': m['bc']+=1; m['bt']+=amt; m['mb']=max(m['mb'],amt)
            else: m['sc']+=1; m['st']+=amt

        trig['repeat'] = sum(1 for v in mk_s.values() if v['bc']>=2 and v['sc']==0)
        anom = 0
        for mk, v in mk_s.items():
            if v['bc']>0:
                ab = v['bt']/v['bc']
                h = buyer_avg.get(mk,0)
                if ab>=50 and h>0 and ab>=1.5*h: anom+=1
        trig['anomaly'] = anom
        trig['pure'] = sum(1 for v in mk_s.values() if v['bc']>0 and v['sc']==0)
        bw = [mk for mk,v in mk_s.items() if v['bc']>0]
        trig['lf_buy'] = sum(1 for mk in bw if maker_24h.get(mk,0)<20)
        ts_val = sum(v['st'] for v in mk_s.values() if v['sc']>0)
        lfs = sum(v['st'] for mk,v in mk_s.items() if v['sc']>0 and maker_24h.get(mk,0)<20)
        trig['lf_sell_r'] = round(lfs/ts_val,3) if ts_val>0 else 0

        # KOL / Smart money
        buyer_addrs = set(bw)
        trig['kol'] = len(buyer_addrs & kol_set) if kol_set else 0
        trig['sm'] = len(buyer_addrs & sm_set) if sm_set else 0

def compute_returns(taddr, triggers, entry_delay, hold_sec):
    if not triggers: return
    pt0 = min(t['we'] for t in triggers) + entry_delay
    pt1 = max(t['we'] for t in triggers) + entry_delay + hold_sec + 120
    prices = [(int(r[0]), float(r[1])) for r in ch_query("""
        SELECT toUnixTimestamp(trade_time), buy_PriceInUSD FROM pump_trade_data_3d
        WHERE mintAddress=%(t)s AND trade_time>=toDateTime(%(t0)s) AND trade_time<=toDateTime(%(t1)s)
        AND method='buy' AND buy_PriceInUSD>0 ORDER BY trade_time
    """, {'t': taddr, 't0': pt0, 't1': pt1})]

    for trig in triggers:
        ea = trig['we'] + entry_delay
        ep = ets = None
        for ts, p in prices:
            if ts >= ea: ep=p; ets=ts; break
        if ep is None or (ets-ea)>300:
            trig['ep']=None; trig['xp']=None; continue
        xa = ets + hold_sec
        xp = None
        for ts, p in prices:
            if ts >= xa: xp=p; break
        if xp is None:
            last = [p for ts,p in prices if ts>ets]
            xp = last[-1] if last else None
        trig['ep'] = round(ep, 10) if ep else None
        trig['xp'] = round(xp, 10) if xp else None


def compute_alltime_peak(bars, triggers):
    """Compute all-time high price after each trigger using bar high data."""
    from bisect import bisect_left
    bars = clean_bars(bars)
    if not bars or not triggers:
        for t in triggers: t['pp']=None; t['pt']=None
        return
    # Build (ts, high_price) sorted by time
    bar_highs = []
    for b in bars:
        ts = int(b[0])
        h = float(b[8]) if len(b) > 8 and b[8] else max(float(b[1]), float(b[2]))
        bar_highs.append((ts, h))
    bar_highs.sort(key=lambda x: x[0])
    n = len(bar_highs)
    # Suffix max: from index i to end, what's the max price and when
    suf_p = [0.0]*n; suf_ts = [0]*n
    suf_p[-1] = bar_highs[-1][1]; suf_ts[-1] = bar_highs[-1][0]
    for i in range(n-2, -1, -1):
        if bar_highs[i][1] > suf_p[i+1]:
            suf_p[i] = bar_highs[i][1]; suf_ts[i] = bar_highs[i][0]
        else:
            suf_p[i] = suf_p[i+1]; suf_ts[i] = suf_ts[i+1]
    ts_list = [bh[0] for bh in bar_highs]
    for trig in triggers:
        idx = bisect_left(ts_list, trig['we'])
        if idx < n:
            trig['pp'] = round(suf_p[idx], 10); trig['pt'] = suf_ts[idx]
        else:
            trig['pp'] = None; trig['pt'] = None


def format_bars_for_chart(bars, period=10):
    """Aggregate 1s bars to 10s OHLCV for chart (frontend further aggregates)."""
    agg = {}
    for b in bars:
        ts = int(b[0])
        pts = (ts // period) * period
        o, c = float(b[1]), float(b[2])
        h = float(b[8]) if len(b) > 8 and b[8] else max(o, c)
        l = float(b[9]) if len(b) > 9 and b[9] else min(o, c)
        vol = float(b[3] or 0)
        if pts not in agg:
            agg[pts] = {'o': o, 'h': h, 'l': l, 'c': c, 'v': vol}
        else:
            a = agg[pts]
            a['h'] = max(a['h'], h)
            a['l'] = min(a['l'], l)
            a['c'] = c
            a['v'] += vol
    return [{'t': ts, **v} for ts, v in sorted(agg.items())]

def analyze_tokens(tokens_dict, kol_set, sm_set, entry_delay, hold_sec, window_sec,
                   slide_sec, rise_min, vol_min, cooldown, cb):
    results = {}
    for tname, taddr in tokens_dict.items():
        cb(f"[{tname}] 获取K线...")
        bars = ch_query("""
            SELECT intDiv(toUnixTimestamp(trade_time),10)*10,
                argMinIf(buy_PriceInUSD,trade_time,method='buy'),
                argMaxIf(buy_PriceInUSD,trade_time,method='buy'),
                sum(buy_AmountInUSD),sumIf(buy_AmountInUSD,method='buy'),
                sumIf(buy_AmountInUSD,method='sell'),count(),
                countIf(method='buy' AND buy_AmountInUSD>=100),
                maxIf(buy_PriceInUSD, method='buy'),
                minIf(buy_PriceInUSD, method='buy')
            FROM pump_trade_data_3d WHERE mintAddress=%(t)s
            GROUP BY intDiv(toUnixTimestamp(trade_time),10)*10
            HAVING argMinIf(buy_PriceInUSD,trade_time,method='buy')>0
            AND argMaxIf(buy_PriceInUSD,trade_time,method='buy')>0
            ORDER BY intDiv(toUnixTimestamp(trade_time),10)*10
        """, {'t': taddr})
        cb(f"[{tname}] {len(bars)}条K线")
        if not bars: results[tname]=[]; continue

        ft = ch_query("SELECT min(toUnixTimestamp(trade_time)) FROM pump_trade_data_3d WHERE mintAddress=%(t)s",{'t':taddr})
        ft_ts = int(ft[0][0]) if ft and ft[0][0] else 0

        triggers = sliding_window_scan(bars, bar_sec=10, window_sec=window_sec,
            slide_sec=slide_sec, rise_min=rise_min, vol_min=vol_min, cooldown=cooldown)
        for t in triggers: t['age'] = t['we']-ft_ts if ft_ts>0 else 0
        cb(f"[{tname}] {len(triggers)}个触发")

        if triggers:
            cb(f"[{tname}] 行为分析...")
            compute_behavior(taddr, triggers, kol_set, sm_set, cb)
            cb(f"[{tname}] 收益计算...")
            compute_returns(taddr, triggers, entry_delay, hold_sec)
            cb(f"[{tname}] 历史最高...")
            compute_alltime_peak(bars, triggers)

        for t in triggers:
            t['time'] = datetime.fromtimestamp(t['we']).strftime('%m-%d %H:%M:%S')
            t['token'] = tname
        chart_bars = format_bars_for_chart(clean_bars(bars))
        cb(f"[{tname}] 完成! {len(triggers)}个触发, {len(chart_bars)}根K线")
        results[tname] = {'signals': triggers, 'bars': chart_bars}
    return results

def run_full_backtest(kol_set, sm_set, entry_delay, hold_sec, window_sec,
                     slide_sec, rise_min, vol_min, cooldown, cb):
    t0 = time.time()
    cb("获取数据时间范围...")
    tr = ch_query("SELECT min(trade_time),max(trade_time) FROM pump_trade_data_3d")
    cutoff = tr[0][1] - timedelta(days=2)
    cb(f"回测范围: {cutoff} ~ {tr[0][1]}")

    cb("获取10秒K线 (全量)...")
    bars_raw = ch_query("""
        SELECT mintAddress, intDiv(toUnixTimestamp(trade_time),10)*10,
            argMinIf(buy_PriceInUSD,trade_time,method='buy'),
            argMaxIf(buy_PriceInUSD,trade_time,method='buy'),
            sum(buy_AmountInUSD),sumIf(buy_AmountInUSD,method='buy'),
            sumIf(buy_AmountInUSD,method='sell'),count(),
            countIf(method='buy' AND buy_AmountInUSD>=100),
            maxIf(buy_PriceInUSD, method='buy'),
            minIf(buy_PriceInUSD, method='buy')
        FROM pump_trade_data_3d WHERE trade_time>=%(c)s
        GROUP BY mintAddress, intDiv(toUnixTimestamp(trade_time),10)*10
        HAVING argMinIf(buy_PriceInUSD,trade_time,method='buy')>0
        AND argMaxIf(buy_PriceInUSD,trade_time,method='buy')>0
        ORDER BY mintAddress, intDiv(toUnixTimestamp(trade_time),10)*10
    """, {'c': cutoff})
    cb(f"{len(bars_raw)}条K线 ({time.time()-t0:.0f}s)")

    token_bars = defaultdict(list)
    for r in bars_raw: token_bars[r[0]].append(r[1:])
    cb(f"{len(token_bars)}个代币")

    cb("滑动窗口扫描...")
    all_triggers = {}
    total = 0
    for i,(ta,bs) in enumerate(token_bars.items()):
        trigs = sliding_window_scan(bs, bar_sec=10, window_sec=window_sec,
            slide_sec=slide_sec, rise_min=rise_min, vol_min=vol_min, cooldown=cooldown)
        if trigs:
            for t in trigs: t['age']=0
            all_triggers[ta]=(bs,trigs); total+=len(trigs)
        if (i+1)%2000==0: cb(f"  {i+1}/{len(token_bars)}, {total}触发")
    cb(f"扫描完成: {total}触发, {len(all_triggers)}代币 ({time.time()-t0:.0f}s)")

    cb("行为分析...")
    done=0
    for ta,(bs,trigs) in all_triggers.items():
        compute_behavior(ta,trigs,kol_set,sm_set,cb); done+=1
        if done%20==0: cb(f"  行为 {done}/{len(all_triggers)} ({time.time()-t0:.0f}s)")
    cb(f"行为完成 ({time.time()-t0:.0f}s)")

    cb("收益+最高价...")
    done=0
    for ta,(bs,trigs) in all_triggers.items():
        compute_returns(ta,trigs,entry_delay,hold_sec)
        compute_alltime_peak(bs,trigs)
        done+=1
        if done%20==0: cb(f"  收益 {done}/{len(all_triggers)} ({time.time()-t0:.0f}s)")

    sigs = []
    for ta,(bs,trigs) in all_triggers.items():
        for t in trigs:
            t['time']=datetime.fromtimestamp(t['we']).strftime('%m-%d %H:%M:%S')
            t['token']=ta[:6]; t['addr']=ta
            sigs.append(t)
    sigs.sort(key=lambda x:x['we'])
    cb(f"全部完成! {len(sigs)}信号, 耗时{time.time()-t0:.0f}s")
    return {'__all__': sigs}


def run_smart_money_backtest(sm_set, kol_set, entry_delay, hold_sec,
                             sm_window, sm_min_buyers, cooldown, cb):
    """Backtest based on smart money clustering signals."""
    t0 = time.time()
    if not sm_set:
        cb("ERROR: 请先填写聪明钱地址"); return {}

    sm_triggers = smart_money_scan(sm_set, window_sec=sm_window,
                                   min_buyers=sm_min_buyers, cooldown=cooldown, cb=cb)
    if not sm_triggers:
        cb("未找到聪明钱聚集信号"); return {'__all__': []}

    # For each token with SM signals, get bars + compute returns
    cb(f"获取K线数据 ({len(sm_triggers)}代币)...")
    all_sigs = []
    done = 0
    for taddr, trigs in sm_triggers.items():
        bars = ch_query("""
            SELECT intDiv(toUnixTimestamp(trade_time),10)*10,
                argMinIf(buy_PriceInUSD,trade_time,method='buy'),
                argMaxIf(buy_PriceInUSD,trade_time,method='buy'),
                sum(buy_AmountInUSD),sumIf(buy_AmountInUSD,method='buy'),
                sumIf(buy_AmountInUSD,method='sell'),count(),
                countIf(method='buy' AND buy_AmountInUSD>=100),
                maxIf(buy_PriceInUSD, method='buy'),
                minIf(buy_PriceInUSD, method='buy')
            FROM pump_trade_data_3d WHERE mintAddress=%(t)s
            GROUP BY intDiv(toUnixTimestamp(trade_time),10)*10
            HAVING argMinIf(buy_PriceInUSD,trade_time,method='buy')>0
            AND argMaxIf(buy_PriceInUSD,trade_time,method='buy')>0
            ORDER BY intDiv(toUnixTimestamp(trade_time),10)*10
        """, {'t': taddr})

        ft = ch_query("SELECT min(toUnixTimestamp(trade_time)) FROM pump_trade_data_3d WHERE mintAddress=%(t)s",{'t':taddr})
        ft_ts = int(ft[0][0]) if ft and ft[0][0] else 0
        for t in trigs: t['age'] = t['we']-ft_ts if ft_ts>0 else 0

        if trigs and bars:
            compute_behavior(taddr, trigs, kol_set, sm_set, cb)
            compute_returns(taddr, trigs, entry_delay, hold_sec)
            compute_alltime_peak(bars, trigs)

        for t in trigs:
            t['time'] = datetime.fromtimestamp(t['we']).strftime('%m-%d %H:%M:%S')
            t['token'] = taddr[:6]; t['addr'] = taddr
            all_sigs.append(t)

        done += 1
        if done % 10 == 0:
            cb(f"  处理 {done}/{len(sm_triggers)} ({time.time()-t0:.0f}s)")

    all_sigs.sort(key=lambda x: x['we'])
    cb(f"完成! {len(all_sigs)}信号, {len(sm_triggers)}代币, 耗时{time.time()-t0:.0f}s")
    return {'__all__': all_sigs}


# ── Routes ───────────────────────────────────────────────────────────────────
jobs = {}

def json_safe(obj):
    """Make object JSON serializable (handle Decimal etc)."""
    if isinstance(obj, dict):
        return {k: json_safe(v) for k, v in obj.items()}
    elif isinstance(obj, (list, tuple)):
        return [json_safe(v) for v in obj]
    elif hasattr(obj, 'as_tuple'):  # Decimal
        return float(obj)
    return obj

@app.route('/')
def index():
    resp = Response(render_template_string(HTML), mimetype='text/html')
    resp.headers['Cache-Control'] = 'no-cache, no-store, must-revalidate'
    return resp

@app.route('/start', methods=['POST'])
def start_job():
    d = request.json
    mode = d.get('mode','single')
    jid = str(int(time.time()*1000))
    jobs[jid] = {'p':[],'s':'running','d':None}

    kol_set = set(a.strip() for a in d.get('kol','').split('\n') if a.strip())
    sm_set = set(a.strip() for a in d.get('sm','').split('\n') if a.strip())
    entry_delay = int(d.get('entry_delay', 2))
    hold_sec = int(d.get('hold_sec', 180))
    window_sec = int(d.get('window_sec', 60))
    slide_sec = int(d.get('slide_sec', 10))
    rise_min = float(d.get('rise_min', 10)) / 100  # UI sends %, convert to ratio
    vol_min = float(d.get('vol_min', 5000))
    cooldown = int(d.get('cooldown', 0))
    signal_type = d.get('signal_type', 'volume')  # 'volume' or 'smart_money'
    sm_window = int(d.get('sm_window', 300))
    sm_min_buyers = int(d.get('sm_min_buyers', 2))

    def run():
        def cb(m): jobs[jid]['p'].append(m)
        try:
            if signal_type == 'smart_money':
                r = run_smart_money_backtest(sm_set, kol_set, entry_delay, hold_sec,
                                            sm_window, sm_min_buyers, cooldown, cb)
            elif mode=='single':
                lines = [l.strip() for l in d.get('tokens','').split('\n') if l.strip()][:10]
                td={}
                for l in lines:
                    ps=l.split()
                    if len(ps)>=2: td[ps[0]]=ps[1]
                    else: td[ps[0][:6]]=ps[0]
                r = analyze_tokens(td, kol_set, sm_set, entry_delay, hold_sec, window_sec,
                                   slide_sec, rise_min, vol_min, cooldown, cb)
            else:
                r = run_full_backtest(kol_set, sm_set, entry_delay, hold_sec, window_sec,
                                     slide_sec, rise_min, vol_min, cooldown, cb)
            jobs[jid]['d']=r; jobs[jid]['s']='done'
        except Exception as e:
            jobs[jid]['p'].append(f"ERROR: {e}\n{traceback.format_exc()}")
            jobs[jid]['s']='error'
    threading.Thread(target=run,daemon=True).start()
    return jsonify({'job_id':jid})

@app.route('/progress/<jid>')
def progress(jid):
    def gen():
        sent=0
        while True:
            j=jobs.get(jid,{})
            msgs=j.get('p',[])
            while sent<len(msgs):
                yield f"data:{json.dumps({'type':'log','msg':msgs[sent]})}\n\n"; sent+=1
            if j.get('s')=='done':
                yield f"data:{json.dumps({'type':'done','data':json_safe(j['d'])})}\n\n"; break
            elif j.get('s')=='error':
                yield f"data:{json.dumps({'type':'error'})}\n\n"; break
            time.sleep(0.5)
    return Response(gen(),mimetype='text/event-stream',
                    headers={'Cache-Control':'no-cache','X-Accel-Buffering':'no'})

# ── Optimization ──────────────────────────────────────────────────────────────

@app.route('/optimize', methods=['POST'])
def optimize_endpoint():
    d = request.json
    jid = d.get('job_id')
    sb = float(d.get('sb', 2)) / 100
    ss = float(d.get('ss', 2)) / 100

    job = jobs.get(jid)
    if not job or job['s'] != 'done' or not job['d']:
        return jsonify({'error': '请先完成分析'})

    raw = job['d']
    all_sigs = []
    if '__all__' in raw:
        all_sigs = raw['__all__']
    else:
        for v in raw.values():
            sigs = v.get('signals', v) if isinstance(v, dict) else v
            if isinstance(sigs, list):
                all_sigs.extend(sigs)

    valid = [s for s in all_sigs if s.get('ep') and s.get('xp')]
    if len(valid) < 20:
        return jsonify({'error': f'有效信号太少 ({len(valid)}), 至少需要20个'})

    for s in valid:
        buy = s['ep'] * (1 + sb)
        sell = s['xp'] * (1 - ss)
        s['_ret'] = (sell - buy) / buy * 100

    valid.sort(key=lambda s: s.get('we', 0))
    split = int(len(valid) * 0.7)
    train, test = valid[:split], valid[split:]

    oid = str(int(time.time() * 1000))
    jobs[oid] = {'p': [], 's': 'running', 'd': None}

    def run_opt():
        import optuna, math
        optuna.logging.set_verbosity(optuna.logging.WARNING)
        cb = lambda m: jobs[oid]['p'].append(m)

        # Baseline stats (no filter)
        def calc(sigs):
            if not sigs: return {'n':0,'wr':0,'pnl':0,'avg':0}
            pnl = sum(s['_ret'] for s in sigs)
            wins = sum(1 for s in sigs if s['_ret'] > 0)
            return {'n':len(sigs), 'wr':round(wins/len(sigs)*100,1),
                    'pnl':round(pnl,1), 'avg':round(pnl/len(sigs),2)}

        base_tr = calc(train)
        base_te = calc(test)
        cb(f"训练集: {len(train)} 信号, WR {base_tr['wr']}%, 平均收益 {base_tr['avg']}%")
        cb(f"验证集: {len(test)} 信号, WR {base_te['wr']}%, 平均收益 {base_te['avg']}%")

        min_n = max(10, int(len(train) * 0.03))  # at least 3% of training set
        cb(f"最少信号数: {min_n}")

        def filt(sigs, p):
            out = sigs
            if p['rise_min'] > 10:
                out = [s for s in out if s.get('rise',0) >= p['rise_min']]
            if p['mcap_min'] > 0:
                out = [s for s in out if s.get('mcap',0) >= p['mcap_min']]
            if p['vol_mcap'] > 0:
                out = [s for s in out if s.get('vol_mcap',0) >= p['vol_mcap']]
            if p['net_mcap'] > 0:
                out = [s for s in out if s.get('net_mcap',0) >= p['net_mcap']]
            if p['big'] > 0:
                out = [s for s in out if s.get('big',0) >= p['big']]
            if p['repeat'] > 0:
                out = [s for s in out if s.get('repeat',0) > p['repeat']]
            if p['anomaly'] > 0:
                out = [s for s in out if s.get('anomaly',0) >= p['anomaly']]
            if p['lf_buy'] > 0:
                out = [s for s in out if s.get('lf_buy',0) >= p['lf_buy']]
            if p['lf_sell_r'] < 1.0:
                out = [s for s in out if s.get('lf_sell_r',1) < p['lf_sell_r']]
            if p.get('age_min', 0) > 0:
                out = [s for s in out if s.get('age',0) >= p['age_min']]
            return out

        def objective(trial):
            p = {
                'rise_min': trial.suggest_float('rise_min', 10, 60, step=2),
                'mcap_min': trial.suggest_int('mcap_min', 0, 100000, step=2000),
                'age_min': trial.suggest_int('age_min', 0, 600, step=30),
                'vol_mcap': trial.suggest_float('vol_mcap', 0, 0.3, step=0.02),
                'net_mcap': trial.suggest_float('net_mcap', 0, 0.05, step=0.005),
                'big': trial.suggest_int('big', 0, 15),
                'repeat': trial.suggest_int('repeat', 0, 10),
                'anomaly': trial.suggest_int('anomaly', 0, 8),
                'lf_buy': trial.suggest_int('lf_buy', 0, 8),
                'lf_sell_r': trial.suggest_float('lf_sell_r', 0.1, 1.0, step=0.05),
            }

            passed = filt(train, p)
            n = len(passed)
            if n < min_n: return -9999

            avg_ret = sum(s['_ret'] for s in passed) / n
            wins = sum(1 for s in passed if s['_ret'] > 0)
            wr = wins / n

            # Core objective: avg return per signal × quality factor
            # - avg_ret: higher is better (per-signal profitability)
            # - wr bonus: reward consistency (50% WR gets 1.0x, 70% gets 1.4x)
            # - log(n) factor: mild preference for more signals (diminishing returns)
            # - Must beat baseline avg return to score positive
            score = avg_ret * (0.5 + wr) * math.log(n + 1)
            return score

        study = optuna.create_study(direction='maximize',
            sampler=optuna.samplers.TPESampler(seed=42, n_startup_trials=50))

        n_trials = 1000
        for i in range(0, n_trials, 100):
            study.optimize(objective, n_trials=100, show_progress_bar=False)
            cb(f"优化进度: {min(i+100, n_trials)}/{n_trials}, best_score={study.best_value:.1f}")

        # Collect top 10 unique results
        seen = set()
        top = []
        for t in sorted(study.trials, key=lambda t: t.value if t.value else -9999, reverse=True):
            if t.value is None or t.value <= -9999: continue
            p = t.params
            fp = {
                'rise_min': p['rise_min'], 'mcap_min': p['mcap_min'],
                'age_min': p['age_min'],
                'vol_mcap': p['vol_mcap'], 'net_mcap': p['net_mcap'],
                'big': p['big'], 'repeat': p['repeat'], 'anomaly': p['anomaly'],
                'lf_buy': p['lf_buy'], 'lf_sell_r': p['lf_sell_r'],
            }
            key = tuple(sorted(fp.items()))
            if key in seen: continue
            seen.add(key)

            tr_passed = filt(train, fp)
            te_passed = filt(test, fp)
            tr = calc(tr_passed)
            te = calc(te_passed)

            # Only include if avg return beats baseline on training
            if tr['avg'] <= base_tr['avg']: continue

            top.append({'params': fp, 'train': tr, 'valid': te, 'score': round(t.value, 1)})
            if len(top) >= 10: break

        if not top:
            cb("未找到比基准更优的参数组合 — 当前数据下不筛选可能是最优策略")
        else:
            cb(f"完成! {len(top)} 组比基准更优的参数")

        jobs[oid]['d'] = {
            'results': top,
            'baseline': {'train': base_tr, 'valid': base_te},
            'train_n': len(train), 'valid_n': len(test),
        }
        jobs[oid]['s'] = 'done'

    threading.Thread(target=run_opt, daemon=True).start()
    return jsonify({'job_id': oid})


@app.route('/fit_selected', methods=['POST'])
def fit_selected_endpoint():
    """Find filter params that best match user-selected signals."""
    d = request.json
    jid = d.get('job_id')
    sel_keys = set(d.get('selected', []))  # set of "token:we" keys

    job = jobs.get(jid)
    if not job or job['s'] != 'done' or not job['d']:
        return jsonify({'error': '请先完成分析'})

    raw = job['d']
    all_sigs = []
    if '__all__' in raw:
        all_sigs = raw['__all__']
    else:
        for v in raw.values():
            sigs = v.get('signals', v) if isinstance(v, dict) else v
            if isinstance(sigs, list):
                all_sigs.extend(sigs)

    if not all_sigs:
        return jsonify({'error': '无信号数据'})

    # Label signals: 1=selected, 0=not selected
    for s in all_sigs:
        key = (s.get('addr') or s.get('token', '')) + ':' + str(s.get('we', 0))
        s['_label'] = 1 if key in sel_keys else 0

    pos = [s for s in all_sigs if s['_label'] == 1]
    neg = [s for s in all_sigs if s['_label'] == 0]
    if len(pos) < 2:
        return jsonify({'error': f'至少选择2个信号 (当前{len(pos)}个)'})

    oid = str(int(time.time() * 1000))
    jobs[oid] = {'p': [], 's': 'running', 'd': None}

    def run_fit():
        import optuna, math
        import numpy as np
        optuna.logging.set_verbosity(optuna.logging.WARNING)
        cb = lambda m: jobs[oid]['p'].append(m)
        cb(f"选中 {len(pos)} 个信号, 未选 {len(neg)} 个")

        # ── Per-feature distribution analysis ──
        features = ['rise','mcap','vol_mcap','net_mcap','ntx','big','repeat','anomaly','pure','lf_buy','lf_sell_r','age']
        feat_labels = ['涨幅%','市值','v/m','net/m','TX','大额','重复','异常','纯买','低频买','低频卖%','年龄s']
        dist = []
        for fi, feat in enumerate(features):
            pv = [s.get(feat, 0) or 0 for s in pos]
            nv = [s.get(feat, 0) or 0 for s in neg]
            pm = sum(pv)/len(pv) if pv else 0
            nm = sum(nv)/len(nv) if nv else 0
            pmed = sorted(pv)[len(pv)//2] if pv else 0
            nmed = sorted(nv)[len(nv)//2] if nv else 0
            pmin = min(pv) if pv else 0
            pmax = max(pv) if pv else 0
            dist.append({
                'name': feat, 'label': feat_labels[fi],
                'pos_mean': round(pm, 3), 'neg_mean': round(nm, 3),
                'pos_med': round(pmed, 3), 'neg_med': round(nmed, 3),
                'pos_min': round(pmin, 3), 'pos_max': round(pmax, 3),
                'diff': round(pm - nm, 3),
            })
        cb("特征分布分析完成")

        # ── Optuna: maximize F1 or recall@precision ──
        def filt(sigs, p):
            out = sigs
            if p.get('rise_min', 0) > 0:
                out = [s for s in out if s.get('rise', 0) >= p['rise_min']]
            if p.get('mcap_min', 0) > 0:
                out = [s for s in out if s.get('mcap', 0) >= p['mcap_min']]
            if p.get('mcap_max', 0) > 0:
                out = [s for s in out if s.get('mcap', 0) <= p['mcap_max']]
            if p.get('age_min', 0) > 0:
                out = [s for s in out if s.get('age', 0) >= p['age_min']]
            if p.get('vol_mcap', 0) > 0:
                out = [s for s in out if s.get('vol_mcap', 0) >= p['vol_mcap']]
            if p.get('net_mcap', 0) > 0:
                out = [s for s in out if s.get('net_mcap', 0) >= p['net_mcap']]
            if p.get('big', 0) > 0:
                out = [s for s in out if s.get('big', 0) >= p['big']]
            if p.get('repeat', 0) > 0:
                out = [s for s in out if s.get('repeat', 0) > p['repeat']]
            if p.get('anomaly', 0) > 0:
                out = [s for s in out if s.get('anomaly', 0) >= p['anomaly']]
            if p.get('lf_buy', 0) > 0:
                out = [s for s in out if s.get('lf_buy', 0) >= p['lf_buy']]
            if p.get('lf_sell_r', 1) < 1.0:
                out = [s for s in out if s.get('lf_sell_r', 1) < p['lf_sell_r']]
            return out

        # Determine reasonable search ranges from selected signals
        def pct(vals, q):
            s = sorted(vals)
            idx = max(0, int(len(s) * q) - 1)
            return s[idx]

        pos_rise = [s.get('rise', 0) or 0 for s in pos]
        pos_mcap = [s.get('mcap', 0) or 0 for s in pos]
        pos_age = [s.get('age', 0) or 0 for s in pos]

        def objective(trial):
            p = {
                'rise_min': trial.suggest_float('rise_min', 0, max(80, max(pos_rise)*1.2), step=2),
                'mcap_min': trial.suggest_int('mcap_min', 0, max(200000, int(max(pos_mcap)*1.2)), step=1000),
                'mcap_max': trial.suggest_int('mcap_max', 0, max(500000, int(max(pos_mcap)*2)), step=5000),
                'age_min': trial.suggest_int('age_min', 0, max(1200, int(max(pos_age)*1.2)), step=20),
                'vol_mcap': trial.suggest_float('vol_mcap', 0, 0.5, step=0.01),
                'net_mcap': trial.suggest_float('net_mcap', -0.05, 0.1, step=0.005),
                'big': trial.suggest_int('big', 0, 20),
                'repeat': trial.suggest_int('repeat', 0, 15),
                'anomaly': trial.suggest_int('anomaly', 0, 10),
                'lf_buy': trial.suggest_int('lf_buy', 0, 10),
                'lf_sell_r': trial.suggest_float('lf_sell_r', 0.05, 1.0, step=0.05),
            }
            # mcap_max=0 means no upper limit
            if p['mcap_max'] == 0: p['mcap_max'] = 0

            passed = filt(all_sigs, p)
            if not passed: return -9999

            tp = sum(1 for s in passed if s['_label'] == 1)
            fp = sum(1 for s in passed if s['_label'] == 0)
            fn = len(pos) - tp

            precision = tp / (tp + fp) if (tp + fp) > 0 else 0
            recall = tp / (tp + fn) if (tp + fn) > 0 else 0

            if precision + recall == 0: return -9999
            f1 = 2 * precision * recall / (precision + recall)

            # Weight recall slightly more (user wants to HIT their picks)
            return 0.6 * recall + 0.4 * precision

        study = optuna.create_study(direction='maximize',
            sampler=optuna.samplers.TPESampler(seed=42, n_startup_trials=50))

        n_trials = 1000
        for i in range(0, n_trials, 200):
            study.optimize(objective, n_trials=200, show_progress_bar=False)
            cb(f"搜索进度: {min(i+200, n_trials)}/{n_trials}, best={study.best_value:.3f}")

        # Collect top results
        seen = set()
        top = []
        for t in sorted(study.trials, key=lambda t: t.value if t.value else -9999, reverse=True):
            if t.value is None or t.value <= 0: continue
            p = t.params
            fp = {k: p[k] for k in ['rise_min','mcap_min','mcap_max','age_min','vol_mcap','net_mcap',
                                     'big','repeat','anomaly','lf_buy','lf_sell_r']}
            key = tuple(sorted(fp.items()))
            if key in seen: continue
            seen.add(key)

            passed = filt(all_sigs, fp)
            tp = sum(1 for s in passed if s['_label'] == 1)
            fp_cnt = sum(1 for s in passed if s['_label'] == 0)
            fn = len(pos) - tp

            prec = round(tp / (tp + fp_cnt) * 100, 1) if (tp + fp_cnt) > 0 else 0
            rec = round(tp / len(pos) * 100, 1) if pos else 0
            f1 = round(2 * prec * rec / (prec + rec), 1) if (prec + rec) > 0 else 0

            top.append({
                'params': fp,
                'tp': tp, 'fp': fp_cnt, 'fn': fn,
                'total_pass': tp + fp_cnt,
                'precision': prec, 'recall': rec, 'f1': f1,
            })
            if len(top) >= 5: break

        cb(f"完成! 找到 {len(top)} 组最优条件")
        jobs[oid]['d'] = {
            'results': top, 'dist': dist,
            'pos_n': len(pos), 'neg_n': len(neg),
        }
        jobs[oid]['s'] = 'done'

    threading.Thread(target=run_fit, daemon=True).start()
    return jsonify({'job_id': oid})


# ── HTML (OKX-style) ────────────────────────────────────────────────────────
HTML = r"""
<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<title>信号分析器</title>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
<script src="https://unpkg.com/lightweight-charts@4.1.0/dist/lightweight-charts.standalone.production.js"></script>
<style>
:root {
    --bg: #121212; --card: #1a1a1a; --card2: #222; --border: #2a2a2a;
    --text1: #fff; --text2: #a0a0a0; --text3: #666;
    --green: #00b853; --green-bg: rgba(0,184,83,0.08); --green-dim: #0d3a1f;
    --red: #ef454a; --red-bg: rgba(239,69,74,0.08);
    --blue: #4da2ff; --yellow: #ffc700;
    --accent: #00b853;
}
* { margin:0; padding:0; box-sizing:border-box; }
body { background:var(--bg); color:var(--text1); font-family:'Inter',system-ui,-apple-system,sans-serif; font-size:13px; }

.hdr { height:56px; background:var(--card); border-bottom:1px solid var(--border);
       display:flex; align-items:center; padding:0 24px; gap:0; }
.logo { font-size:18px; font-weight:700; color:var(--text1); margin-right:40px; }
.logo span { color:var(--accent); }
.tab { height:56px; line-height:56px; padding:0 20px; font-size:14px; font-weight:600;
       color:var(--text3); cursor:pointer; border-bottom:2px solid transparent; transition:all .15s; }
.tab:hover { color:var(--text2); }
.tab.on { color:var(--text1); border-color:var(--accent); }

.wrap { display:flex; height:calc(100vh - 56px); }
.side { width:280px; min-width:280px; background:var(--card); border-right:1px solid var(--border);
        padding:16px; overflow-y:auto; }
.main { flex:1; overflow-y:auto; padding:20px; }

.sec { margin-bottom:16px; }
.sec-t { font-size:11px; font-weight:700; color:var(--text3); text-transform:uppercase;
         letter-spacing:.5px; margin-bottom:8px; }

textarea { width:100%; background:var(--bg); color:var(--text1); border:1px solid var(--border);
           border-radius:8px; padding:10px; font-family:'Inter',monospace; font-size:12px;
           resize:vertical; transition:border .15s; }
textarea:focus { outline:none; border-color:var(--accent); }
textarea::placeholder { color:var(--text3); }

.btn { width:100%; padding:10px 0; border:none; border-radius:8px; font-size:14px;
       font-weight:600; cursor:pointer; transition:all .15s; margin-top:8px; }
.btn-g { background:var(--green); color:#fff; }
.btn-g:hover { background:#00cf5f; }
.btn-b { background:var(--blue); color:#fff; }
.btn-b:hover { background:#5fb4ff; }
.btn:disabled { background:var(--card2); color:var(--text3); cursor:not-allowed; }

.pr { display:flex; align-items:center; margin-bottom:6px; gap:6px; }
.pr-l { width:80px; font-size:12px; color:var(--text2); flex-shrink:0; }
.pr input[type=range] { flex:1; -webkit-appearance:none; height:3px; background:var(--border);
    border-radius:2px; outline:none; }
.pr input[type=range]::-webkit-slider-thumb { -webkit-appearance:none; width:14px; height:14px;
    background:var(--accent); border-radius:50%; cursor:pointer; border:2px solid var(--bg); }
.pr input[type=number] { width:68px; background:var(--bg); color:var(--text1); border:1px solid var(--border);
    border-radius:6px; padding:3px 5px; font-size:12px; text-align:right; font-family:'Inter',sans-serif; }
.pr input[type=number]:focus { outline:none; border-color:var(--accent); }

.prog { background:var(--card); border:1px solid var(--border); border-radius:10px;
        padding:12px 16px; margin-bottom:16px; max-height:150px; overflow-y:auto;
        font-size:12px; display:none; }
.prog.show { display:block; }
.prog div { color:var(--text3); line-height:1.6; }

.sum { display:flex; gap:2px; margin-bottom:16px; flex-wrap:wrap; }
.sum-i { background:var(--card); border:1px solid var(--border); border-radius:10px;
         padding:10px 16px; min-width:110px; }
.sum-l { font-size:11px; color:var(--text3); margin-bottom:2px; }
.sum-v { font-size:18px; font-weight:700; }

.th { background:var(--card); border:1px solid var(--border); border-radius:10px 10px 0 0;
      padding:12px 16px; display:flex; align-items:center; gap:16px; flex-wrap:wrap; }
.th-n { font-size:15px; font-weight:700; color:var(--yellow); }
.th-s { font-size:12px; color:var(--text2); }
.th-s b { color:var(--text1); font-weight:600; }
.th-s .g { color:var(--green); }
.th-s .r { color:var(--red); }

/* Chart container */
.chart-wrap { border:1px solid var(--border); border-top:none; background:var(--card);
              padding:8px; position:relative; }
.chart-box { width:100%; height:350px; }
.tf-bar { display:flex; gap:4px; margin-bottom:6px; }
.tf-btn { padding:4px 10px; font-size:11px; font-weight:600; color:var(--text3);
          background:var(--bg); border:1px solid var(--border); border-radius:6px;
          cursor:pointer; transition:all .15s; }
.tf-btn:hover { color:var(--text2); border-color:var(--text3); }
.tf-btn.on { color:var(--text1); background:var(--accent); border-color:var(--accent); }

.tw { border:1px solid var(--border); border-top:none; border-radius:0 0 10px 10px;
      overflow:hidden; margin-bottom:20px; }
table { width:100%; border-collapse:collapse; }
th { background:var(--card2); color:var(--text2); padding:8px 4px; font-size:11px;
     font-weight:600; border-bottom:1px solid var(--border); position:sticky; top:0;
     white-space:nowrap; text-align:center; }
td { padding:6px 4px; text-align:center; font-size:12px; border-bottom:1px solid #1f1f1f;
     white-space:nowrap; font-variant-numeric:tabular-nums; }
tr.p { background:var(--green-bg); }
tr.p:hover { background:rgba(0,184,83,0.14); }
tr.f { opacity:0.2; }
tr.f:hover { opacity:0.6; background:var(--card2); }
.g { color:var(--green); font-weight:600; }
.r { color:var(--red); font-weight:600; }
.d { color:var(--text3); }

.tab-c { display:none; }
.tab-c.on { display:block; }

/* Selection */
tr.sel { background:rgba(77,162,255,0.12) !important; }
tr.sel:hover { background:rgba(77,162,255,0.18) !important; }
.sig-cb { accent-color:var(--blue); cursor:pointer; width:14px; height:14px; }
.sel-bar { display:flex; align-items:center; gap:12px; margin-bottom:12px; padding:10px 16px;
           background:var(--card); border:1px solid var(--border); border-radius:10px; }
.sel-bar .cnt { color:var(--blue); font-weight:700; font-size:16px; }
.fit-btn { padding:6px 16px; font-size:12px; font-weight:600; background:var(--blue);
           color:#fff; border:none; border-radius:6px; cursor:pointer; display:none; }
.fit-btn:hover { background:#5fb4ff; }
.fit-btn:disabled { background:var(--card2); color:var(--text3); cursor:not-allowed; }

/* Fit results */
.fit-panel { background:var(--card); border:1px solid var(--border); border-radius:10px;
             padding:16px; margin-bottom:16px; }
.fit-panel h3 { font-size:14px; font-weight:700; color:var(--blue); margin-bottom:12px; }
.fit-dist { display:grid; grid-template-columns:repeat(auto-fill,minmax(200px,1fr)); gap:8px; margin-bottom:14px; }
.fit-dist-item { background:var(--bg); border-radius:8px; padding:10px; }
.fit-dist-item .label { font-size:10px; color:var(--text3); margin-bottom:4px; }
.fit-dist-item .bars { display:flex; gap:2px; height:30px; align-items:flex-end; }
.fit-dist-item .bar-g { background:var(--green); border-radius:2px 2px 0 0; min-width:4px; }
.fit-dist-item .bar-r { background:var(--red); border-radius:2px 2px 0 0; min-width:4px; opacity:0.4; }
.fit-dist-item .vals { font-size:11px; color:var(--text2); margin-top:4px; }
.fit-dist-item .vals .g { color:var(--green); }
.fit-dist-item .vals .r { color:var(--red); opacity:0.6; }
.fit-thresh { color:var(--yellow); font-weight:700; font-size:12px; }

/* Optimization panel */
.opt-panel { background:var(--card); border:1px solid var(--border); border-radius:10px;
             padding:16px; margin-bottom:16px; }
.opt-panel h3 { font-size:14px; font-weight:700; color:var(--yellow); margin-bottom:12px; }
.opt-panel .desc { font-size:11px; color:var(--text3); margin-bottom:10px; line-height:1.5; }
.opt-table { width:100%; border-collapse:collapse; font-size:11px; }
.opt-table th { background:var(--card2); color:var(--text2); padding:6px 4px; font-size:10px;
                font-weight:600; border-bottom:1px solid var(--border); text-align:center; white-space:nowrap; }
.opt-table td { padding:5px 4px; text-align:center; border-bottom:1px solid #1f1f1f; white-space:nowrap; }
.opt-table tr:hover { background:var(--card2); }
.opt-table tr.best { background:var(--green-bg); }
.opt-apply { padding:3px 10px; font-size:10px; font-weight:600; background:var(--accent);
             color:#fff; border:none; border-radius:4px; cursor:pointer; }
.opt-apply:hover { background:#00cf5f; }

/* Help */
.help-btn { width:28px; height:28px; border-radius:50%; background:var(--card2); border:1px solid var(--border);
            color:var(--text2); font-size:14px; font-weight:700; display:flex; align-items:center;
            justify-content:center; cursor:pointer; transition:all .15s; }
.help-btn:hover { background:var(--accent); color:#fff; border-color:var(--accent); }
.help-modal { display:none; position:fixed; inset:0; background:rgba(0,0,0,0.6); z-index:999;
              align-items:center; justify-content:center; }
.help-box { background:var(--card); border:1px solid var(--border); border-radius:14px;
            padding:24px; max-width:640px; width:90%; max-height:80vh; overflow-y:auto; }
.help-body h3 { font-size:13px; font-weight:700; color:var(--accent); margin:14px 0 6px 0; }
.help-body h3:first-child { margin-top:0; }
.help-body p { font-size:12px; color:var(--text2); line-height:1.6; margin:4px 0; }
.help-body ul { font-size:12px; color:var(--text2); line-height:1.7; padding-left:18px; margin:4px 0; }
.help-body b { color:var(--text1); }

::-webkit-scrollbar { width:6px; }
::-webkit-scrollbar-track { background:var(--bg); }
::-webkit-scrollbar-thumb { background:var(--border); border-radius:3px; }
</style>
</head>
<body>

<div class="hdr">
    <div class="logo">Signal<span>Analyzer</span></div>
    <div class="tab on" data-t="single" onclick="stab('single')">单笔分析</div>
    <div class="tab" data-t="bt" onclick="stab('bt')">全量回测</div>
    <div style="flex:1"></div>
    <div class="help-btn" onclick="document.getElementById('help-modal').style.display='flex'">?</div>
</div>

<div class="help-modal" id="help-modal" onclick="if(event.target===this)this.style.display='none'">
<div class="help-box">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:16px">
        <h2 style="font-size:16px;font-weight:700;color:var(--text1);margin:0">使用说明</h2>
        <span style="cursor:pointer;color:var(--text3);font-size:20px" onclick="document.getElementById('help-modal').style.display='none'">&times;</span>
    </div>
    <div class="help-body">
        <h3>一、两种信号场景</h3>
        <p><b>量能突破</b> — 在滑动窗口内检测价格涨幅+交易量突破</p>
        <ul>
            <li>窗口: 计算涨幅的时间跨度 (默认60秒)</li>
            <li>滑动步长: 窗口移动间隔，等于窗口=自然K线 (默认10秒)</li>
            <li>涨幅阈值: 窗口内价格涨幅门槛 (默认10%)</li>
            <li>交易额阈值: 窗口内最低交易额 (默认$5000)</li>
        </ul>
        <p><b>聪明钱聚集</b> — 多个聪明钱钱包在时间窗口内买入同一代币</p>
        <ul>
            <li>需要在下方"聪明钱地址"框填入钱包地址</li>
            <li>时间窗口: 聚集检测的时间范围 (默认300秒)</li>
            <li>最少人数: 触发信号的最少不同钱包数 (默认2)</li>
        </ul>

        <h3>二、参数说明</h3>
        <p><b>过滤参数</b> (实时调整，绿色行=通过，灰色行=被过滤)</p>
        <ul>
            <li>vol/mcap: 交易量/市值比</li>
            <li>net/mcap: 净买入/市值比</li>
            <li>大额买: 单笔>=100U的买入数</li>
            <li>重复买入: 同一地址买>=2次且未卖的数量</li>
            <li>异常买家: 本次买入额>=1.5倍历史均值的人数</li>
            <li>低频买/卖: 24h内交易<20次的用户</li>
        </ul>
        <p><b>交易参数</b> (改后需重新分析)</p>
        <ul>
            <li>入场延迟: 信号触发后等多久买入</li>
            <li>持有时间: 买入后持有多久卖出</li>
            <li>滑点: 模拟买卖价格损耗</li>
        </ul>

        <h3>三、功能</h3>
        <ul>
            <li><b>单笔分析</b>: 输入代币地址，查看信号+K线图</li>
            <li><b>全量回测</b>: 扫描最近2天所有代币</li>
            <li><b>勾选信号</b>: 勾选你认为好的信号，点"分析选中"找最优条件</li>
            <li><b>智能优化</b>: 贝叶斯搜索1000轮找最优过滤参数</li>
            <li><b>K线图</b>: Y轴=市值，绿色箭头=通过信号，灰色=被过滤</li>
            <li><b>冷却去重</b>: 同一代币N秒内只保留第一个信号</li>
        </ul>

        <h3>四、表格列说明</h3>
        <table style="width:100%;font-size:11px;border-collapse:collapse">
            <tr><td style="padding:3px;color:var(--green)">收益%</td><td style="padding:3px">按持有时间+滑点计算的实际收益</td></tr>
            <tr><td style="padding:3px;color:var(--green)">最高涨幅%</td><td style="padding:3px">信号后代币历史最高价对应的收益 (不限时间)</td></tr>
            <tr><td style="padding:3px">纯买</td><td style="padding:3px">窗口内只买未卖的地址数</td></tr>
            <tr><td style="padding:3px">年龄s</td><td style="padding:3px">代币从第一笔交易到信号触发的时间</td></tr>
        </table>
    </div>
</div>
</div>

<div class="wrap">
<div class="side">
    <div id="si" class="sec tab-c on">
        <div class="sec-t">合约地址</div>
        <textarea id="tokens" rows="5" placeholder="名称 地址 (每行一个, 最多10个)&#10;Bq9D Bq9D4BbhVR4kL1qS...pump"></textarea>
        <button class="btn btn-g" id="sbtn" onclick="go('single')">开始分析</button>
        <button class="btn btn-b" id="sobtn" onclick="runOptimize()" style="display:none;margin-top:6px">智能优化参数</button>
    </div>
    <div id="bi" class="sec tab-c">
        <div class="sec-t">全量回测 (最近2天)</div>
        <button class="btn btn-b" id="bbtn" onclick="go('backtest')">开始全量回测</button>
        <button class="btn btn-g" id="obtn" onclick="runOptimize()" style="display:none;margin-top:6px">智能优化参数</button>
    </div>

    <div class="sec">
        <div class="sec-t">过滤参数</div>
        <div class="pr"><span class="pr-l">vol/mcap ≥</span><input type="range" id="s_vm" min="0" max="0.5" step="0.01" value="0.1"><input type="number" id="v_vm" value="0.1" step="0.01"></div>
        <div class="pr"><span class="pr-l">net/mcap ≥</span><input type="range" id="s_nm" min="0" max="0.1" step="0.001" value="0.005"><input type="number" id="v_nm" value="0.005" step="0.001"></div>
        <div class="pr"><span class="pr-l">大额买 ≥</span><input type="range" id="s_big" min="0" max="30" step="1" value="6"><input type="number" id="v_big" value="6" step="1"></div>
        <div class="pr"><span class="pr-l">重复买入 ></span><input type="range" id="s_rp" min="0" max="30" step="1" value="4"><input type="number" id="v_rp" value="4" step="1"></div>
        <div class="pr"><span class="pr-l">异常买家 ≥</span><input type="range" id="s_an" min="0" max="20" step="1" value="3"><input type="number" id="v_an" value="3" step="1"></div>
        <div class="pr"><span class="pr-l">低频买家 ≥</span><input type="range" id="s_lf" min="0" max="20" step="1" value="2"><input type="number" id="v_lf" value="2" step="1"></div>
        <div class="pr"><span class="pr-l">低频卖占比 <</span><input type="range" id="s_ls" min="0" max="1" step="0.01" value="0.2"><input type="number" id="v_ls" value="0.20" step="0.01"></div>
    </div>

    <div class="sec">
        <div class="sec-t">信号场景</div>
        <div style="display:flex;gap:4px;margin-bottom:10px">
            <span class="tf-btn on" id="st_vol" onclick="setSigType('volume')">量能突破</span>
            <span class="tf-btn" id="st_sm" onclick="setSigType('smart_money')">聪明钱聚集</span>
        </div>
        <div id="sig_vol">
            <div class="pr"><span class="pr-l">窗口(秒)</span><input type="range" id="s_ws" min="10" max="300" step="10" value="60"><input type="number" id="v_ws" value="60" step="10"></div>
            <div class="pr"><span class="pr-l">滑动步长(s)</span><input type="range" id="s_ss2" min="10" max="120" step="10" value="10"><input type="number" id="v_ss2" value="10" step="10"></div>
            <div class="pr"><span class="pr-l">涨幅阈值%</span><input type="range" id="s_rm" min="3" max="50" step="1" value="10"><input type="number" id="v_rm" value="10" step="1"></div>
            <div class="pr"><span class="pr-l">交易额阈值$</span><input type="range" id="s_vm2" min="0" max="50000" step="500" value="5000"><input type="number" id="v_vm2" value="5000" step="500"></div>
        </div>
        <div id="sig_sm" style="display:none">
            <div class="pr"><span class="pr-l">时间窗口(s)</span><input type="range" id="s_smw" min="60" max="1800" step="60" value="300"><input type="number" id="v_smw" value="300" step="60"></div>
            <div class="pr"><span class="pr-l">最少人数</span><input type="range" id="s_smn" min="2" max="10" step="1" value="2"><input type="number" id="v_smn" value="2" step="1"></div>
        </div>
        <div class="pr"><span class="pr-l">冷却去重(s)</span><input type="range" id="s_cd" min="0" max="300" step="10" value="0"><input type="number" id="v_cd" value="0" step="10"></div>
    </div>
    <div class="sec">
        <div class="sec-t">交易参数 (改后需重新分析)</div>
        <div class="pr"><span class="pr-l">入场延迟(s)</span><input type="range" id="s_ed" min="0" max="30" step="1" value="2"><input type="number" id="v_ed" value="2" step="1"></div>
        <div class="pr"><span class="pr-l">持有(秒)</span><input type="range" id="s_hs" min="30" max="600" step="10" value="180"><input type="number" id="v_hs" value="180" step="10"></div>
        <div class="pr"><span class="pr-l">买入滑点%</span><input type="range" id="s_sb" min="0" max="10" step="0.5" value="2"><input type="number" id="v_sb" value="2" step="0.5"></div>
        <div class="pr"><span class="pr-l">卖出滑点%</span><input type="range" id="s_ss" min="0" max="10" step="0.5" value="2"><input type="number" id="v_ss" value="2" step="0.5"></div>
    </div>

    <div class="sec">
        <div class="sec-t">KOL 地址 (每行一个)</div>
        <textarea id="kol" rows="3" placeholder="粘贴KOL钱包地址..."></textarea>
    </div>
    <div class="sec">
        <div class="sec-t">聪明钱地址 (每行一个)</div>
        <textarea id="sm" rows="3" placeholder="粘贴聪明钱钱包地址..."></textarea>
    </div>
</div>

<div class="main">
    <div class="prog" id="pb"></div>
    <div id="res"></div>
</div>
</div>

<script>
let D={}, curTab='single', es=null, charts={}, chartTF=30, lastJobId=null, sigType='volume';
const TZ=8*3600;
const SEL=new Set(); // selected signal keys (token:we)
const TF_OPTIONS=[10,30,60,300];
const TF_LABELS={10:'10s',30:'30s',60:'1m',300:'5m'};

function setTF(p){chartTF=p;render();}
function setSigType(t){
    sigType=t;
    document.getElementById('st_vol').classList.toggle('on',t==='volume');
    document.getElementById('st_sm').classList.toggle('on',t==='smart_money');
    document.getElementById('sig_vol').style.display=t==='volume'?'block':'none';
    document.getElementById('sig_sm').style.display=t==='smart_money'?'block':'none';
}

function aggBars(bars,period){
    const a={};
    bars.forEach(b=>{
        const pts=Math.floor(b.t/period)*period;
        if(!a[pts]) a[pts]={t:pts,o:b.o,h:b.h,l:b.l,c:b.c,v:b.v};
        else{const x=a[pts];x.h=Math.max(x.h,b.h);x.l=Math.min(x.l,b.l);x.c=b.c;x.v+=b.v;}
    });
    return Object.values(a).sort((a,b)=>a.t-b.t);
}

function stab(t) {
    curTab=t;
    document.querySelectorAll('.tab').forEach(e=>e.classList.toggle('on',e.dataset.t===t));
    document.getElementById('si').classList.toggle('on',t==='single');
    document.getElementById('bi').classList.toggle('on',t==='bt');
    render();
}

document.querySelectorAll('.pr input[type=range]').forEach(s=>{
    const v=document.getElementById(s.id.replace('s_','v_'));
    s.oninput=()=>{v.value=s.value;render()};
    v.oninput=()=>{s.value=v.value;render()};
});

function gp(){return{
    vm:+document.getElementById('v_vm').value, nm:+document.getElementById('v_nm').value,
    big:+document.getElementById('v_big').value, rp:+document.getElementById('v_rp').value,
    an:+document.getElementById('v_an').value, lf:+document.getElementById('v_lf').value,
    ls:+document.getElementById('v_ls').value,
    sb:+document.getElementById('v_sb').value/100, ss:+document.getElementById('v_ss').value/100,
}}

function pf(s,p){return s.vol_mcap>=p.vm&&s.net_mcap>=p.nm&&s.big>=p.big&&s.repeat>p.rp&&s.anomaly>=p.an&&s.lf_buy>=p.lf&&s.lf_sell_r<p.ls}

function mc(v){return v>=1e6?(v/1e6).toFixed(1)+'M':v>=1e3?(v/1e3).toFixed(0)+'K':v.toFixed(0)}

function ret(s,p){
    if(!s.ep||!s.xp) return null;
    const buy=s.ep*(1+p.sb), sell=s.xp*(1-p.ss);
    return Math.round((sell-buy)/buy*1000)/10;
}

function peakRet(s,p){
    if(!s.ep||!s.pp) return null;
    const buy=s.ep*(1+p.sb), peak=s.pp*(1-p.ss);
    return Math.round((peak-buy)/buy*1000)/10;
}

function fmtTs(ts){
    if(!ts) return '-';
    const d=new Date(ts*1000);
    return d.toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false});
}

function go(mode){
    if(es){es.close();es=null;}
    // Destroy old charts
    Object.values(charts).forEach(c=>{try{c.remove();}catch(e){}});
    charts={};
    const pb=document.getElementById('pb'); pb.innerHTML='';pb.classList.add('show');
    document.getElementById('res').innerHTML='';
    document.getElementById('sbtn').disabled=true;
    document.getElementById('bbtn').disabled=true;

    const body={mode,
        signal_type: sigType,
        tokens:document.getElementById('tokens').value,
        kol:document.getElementById('kol').value,
        sm:document.getElementById('sm').value,
        window_sec:+document.getElementById('v_ws').value,
        slide_sec:+document.getElementById('v_ss2').value,
        rise_min:+document.getElementById('v_rm').value,
        vol_min:+document.getElementById('v_vm2').value,
        cooldown:+document.getElementById('v_cd').value,
        sm_window:+document.getElementById('v_smw').value,
        sm_min_buyers:+document.getElementById('v_smn').value,
        entry_delay:+document.getElementById('v_ed').value,
        hold_sec:+document.getElementById('v_hs').value};

    fetch('/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)})
    .then(r=>r.json()).then(d=>{
        if(d.error){alert(d.error);unlock();return;}
        es=new EventSource('/progress/'+d.job_id);
        es.onmessage=e=>{
            const m=JSON.parse(e.data);
            if(m.type==='log'){pb.innerHTML+='<div>'+m.msg+'</div>';pb.scrollTop=pb.scrollHeight;}
            else if(m.type==='done'){es.close();es=null;D=m.data;lastJobId=d.job_id;unlock();render();
                document.getElementById('obtn').style.display=mode==='backtest'?'block':'none';
                document.getElementById('sobtn').style.display=mode==='single'?'block':'none';}
            else if(m.type==='error'){es.close();es=null;unlock();pb.innerHTML+='<div style="color:var(--red)">出错</div>';}
        };
    });
}
function unlock(){document.getElementById('sbtn').disabled=false;document.getElementById('bbtn').disabled=false;}

function stats(sigs,p){
    const valid=sigs.filter(s=>ret(s,p)!==null);
    const wins=valid.filter(s=>ret(s,p)>0).length;
    const pnl=valid.reduce((a,s)=>a+ret(s,p),0);
    return{n:sigs.length, valid:valid.length, wins, wr:valid.length?(wins/valid.length*100).toFixed(1):'0', pnl};
}

function sumHTML(label,st){
    const c=st.pnl>=0?'g':'r';
    return `<div class="sum-i"><div class="sum-l">${label}信号</div><div class="sum-v">${st.n}</div></div>
    <div class="sum-i"><div class="sum-l">${label}胜率</div><div class="sum-v">${st.wr}%</div></div>
    <div class="sum-i"><div class="sum-l">${label}PnL</div><div class="sum-v ${c}">$${st.pnl>=0?'+':''}${st.pnl.toFixed(0)}</div></div>`;
}

function hasKS(){return document.getElementById('kol').value.trim()||document.getElementById('sm').value.trim();}

function sigKey(s){return (s.addr||s.token)+':'+s.we;}

function toggleSel(key,cb){
    if(cb.checked) SEL.add(key); else SEL.delete(key);
    const cnt=document.getElementById('sel-cnt');
    if(cnt) cnt.textContent=SEL.size;
    const btn=document.getElementById('fit-btn');
    if(btn) btn.style.display=SEL.size>=2?'inline-block':'none';
}

function cols(){
    const base=['','时间'];
    if(sigType==='smart_money') base.push('SM人数','SM金额');
    base.push('涨幅%','收益%','最高涨幅%','最高时间','市值','v/m','net/m','TX','大额','重复','异常','纯买','低频买','低频卖%','年龄s');
    if(hasKS()) base.push('KOL','聪明钱');
    return base;
}

function rowHTML(s,p,showToken){
    const ps=pf(s,p);
    const r=ret(s,p);
    const pk=peakRet(s,p);
    let rc='d',rs='-';
    if(r!==null){rc=r>0?'g':'r';rs=(r>0?'+':'')+r.toFixed(1)+'%';}
    let pkc='d',pks='-';
    if(pk!==null){pkc=pk>0?'g':'r';pks=(pk>0?'+':'')+pk.toFixed(1)+'%';}
    const key=sigKey(s);
    const ck=SEL.has(key)?'checked':'';
    let h=`<tr class="${ps?'p':'f'}${SEL.has(key)?' sel':''}" data-we="${s.we}">`;
    h+=`<td><input type="checkbox" class="sig-cb" ${ck} onchange="toggleSel('${key}',this)"></td>`;
    if(showToken) h+=`<td>${s.token}</td>`;
    h+=`<td>${s.time}</td>`;
    if(sigType==='smart_money') h+=`<td class="g">${s.sm_buyers||'-'}</td><td>$${s.sm_total_amt||0}</td>`;
    h+=`<td>${s.rise}%</td><td class="${rc}">${rs}</td>`;
    h+=`<td class="${pkc}">${pks}</td><td>${fmtTs(s.pt)}</td>`;
    h+=`<td>${mc(s.mcap)}</td>`;
    h+=`<td>${(s.vol_mcap*100).toFixed(1)}%</td><td>${(s.net_mcap*100).toFixed(1)}%</td>`;
    h+=`<td>${s.ntx}</td><td>${s.big}</td><td>${s.repeat}</td><td>${s.anomaly}</td>`;
    h+=`<td>${s.pure}</td><td>${s.lf_buy}</td><td>${(s.lf_sell_r*100).toFixed(1)}%</td><td>${s.age||'-'}</td>`;
    if(hasKS()) h+=`<td class="${s.kol?'g':''}">${s.kol||0}</td><td class="${s.sm?'g':''}">${s.sm||0}</td>`;
    h+=`</tr>`;
    return h;
}

function renderChart(containerId, rawBars, sigs, p){
    if(!rawBars||!rawBars.length) return;
    const el=document.getElementById(containerId);
    if(!el) return;
    const bars=aggBars(rawBars,chartTF);

    const chart = LightweightCharts.createChart(el, {
        width: el.clientWidth,
        height: 350,
        layout: { background:{type:'solid',color:'#1a1a1a'}, textColor:'#a0a0a0',
                  fontFamily:'Inter,system-ui,sans-serif', fontSize:11 },
        grid: { vertLines:{color:'#1f1f1f'}, horzLines:{color:'#1f1f1f'} },
        crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
        rightPriceScale: { borderColor:'#2a2a2a' },
        timeScale: { borderColor:'#2a2a2a', timeVisible:true, secondsVisible:true },
    });
    charts[containerId]=chart;

    const M=1e9; // price -> mcap (pump.fun supply = 1B)
    const candleSeries = chart.addCandlestickSeries({
        upColor:'#00b853', downColor:'#ef454a',
        borderUpColor:'#00b853', borderDownColor:'#ef454a',
        wickUpColor:'#00b853', wickDownColor:'#ef454a',
        priceFormat:{type:'custom',formatter:v=>{
            if(v>=1e6) return (v/1e6).toFixed(1)+'M';
            if(v>=1e3) return (v/1e3).toFixed(1)+'K';
            return v.toFixed(0);
        }},
    });

    const cdata = bars.map(b=>({time:b.t+TZ, open:b.o*M, high:b.h*M, low:b.l*M, close:b.c*M}));
    candleSeries.setData(cdata);

    const volSeries = chart.addHistogramSeries({
        priceFormat:{type:'volume'}, priceScaleId:'vol',
    });
    chart.priceScale('vol').applyOptions({scaleMargins:{top:0.85,bottom:0}});
    volSeries.setData(bars.map(b=>({time:b.t+TZ, value:b.v,
        color:b.c>=b.o?'rgba(0,184,83,0.25)':'rgba(239,69,74,0.25)'})));

    // Signal markers
    if(sigs&&sigs.length){
        const markers = sigs.map(s=>({
                time: s.we+TZ,
                position: 'belowBar',
                color: pf(s,p)?'#00b853':'#444',
                shape: 'arrowUp',
        })).sort((a,b)=>a.time-b.time);
        candleSeries.setMarkers(markers);
    }

    chart.timeScale().fitContent();

    // Resize observer
    const ro=new ResizeObserver(()=>{chart.applyOptions({width:el.clientWidth});});
    ro.observe(el);
}

function render(){
    const p=gp();
    const el=document.getElementById('res');
    // Destroy old charts
    Object.values(charts).forEach(c=>{try{c.remove();}catch(e){}});
    charts={};
    let h='';

    // Selection bar
    const anyD = D['__all__'] || Object.keys(D).length>0;
    if(anyD){
        h+=`<div class="sel-bar">
            <span style="color:var(--text2);font-size:12px">已选中</span>
            <span class="cnt" id="sel-cnt">${SEL.size}</span>
            <span style="color:var(--text3);font-size:11px">个信号</span>
            <button class="fit-btn" id="fit-btn" style="display:${SEL.size>=2?'inline-block':'none'}" onclick="runFit()">分析选中 → 找最优条件</button>
        </div>`;
        h+=`<div id="fit-res"></div>`;
    }

    if(curTab==='bt'&&D['__all__']){
        const sigs=D['__all__'];
        const passed=sigs.filter(s=>pf(s,p));
        const sa=stats(sigs,p), sp=stats(passed,p);

        h+=`<div class="sum">${sumHTML('全部',sa)}${sumHTML('✅过滤',sp)}
            <div class="sum-i"><div class="sum-l">代币数</div><div class="sum-v">${new Set(sigs.map(s=>s.addr||s.token)).size}</div></div></div>`;

        const c=cols();
        h+=`<div class="tw"><table><tr><th>代币</th>`;
        c.forEach(x=>h+=`<th>${x}</th>`);
        h+=`</tr>`;
        const sorted=[...passed,...sigs.filter(s=>!pf(s,p))];
        sorted.forEach(s=>h+=rowHTML(s,p,true));
        h+=`</table></div>`;
    } else {
        let idx=0;
        for(const[tn,data] of Object.entries(D)){
            if(tn==='__all__') continue;
            const sigs = Array.isArray(data) ? data : (data.signals || []);
            const bars = Array.isArray(data) ? null : (data.bars || null);
            const passed=sigs.filter(s=>pf(s,p));
            const sa=stats(sigs,p), sp=stats(passed,p);

            h+=`<div class="th"><span class="th-n">${tn}</span>`;
            h+=`<span class="th-s">全部 <b>${sa.n}</b></span><span class="th-s">WR <b>${sa.wr}%</b></span>`;
            h+=`<span class="th-s">PnL <span class="${sa.pnl>=0?'g':'r'}">$${sa.pnl>=0?'+':''}${sa.pnl.toFixed(1)}</span></span>`;
            h+=`<span class="th-s" style="margin-left:8px">✅ <b>${sp.n}</b></span><span class="th-s">WR <b>${sp.wr}%</b></span>`;
            h+=`<span class="th-s">PnL <span class="${sp.pnl>=0?'g':'r'}">$${sp.pnl>=0?'+':''}${sp.pnl.toFixed(1)}</span></span>`;
            h+=`</div>`;

            if(bars){
                const cid='chart_'+idx;
                let tfh='<div class="tf-bar">';
                TF_OPTIONS.forEach(t=>{tfh+=`<span class="tf-btn${chartTF===t?' on':''}" onclick="setTF(${t})">${TF_LABELS[t]}</span>`;});
                tfh+='</div>';
                h+=`<div class="chart-wrap">${tfh}<div class="chart-box" id="${cid}"></div></div>`;
            }

            h+=`<div class="tw"><table><tr>`;
            cols().forEach(x=>h+=`<th>${x}</th>`);
            h+=`</tr>`;
            sigs.forEach(s=>h+=rowHTML(s,p,false));
            h+=`</table></div>`;
            idx++;
        }
    }
    el.innerHTML=h;

    // Render charts after DOM is ready
    requestAnimationFrame(()=>{
        let idx=0;
        for(const[tn,data] of Object.entries(D)){
            if(tn==='__all__') continue;
            const sigs = Array.isArray(data) ? data : (data.signals || []);
            const bars = Array.isArray(data) ? null : (data.bars || null);
            if(bars){
                renderChart('chart_'+idx, bars, sigs, gp());
            }
            idx++;
        }
    });
}

// ── Fit Selected ──
function runFit(){
    if(!lastJobId||SEL.size<2){alert('请先选择至少2个信号');return;}
    const pb=document.getElementById('pb'); pb.innerHTML='';pb.classList.add('show');
    const btn=document.getElementById('fit-btn');
    if(btn){btn.disabled=true;btn.textContent='分析中...';}

    const body={job_id:lastJobId, selected:Array.from(SEL)};
    fetch('/fit_selected',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)})
    .then(r=>r.json()).then(d=>{
        if(d.error){alert(d.error);unlockFit();return;}
        const fitES=new EventSource('/progress/'+d.job_id);
        fitES.onmessage=e=>{
            const m=JSON.parse(e.data);
            if(m.type==='log'){pb.innerHTML+='<div>'+m.msg+'</div>';pb.scrollTop=pb.scrollHeight;}
            else if(m.type==='done'){fitES.close();unlockFit();renderFit(m.data);}
            else if(m.type==='error'){fitES.close();unlockFit();pb.innerHTML+='<div style="color:var(--red)">分析出错</div>';}
        };
    });
}
function unlockFit(){
    const btn=document.getElementById('fit-btn');
    if(btn){btn.disabled=false;btn.textContent='分析选中 → 找最优条件';}
}

function renderFit(data){
    if(!data) return;
    const el=document.getElementById('fit-res');
    if(!el) return;
    const top=data.results||[];
    const dist=data.dist||[];

    let h=`<div class="fit-panel">
        <h3>选中信号特征分析</h3>
        <div style="font-size:12px;color:var(--text2);margin-bottom:12px">
            选中 <b style="color:var(--green)">${data.pos_n}</b> 个 vs 未选 <b style="color:var(--text3)">${data.neg_n}</b> 个 — 下面对比各指标的均值差异
        </div>
        <div class="fit-dist">`;

    dist.forEach(d=>{
        const absDiff=Math.abs(d.diff);
        const dir=d.diff>0?'↑':'↓';
        const dc=d.diff>0?'g':'r';
        // Significance indicator
        const sig = absDiff > Math.abs(d.neg_mean)*0.3 ? '★' : '';
        h+=`<div class="fit-dist-item">
            <div class="label">${d.label} ${sig}</div>
            <div class="vals">
                选中均值: <span class="g">${d.pos_mean}</span> |
                其余均值: <span class="r">${d.neg_mean}</span>
            </div>
            <div class="vals">
                选中中位数: <span class="g">${d.pos_med}</span> |
                范围: ${d.pos_min} ~ ${d.pos_max}
            </div>
            <div style="font-size:11px;margin-top:2px">
                差异: <span class="${dc}" style="font-weight:600">${d.diff>0?'+':''}${d.diff} ${dir}</span>
            </div>
        </div>`;
    });
    h+=`</div>`;

    // Top results
    if(top.length){
        h+=`<h3 style="margin-top:16px">最优过滤条件 (最大命中选中信号)</h3>
        <div style="font-size:11px;color:var(--text3);margin-bottom:10px">
            命中率 = 选中信号通过率 | 精确率 = 通过信号中选中占比 | 目标: 60%命中权重 + 40%精确权重
        </div>
        <table class="opt-table">
        <tr><th>#</th><th>涨幅≥</th><th>市值≥</th><th>市值≤</th><th>年龄≥</th><th>v/m</th><th>n/m</th><th>大额</th><th>重复</th><th>异常</th><th>低频买</th><th>低频卖&lt;</th>
            <th>命中</th><th>误报</th><th>通过</th><th>命中率</th><th>精确率</th><th>F1</th><th></th></tr>`;

        top.forEach((r,i)=>{
            const p=r.params;
            const best=i===0?' best':'';
            h+=`<tr class="${best}">
                <td>${i+1}</td>
                <td>${p.rise_min>0?p.rise_min+'%':'-'}</td>
                <td>${p.mcap_min>0?mc(p.mcap_min):'-'}</td>
                <td>${p.mcap_max>0?mc(p.mcap_max):'-'}</td>
                <td>${p.age_min>0?p.age_min+'s':'-'}</td>
                <td>${p.vol_mcap>0?p.vol_mcap.toFixed(2):'-'}</td>
                <td>${p.net_mcap>0?p.net_mcap.toFixed(3):'-'}</td>
                <td>${p.big||'-'}</td><td>${p.repeat||'-'}</td><td>${p.anomaly||'-'}</td>
                <td>${p.lf_buy||'-'}</td><td>${p.lf_sell_r<1?p.lf_sell_r.toFixed(2):'-'}</td>
                <td class="g">${r.tp}/${data.pos_n}</td>
                <td class="r">${r.fp}</td>
                <td>${r.total_pass}</td>
                <td class="g">${r.recall}%</td>
                <td>${r.precision}%</td>
                <td style="font-weight:700">${r.f1}</td>
                <td><button class="opt-apply" onclick="applyFitParams(${i})">应用</button></td>
            </tr>`;
        });
        h+=`</table>`;
        window._fitResults=top;
    } else {
        h+=`<div style="color:var(--yellow);padding:10px">未找到有效的过滤条件</div>`;
    }
    h+=`</div>`;
    el.innerHTML=h;
}

function applyFitParams(i){
    const r=window._fitResults[i];
    if(!r) return;
    const p=r.params;
    const map={vol_mcap:'vm',net_mcap:'nm',big:'big',repeat:'rp',anomaly:'an',lf_buy:'lf',lf_sell_r:'ls'};
    for(const[pk,sk] of Object.entries(map)){
        const v=p[pk]; if(v===undefined) continue;
        const ve=document.getElementById('v_'+sk), se=document.getElementById('s_'+sk);
        if(ve&&se){
            ve.value=pk==='lf_sell_r'?v.toFixed(2):pk==='vol_mcap'||pk==='net_mcap'?v.toFixed(3):v;
            se.value=v;
        }
    }
    let extra=[];
    if(p.rise_min>0) extra.push('涨幅 >= '+p.rise_min+'%');
    if(p.mcap_min>0) extra.push('市值 >= $'+p.mcap_min);
    if(p.mcap_max>0) extra.push('市值 <= $'+p.mcap_max);
    if(p.age_min>0) extra.push('年龄 >= '+p.age_min+'s');
    if(extra.length) alert('已应用行为参数。以下条件需注意:\n'+extra.join('\n'));
    render();
}

// ── Optimization ──
let optES=null;
function runOptimize(){
    if(!lastJobId){alert('请先完成分析');return;}
    const pb=document.getElementById('pb'); pb.innerHTML='';pb.classList.add('show');
    ['obtn','sobtn'].forEach(id=>{const b=document.getElementById(id);if(b){b.disabled=true;b.textContent='优化中...';}});

    const body={job_id:lastJobId,
        sb:+document.getElementById('v_sb').value,
        ss:+document.getElementById('v_ss').value};

    fetch('/optimize',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)})
    .then(r=>r.json()).then(d=>{
        if(d.error){alert(d.error);unlockOpt();return;}
        optES=new EventSource('/progress/'+d.job_id);
        optES.onmessage=e=>{
            const m=JSON.parse(e.data);
            if(m.type==='log'){pb.innerHTML+='<div>'+m.msg+'</div>';pb.scrollTop=pb.scrollHeight;}
            else if(m.type==='done'){optES.close();optES=null;unlockOpt();renderOpt(m.data);}
            else if(m.type==='error'){optES.close();optES=null;unlockOpt();pb.innerHTML+='<div style="color:var(--red)">优化出错</div>';}
        };
    });
}
function unlockOpt(){
    ['obtn','sobtn'].forEach(id=>{const b=document.getElementById(id);if(b){b.disabled=false;b.textContent='智能优化参数';}});
}

function applyParams(i){
    const r=window._optResults[i];
    if(!r) return;
    const p=r.params;
    const map={vol_mcap:'vm',net_mcap:'nm',big:'big',repeat:'rp',anomaly:'an',lf_buy:'lf',lf_sell_r:'ls'};
    for(const[pk,sk] of Object.entries(map)){
        const v=p[pk]; if(v===undefined) continue;
        document.getElementById('v_'+sk).value=pk==='lf_sell_r'?v.toFixed(2):pk==='vol_mcap'||pk==='net_mcap'?v.toFixed(3):v;
        document.getElementById('s_'+sk).value=v;
    }
    // Show extra params as alert
    let extra=[];
    if(p.rise_min>10) extra.push(`涨幅 >= ${p.rise_min}%`);
    if(p.mcap_min>0) extra.push(`市值 >= $${p.mcap_min}`);
    if(p.age_min>0) extra.push(`年龄 >= ${p.age_min}s`);
    if(extra.length) alert('已应用行为参数。以下参数需手动注意:\n'+extra.join('\n'));
    render();
}

function renderOpt(data){
    if(!data||!data.results) return;
    window._optResults=data.results;
    const res=document.getElementById('res');
    const top=data.results;
    const bl=data.baseline;
    let h=`<div class="opt-panel">
        <h3>Bayesian优化结果 (Optuna TPE)</h3>
        <div class="desc">
            训练集 ${data.train_n} 信号 / 验证集 ${data.valid_n} 信号 | 1000次贝叶斯搜索 | 70/30时间切分验证<br>
            目标: 平均收益率 × 胜率加权 × log(信号数) — 找高质量参数而非高总量<br>
            搜索空间: 涨幅阈值、市值下限、年龄 + 7个行为指标 = 10维参数
        </div>
        <table class="opt-table">
        <tr><th>#</th><th>涨幅≥</th><th>市值≥</th><th>年龄≥</th><th>v/m</th><th>n/m</th><th>大额</th><th>重复</th><th>异常</th><th>低频买</th><th>低频卖&lt;</th>
            <th>训练N</th><th>训练WR</th><th>训练均收益</th><th>验证N</th><th>验证WR</th><th>验证均收益</th><th></th></tr>`;

    // Baseline row
    const bta=bl.train.avg, bva=bl.valid.avg;
    h+=`<tr style="background:var(--card2);opacity:0.7">
        <td>基准</td><td colspan="10" style="text-align:left;color:var(--text3)">无过滤 (对照组)</td>
        <td>${bl.train.n}</td><td>${bl.train.wr}%</td><td class="${bta>=0?'g':'r'}">${bta>=0?'+':''}${bta}%</td>
        <td>${bl.valid.n}</td><td>${bl.valid.wr}%</td><td class="${bva>=0?'g':'r'}">${bva>=0?'+':''}${bva}%</td>
        <td></td></tr>`;

    if(!top.length){
        h+=`<tr><td colspan="18" style="padding:20px;color:var(--yellow)">未找到比基准更优的参数组合</td></tr>`;
    }
    top.forEach((r,i)=>{
        const p=r.params, t=r.train, v=r.valid;
        const tac=t.avg>=0?'g':'r', vac=v.avg>=0?'g':'r';
        const best=i===0?' best':'';
        h+=`<tr class="${best}">
            <td>${i+1}</td>
            <td>${p.rise_min}%</td><td>${p.mcap_min>0?mc(p.mcap_min):'-'}</td><td>${p.age_min>0?p.age_min+'s':'-'}</td>
            <td>${p.vol_mcap.toFixed(2)}</td><td>${p.net_mcap.toFixed(3)}</td>
            <td>${p.big}</td><td>${p.repeat}</td><td>${p.anomaly}</td><td>${p.lf_buy}</td><td>${p.lf_sell_r.toFixed(2)}</td>
            <td>${t.n}</td><td>${t.wr}%</td><td class="${tac}">${t.avg>=0?'+':''}${t.avg}%</td>
            <td>${v.n}</td><td>${v.wr}%</td><td class="${vac}">${v.avg>=0?'+':''}${v.avg}%</td>
            <td><button class="opt-apply" onclick="applyParams(${i})">应用</button></td>
        </tr>`;
    });
    h+=`</table></div>`;
    res.innerHTML=h+res.innerHTML;
}
</script>
</body>
</html>
"""

if __name__=='__main__':
    print("信号分析器: http://localhost:8085")
    app.run(host='0.0.0.0',port=8085,threaded=True)
