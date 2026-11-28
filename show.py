import json,sys
for tag in sys.argv[1:]:
    rs=json.load(open(f"out/{tag}.json"))
    print("==",tag,len(rs))
    for r in rs:
        if "error" in r: print(r["name"],"ERR",r["error"]); continue
        if r["name"].startswith("f8m_"): continue
        print(f"{r['name']:34s} {r['start']} {r['end']} tot {r['total']:7.1f} cagr {r['cagr']:6.2f} vol {r['vol']:5.1f} sh {r['sharpe']:5.2f} dd {r['mdd']:6.1f} n {r['trades']:4d} to {r['turnover']:5.1f} exp {r['exposure']:4.0f} brk {r['breaker_days']:4d} flat {r['flat_end_days']:4d}")
