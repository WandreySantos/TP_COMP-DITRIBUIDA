"""Análise de desempenho (Entrega 2): distribuído x uma única máquina/processo.

Para cada N (nº de ilhas) compara:
  * SEQUENCIAL: um único processo evolui as N ilhas, uma após a outra,
    com a mesma migração (em memória) a cada 50 gerações.
  * DISTRIBUÍDO: N processos node.py (gRPC), um por ilha, rodando em paralelo.
Mesmo trabalho total nos dois casos: N ilhas x G gerações x 200 indivíduos.

Uso:  python benchmark.py --nodes 1 2 3 4 --gens 500 --reps 3
Gera: desempenho.csv e desempenho.png
"""
import argparse
import csv
import glob
import os
import subprocess
import sys
import time

from ga_core import Island
from node import make_cities, GENS_PER_STEP, MIGRATION_EVERY, N_MIGRANTS


def sequencial(n, gens):
    cities = make_cities()
    ilhas = [Island(cities, pop_size=POP_SIZE, seed=i) for i in range(1, n + 1)]
    t0 = time.perf_counter()
    g = 0
    while g < gens:
        for ilha in ilhas:
            ilha.evolve(GENS_PER_STEP)
        g += GENS_PER_STEP
        if g % MIGRATION_EVERY == 0 and n > 1:   # anel: ilha i manda para i+1
            mig = [ilha.get_migrants(N_MIGRANTS) for ilha in ilhas]
            for i, ilha in enumerate(ilhas):
                ilha.receive_migrants(mig[i - 1])
    tempo = time.perf_counter() - t0
    melhor = min(ilha.distance(ilha.best()) for ilha in ilhas)
    return tempo, melhor


def distribuido(n, gens, porta_base):
    for f in glob.glob("bench_no*.json"):
        os.remove(f)
    peers = ",".join(f"{i}=localhost:{porta_base + i}" for i in range(1, n + 1))
    procs = []
    t0 = time.perf_counter()
    for i in range(1, n + 1):
        procs.append(subprocess.Popen(
            [sys.executable, "node.py", "--id", str(i), "--total", str(n),
             "--max-gens", str(gens), "--peers", peers, "--step-sleep", "0",
             "--result-file", f"bench_no{i}.json", "--quiet"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
    import json
    try:
        while True:
            arqs = glob.glob("bench_no*.json")
            if len(arqs) == n:
                time.sleep(0.2)
                break
            if time.perf_counter() - t0 > 600:
                raise RuntimeError("timeout no benchmark")
            time.sleep(0.1)
        parede = time.perf_counter() - t0
        res = [json.load(open(f)) for f in arqs]
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()
        for f in glob.glob("bench_no*.json") + glob.glob("checkpoint_no*.json*"):
            os.remove(f)
    evol = max(r["elapsed"] for r in res)
    melhor = min(r["distance"] for r in res)
    return evol, parede, melhor


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", type=int, nargs="+", default=[1, 2, 3, 4])
    ap.add_argument("--gens", type=int, default=500)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--port", type=int, default=51000)
    a = ap.parse_args()

    print(f"CPUs lógicas nesta máquina: {os.cpu_count()}")
    linhas = []
    for n in a.nodes:
        for rep in range(1, a.reps + 1):
            ts, ds = sequencial(n, a.gens)
            te, tp, dd = distribuido(n, a.gens, a.port + 10 * n)
            linhas.append({"nos": n, "rep": rep,
                           "t_seq": round(ts, 3), "t_dist_evol": round(te, 3),
                           "t_dist_total": round(tp, 3),
                           "speedup": round(ts / te, 2),
                           "dist_seq": round(ds, 2), "dist_dist": round(dd, 2)})
            print(linhas[-1], flush=True)

    with open("desempenho.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(linhas[0]))
        w.writeheader()
        w.writerows(linhas)

    # médias por N
    print("\nN | seq (s) | dist evol (s) | dist total (s) | speedup | dist seq | dist distr")
    med = []
    for n in a.nodes:
        ls = [l for l in linhas if l["nos"] == n]
        m = {k: sum(l[k] for l in ls) / len(ls)
             for k in ["t_seq", "t_dist_evol", "t_dist_total", "dist_seq", "dist_dist"]}
        m["nos"] = n
        m["speedup"] = m["t_seq"] / m["t_dist_evol"]
        med.append(m)
        print(f"{n} | {m['t_seq']:.2f} | {m['t_dist_evol']:.2f} | {m['t_dist_total']:.2f}"
              f" | {m['speedup']:.2f}x | {m['dist_seq']:.1f} | {m['dist_dist']:.1f}")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        ns = [m["nos"] for m in med]
        fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.5), layout="constrained")
        a1.plot(ns, [m["t_seq"] for m in med], "o-", label="sequencial (1 processo)")
        a1.plot(ns, [m["t_dist_evol"] for m in med], "s-", label="distribuído (evolução)")
        a1.plot(ns, [m["t_dist_total"] for m in med], "^--", label="distribuído (total c/ startup)")
        a1.set_xlabel("nº de ilhas / nós"); a1.set_ylabel("tempo (s)")
        a1.set_title(f"Tempo para {a.gens} gerações por ilha"); a1.legend(); a1.grid(alpha=.3)
        a2.plot(ns, [m["speedup"] for m in med], "o-", label="speedup medido")
        a2.plot(ns, ns, ":", label="ideal")
        a2.set_xlabel("nº de ilhas / nós"); a2.set_ylabel("speedup")
        a2.set_title("Speedup (seq / distribuído)"); a2.legend(); a2.grid(alpha=.3)
        os.makedirs("imagens", exist_ok=True)
        fig.savefig("imagens/desempenho.png", dpi=120)
        print("\nGráfico salvo em desempenho.png | dados em desempenho.csv")
    except ImportError:
        print("matplotlib não instalado: gráfico não gerado")


if __name__ == "__main__":
    main()
