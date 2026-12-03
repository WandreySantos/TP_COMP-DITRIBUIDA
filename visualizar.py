"""Mostra na prática o que o algoritmo genético faz (uma ilha, sem rede).
Uso:  python visualizar.py
Gera: rotas.png (rota inicial, intermediária e final) e imprime os dados no terminal.
"""
import random
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from ga_core import Island
from config import N_CITIES, MAP_SEED, POP_SIZE, CHECKPOINTS


def make_cities():
    rng = random.Random(MAP_SEED)    # MESMO mapa do node.py
    return [(rng.uniform(0, 100), rng.uniform(0, 100)) for _ in range(N_CITIES)]


def desenhar(ax, cities, route, titulo):
    xs = [cities[c][0] for c in route] + [cities[route[0]][0]]
    ys = [cities[c][1] for c in route] + [cities[route[0]][1]]
    ax.plot(xs, ys, "-", linewidth=1)
    ax.scatter(*zip(*cities), s=18, zorder=3)
    ax.scatter(*cities[route[0]], s=90, marker="*", zorder=4)
    ax.set_title(titulo, fontsize=10)
    ax.set_aspect("equal")
    ax.set_xticks([]); ax.set_yticks([])


def main():
    cities = make_cities()
    print(f"CIDADES (índice: x, y) - as 5 primeiras de {N_CITIES}:")
    for i in range(5):
        print(f"  cidade {i}: ({cities[i][0]:.1f}, {cities[i][1]:.1f})")
    ilha = Island(cities, pop_size=POP_SIZE, seed=1)
    fotos = []
    gen = 0
    for alvo in CHECKPOINTS:
        ilha.evolve(alvo - gen)
        gen = alvo
        melhor = ilha.best()
        dist = ilha.distance(melhor)
        fotos.append((gen, list(melhor), dist))
        print(f"\nGeração {gen}: distância = {dist:.2f}")
        print(f"  rota (ordem de visita): {melhor}")
    fig, axs = plt.subplots(1, len(fotos), figsize=(5 * len(fotos), 5.5), layout="constrained")
    for ax, (g, rota, d) in zip(axs, fotos):
        desenhar(ax, cities, rota, f"Geração {g}  |  distância {d:.1f}")
    import os
    os.makedirs("imagens", exist_ok=True)
    fig.savefig("imagens/rotas.png", dpi=120)
    print("\nImagem salva em imagens/rotas.png")


if __name__ == "__main__":
    main()
