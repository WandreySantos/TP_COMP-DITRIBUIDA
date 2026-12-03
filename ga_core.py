import random
import math
from config import N_CITIES, MAP_SEED, POP_SIZE

class Island:
    def __init__(self, cities, pop_size=100, mutation_rate=0.02, seed=None):
        self.cities = cities
        self.pop_size = pop_size
        self.mutation_rate = mutation_rate
        self.rng = random.Random(seed)
        n = len(cities)
        self.population = [self.rng.sample(range(n), n) for _ in range(pop_size)]

    def distance(self, route):
        total = 0.0
        for i in range(len(route)):
            x1, y1 = self.cities[route[i]]
            x2, y2 = self.cities[route[(i + 1) % len(route)]]
            total += math.hypot(x2 - x1, y2 - y1)
        return total

    def fitness(self, route):
        return 1.0 / self.distance(route)

    def select(self):
        # torneio de tamanho 3
        candidatos = self.rng.sample(self.population, 3)
        return min(candidatos, key=self.distance)

    def crossover(self, p1, p2):
        # Order Crossover (OX)
        a, b = sorted(self.rng.sample(range(len(p1)), 2))
        filho = [None] * len(p1)
        filho[a:b] = p1[a:b]
        resto = [c for c in p2 if c not in filho[a:b]]
        idx = 0
        for i in range(len(filho)):
            if filho[i] is None:
                filho[i] = resto[idx]
                idx += 1
        return filho

    def mutate(self, route):
        if self.rng.random() < self.mutation_rate:
            i, j = self.rng.sample(range(len(route)), 2)
            route[i], route[j] = route[j], route[i]
        return route

    def evolve(self, generations=1):
        for _ in range(generations):
            nova = []
            # elitismo: mantém o melhor
            nova.append(min(self.population, key=self.distance))
            while len(nova) < self.pop_size:
                filho = self.crossover(self.select(), self.select())
                nova.append(self.mutate(filho))
            self.population = nova

    def best(self):
        return min(self.population, key=self.distance)

    # usados depois na migração entre nós
    def get_migrants(self, k=5):
        return sorted(self.population, key=self.distance)[:k]

    def receive_migrants(self, migrants):
        self.population.sort(key=self.distance, reverse=True)
        for i, m in enumerate(migrants):
            self.population[i] = m   # substitui os piores


if __name__ == "__main__":
    rng = random.Random(MAP_SEED)
    cities = [(rng.uniform(0, 100), rng.uniform(0, 100)) for _ in range(50)]
    ilha = Island(cities, pop_size=400)
    for g in range(0, 501, 100):
        print(f"geração {g}: melhor distância = {ilha.distance(ilha.best()):.2f}")
        ilha.evolve(100)
