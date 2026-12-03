"""Nó do Algoritmo Genético Distribuído (TSP) - Entrega 2.

Entrega 1: RPC (gRPC) + eleição de líder (Bully).
Entrega 2:
  * Tratamento de falhas (obrigatório):
      - heartbeat ao líder + nova eleição quando ele cai (Bully);
      - detector de falhas por nó (suspeitos): migração tenta outro nó se o alvo falhar;
      - checkpoint em disco (população + geração + réplica) e retomada com --resume;
      - líder detecta nós que caíram / voltaram no relatório global.
  * Controle de réplicas (primário-backup com versão e quórum):
      - o líder é o primário da "melhor rota global";
      - a cada melhora, ele envia ReplicateBest(versão, rota) a todos;
      - a versão só é "confirmada" (COMMIT) se a maioria dos nós responder ACK;
      - quando um novo líder assume, ele busca (GetReplica) a versão mais nova
        entre os nós vivos, então a melhor rota global não se perde com a queda do líder.
  * Execução em rede local: --peers "1=IP:PORTA,2=IP:PORTA,..."
"""
import argparse
import json
import os
import random
import threading
import time
from concurrent import futures

import grpc

import island_pb2
import island_pb2_grpc
from ga_core import Island
from config import N_CITIES, MAP_SEED, POP_SIZE

GENS_PER_STEP = 10
MIGRATION_EVERY = 50
N_MIGRANTS = 5
HEARTBEAT_INTERVAL = 2    # s entre heartbeats ao líder
RPC_TIMEOUT = 1           # s de timeout por chamada
ELECTION_TIMEOUT = 3      # s esperando o anúncio do novo líder
REPORT_INTERVAL = 5       # s entre relatórios do líder
SUSPECT_TIME = 6          # s que um nó fica como "suspeito" após falhar
CHECKPOINT_EVERY = 50     # gerações entre checkpoints
BASE_PORT = 50050         # porta padrão do nó = BASE_PORT + id


def make_cities():
    rng = random.Random(99)  # mesmo mapa em todos os nós
    return [(rng.uniform(0, 100), rng.uniform(0, 100)) for _ in range(N_CITIES)]


def parse_peers(texto, total):
    """'1=192.168.0.10:50051,2=192.168.0.11:50052' -> {1: '192...:50051', ...}
    Sem --peers, usa localhost:50050+id para todos (tudo na mesma máquina)."""
    peers = {pid: f"127.0.0.1:{BASE_PORT + pid}" for pid in range(1, total + 1)}
    if texto:
        for item in texto.split(","):
            item = item.strip()
            if not item:
                continue
            pid, addr = item.split("=")
            pid = int(pid)
            if ":" not in addr:
                addr = f"{addr}:{BASE_PORT + pid}"
            peers[pid] = addr
    return peers


def salvar_imagem(cities, route, dist, caminho, titulo):
    """Desenha a rota e salva em PNG. Se faltar matplotlib, só avisa."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("(matplotlib não instalado: imagem não gerada)", flush=True)
        return False
    xs = [cities[c][0] for c in route] + [cities[route[0]][0]]
    ys = [cities[c][1] for c in route] + [cities[route[0]][1]]
    fig, ax = plt.subplots(figsize=(6, 6))
    ax.plot(xs, ys, "-", linewidth=1)
    ax.scatter(*zip(*cities), s=18, zorder=3)
    ax.scatter(*cities[route[0]], s=90, marker="*", zorder=4)
    ax.set_title(f"{titulo} | distância {dist:.2f}")
    ax.set_aspect("equal")
    ax.set_xticks([])
    ax.set_yticks([])
    os.makedirs("imagens", exist_ok=True)
    fig.savefig(os.path.join("imagens", caminho), dpi=120)
    plt.close(fig)
    return True


class Node(island_pb2_grpc.IslandServiceServicer):
    def __init__(self, node_id, total, max_gens, peers, resume, step_sleep,
                 result_file, quiet):
        self.id = node_id
        self.total = total
        self.max_gens = max_gens            # 0 = roda para sempre
        self.step_sleep = step_sleep
        self.result_file = result_file
        self.quiet = quiet
        self.island = Island(make_cities(), pop_size=100, seed=node_id)
        self.generation = 0
        self.lock = threading.Lock()        # protege a população
        self.meta_lock = threading.Lock()   # protege estado de eleição
        self.rep_lock = threading.Lock()    # protege a réplica
        self.leader_id = None
        self.in_election = False
        self.final_printed = False
        self.suspects = {}                  # pid -> instante até quando é suspeito
        self.known_alive = set()            # usado pelo líder para ver quem caiu/voltou

        # réplica da melhor rota global (todos os nós guardam uma cópia)
        self.replica = {"version": 0, "leader": 0, "distance": float("inf"), "route": []}
        self.replica_committed = True       # só faz sentido no líder

        self.ckpt_path = f"checkpoint_no{node_id}.json"
        if resume:
            self.load_checkpoint()

        self.stubs = {}
        for pid, addr in peers.items():
            if pid != node_id:
                ch = grpc.insecure_channel(addr)
                self.stubs[pid] = island_pb2_grpc.IslandServiceStub(ch)

    def log(self, msg, force=False):
        if force or not self.quiet:
            print(f"{time.strftime('%H:%M:%S')} [nó {self.id}] {msg}", flush=True)

    # ---------- checkpoint (recuperação após crash) ----------
    def save_checkpoint(self):
        with self.lock:
            data = {"generation": self.generation,
                    "population": [list(r) for r in self.island.population]}
        with self.rep_lock:
            data["replica"] = dict(self.replica)
        tmp = self.ckpt_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, self.ckpt_path)     # troca atômica: nunca fica arquivo pela metade

    def load_checkpoint(self):
        if not os.path.exists(self.ckpt_path):
            self.log("nenhum checkpoint encontrado, começando do zero")
            return
        try:
            with open(self.ckpt_path) as f:
                data = json.load(f)
            self.island.population = data["population"]
            self.generation = data["generation"]
            rep = data.get("replica")
            if rep:
                rep["distance"] = float(rep["distance"])
                self.replica = rep
            self.log(f"RECUPERADO do checkpoint: geração {self.generation}, "
                     f"réplica v{self.replica['version']}", force=True)
        except (ValueError, KeyError) as e:
            self.log(f"checkpoint inválido ({e}), começando do zero", force=True)

    # ---------- detector de falhas ----------
    def mark_suspect(self, pid):
        self.suspects[pid] = time.time() + SUSPECT_TIME

    def alive_peers(self):
        agora = time.time()
        return [p for p in self.stubs if self.suspects.get(p, 0) < agora]

    # ---------- RPCs recebidas ----------
    def Migrate(self, request, context):
        migrants = [list(r.cities) for r in request.migrants]
        with self.lock:
            self.island.receive_migrants(migrants)
        self.log(f"recebi {len(migrants)} migrantes de {request.sender_id}")
        return island_pb2.MigrateReply(accepted=True)

    def Heartbeat(self, request, context):
        return island_pb2.HeartbeatReply(node_id=str(self.id), alive=True)

    def GetBest(self, request, context):
        with self.lock:
            best = self.island.best()
            dist = self.island.distance(best)
            gen = self.generation
        return island_pb2.GetBestReply(
            best=island_pb2.Route(cities=best, distance=dist), generation=gen)

    def Election(self, request, context):
        if request.sender_id < self.id:
            self.log(f"recebi ELECTION de {request.sender_id}, respondi OK")
            if self.leader_id == self.id:
                # já sou o líder: só reanuncio para quem perguntou
                threading.Thread(target=self.announce_to, args=(request.sender_id,),
                                 daemon=True).start()
            else:
                threading.Thread(target=self.start_election, daemon=True).start()
        return island_pb2.ElectionReply(ok=True)

    def Coordinator(self, request, context):
        if request.leader_id < self.id:
            # Bully: um nó menor se anunciou, mas eu estou vivo e sou maior
            self.log(f"líder {request.leader_id} é menor que eu, convocando eleição")
            threading.Thread(target=self.start_election, daemon=True).start()
        elif self.leader_id != request.leader_id:
            self.leader_id = request.leader_id
            self.log(f"novo líder: {request.leader_id}")
        return island_pb2.CoordinatorReply(ack=True)

    def ReplicateBest(self, request, context):
        with self.rep_lock:
            if request.version > self.replica["version"]:
                self.replica = {"version": request.version,
                                "leader": request.leader_id,
                                "distance": request.best.distance,
                                "route": list(request.best.cities)}
                self.log(f"réplica atualizada para v{request.version} "
                         f"(dist {request.best.distance:.2f}, líder {request.leader_id})")
            v = self.replica["version"]
        return island_pb2.ReplicaAck(ack=True, version=v)

    def GetReplica(self, request, context):
        with self.rep_lock:
            r = dict(self.replica)
        dist = r["distance"] if r["route"] else 0.0
        return island_pb2.ReplicaUpdate(
            version=r["version"], leader_id=r["leader"],
            best=island_pb2.Route(cities=r["route"], distance=dist))

    # ---------- Bully ----------
    def announce_to(self, pid):
        try:
            self.stubs[pid].Coordinator(island_pb2.CoordinatorRequest(leader_id=self.id),
                                        timeout=RPC_TIMEOUT)
        except grpc.RpcError:
            pass

    def start_election(self):
        with self.meta_lock:
            if self.in_election:
                return
            self.in_election = True
            self.leader_id = None
        try:
            while True:
                self.log("iniciando eleição")
                answered = False
                for pid in [p for p in self.stubs if p > self.id]:
                    try:
                        r = self.stubs[pid].Election(
                            island_pb2.ElectionRequest(sender_id=self.id),
                            timeout=RPC_TIMEOUT)
                        if r.ok:
                            answered = True
                    except grpc.RpcError:
                        pass
                if not answered:
                    self.become_leader()
                    return
                deadline = time.time() + ELECTION_TIMEOUT
                while time.time() < deadline:
                    if self.leader_id is not None:
                        return
                    time.sleep(0.1)
                self.log("ninguém se anunciou, repetindo eleição")
        finally:
            with self.meta_lock:
                self.in_election = False

    def become_leader(self):
        self.leader_id = self.id
        self.log("SOU O LÍDER, anunciando a todos", force=True)
        for pid, stub in self.stubs.items():
            try:
                stub.Coordinator(island_pb2.CoordinatorRequest(leader_id=self.id),
                                 timeout=RPC_TIMEOUT)
            except grpc.RpcError:
                pass
        self.sync_replica()

    def sync_replica(self):
        """Novo líder recupera a réplica mais nova entre os nós vivos."""
        with self.rep_lock:
            melhor = dict(self.replica)
        origem = self.id
        for pid, stub in self.stubs.items():
            try:
                r = stub.GetReplica(island_pb2.GetReplicaRequest(sender_id=self.id),
                                    timeout=RPC_TIMEOUT)
                if r.version > melhor["version"]:
                    melhor = {"version": r.version, "leader": r.leader_id,
                              "distance": r.best.distance, "route": list(r.best.cities)}
                    origem = pid
            except grpc.RpcError:
                pass
        with self.rep_lock:
            self.replica = melhor
        self.replica_committed = True
        if melhor["route"]:
            self.log(f"RÉPLICA RECUPERADA: v{melhor['version']} "
                     f"(dist {melhor['distance']:.2f}, "
                     f"{'cópia local' if origem == self.id else f'veio do nó {origem}'})",
                     force=True)
            # reinsere a melhor rota global na população do novo líder
            with self.lock:
                self.island.receive_migrants([list(melhor["route"])])

    def replicate(self, route, dist):
        """Primário-backup: envia nova versão e exige maioria (quórum)."""
        with self.rep_lock:
            v = self.replica["version"] + 1
            self.replica = {"version": v, "leader": self.id,
                            "distance": dist, "route": list(route)}
        msg = island_pb2.ReplicaUpdate(
            version=v, leader_id=self.id,
            best=island_pb2.Route(cities=route, distance=dist))
        acks = 1                                   # o próprio líder
        for pid, stub in self.stubs.items():
            try:
                if stub.ReplicateBest(msg, timeout=RPC_TIMEOUT).ack:
                    acks += 1
            except grpc.RpcError:
                self.mark_suspect(pid)
        quorum = self.total // 2 + 1
        self.replica_committed = acks >= quorum
        if self.replica_committed:
            self.log(f"COMMIT réplica v{v} (acks {acks}/{self.total}, quórum {quorum})",
                     force=True)
        else:
            self.log(f"réplica v{v} SEM QUÓRUM (acks {acks}/{self.total}), "
                     f"tentando de novo no próximo relatório", force=True)

    def monitor_loop(self):
        time.sleep(3)
        self.start_election()
        failures = 0
        last_report = 0
        last_leader = None
        while True:
            time.sleep(HEARTBEAT_INTERVAL)
            leader = self.leader_id
            if leader != last_leader:
                failures = 0
                last_leader = leader
            if leader is None:
                self.start_election()
            elif leader == self.id:
                if time.time() - last_report >= REPORT_INTERVAL:
                    self.leader_report()
                    last_report = time.time()
            else:
                try:
                    self.stubs[leader].Heartbeat(
                        island_pb2.HeartbeatRequest(sender_id=str(self.id)),
                        timeout=RPC_TIMEOUT)
                    failures = 0
                except grpc.RpcError:
                    failures += 1
                    self.log(f"heartbeat do líder {leader} falhou ({failures}/2)", force=True)
                    if failures >= 2:
                        failures = 0
                        self.log(f"líder {leader} considerado morto", force=True)
                        self.mark_suspect(leader)
                        self.start_election()

    def leader_report(self):
        # reanuncia a liderança a cada relatório: corrige anúncios perdidos
        # e evita dois líderes ao mesmo tempo
        for pid in self.stubs:
            self.announce_to(pid)
        if self.leader_id != self.id:
            return
        results = []
        with self.lock:
            b = self.island.best()
            results.append((self.id, self.island.distance(b), list(b), self.generation))
        vivos = {self.id}
        for pid, stub in self.stubs.items():
            try:
                r = stub.GetBest(island_pb2.GetBestRequest(), timeout=RPC_TIMEOUT)
                results.append((pid, r.best.distance, list(r.best.cities), r.generation))
                vivos.add(pid)
            except grpc.RpcError:
                self.mark_suspect(pid)

        # detecção de nós que caíram / voltaram
        if self.known_alive:
            for p in sorted(self.known_alive - vivos):
                self.log(f"FALHA DETECTADA: nó {p} não responde", force=True)
            for p in sorted(vivos - self.known_alive):
                self.log(f"nó {p} voltou / entrou no sistema", force=True)
        self.known_alive = vivos

        nid, dist, route, _ = min(results, key=lambda x: x[1])
        gens = {n: g for n, _, _, g in results}
        self.log(f"RELATÓRIO GLOBAL: {len(results)}/{self.total} nós vivos, "
                 f"melhor = {dist:.2f} (nó {nid}) | gerações: {gens}", force=True)

        with self.rep_lock:
            rep_dist = self.replica["distance"]
        if dist < rep_dist - 1e-9:
            self.log(f"melhor rota (ordem de visita): {route}")
            self.replicate(route, dist)
            if salvar_imagem(self.island.cities, route, dist,
                             "melhor_rota.png", "Melhor rota global"):
                self.log("imagem salva em imagens/melhor_rota.png")
        elif not self.replica_committed:
            with self.rep_lock:
                r = dict(self.replica)
            self.replicate(r["route"], r["distance"])

        if (self.max_gens and not self.final_printed
                and all(g >= self.max_gens for g in gens.values())):
            self.final_printed = True
            with self.rep_lock:
                r = dict(self.replica)
            self.log("=" * 50, force=True)
            self.log(f"RESULTADO FINAL ({self.max_gens} gerações por nó, "
                     f"{len(results)} nós)", force=True)
            self.log(f"distância: {r['distance']:.2f} (réplica v{r['version']})", force=True)
            self.log(f"rota: {r['route']}", force=True)
            if salvar_imagem(self.island.cities, r["route"], r["distance"],
                             "melhor_rota_final.png", "Resultado final"):
                self.log("imagem salva em imagens/melhor_rota_final.png", force=True)
            self.log("=" * 50, force=True)

    # ---------- migração com tolerância a falhas ----------
    def send_migrants(self):
        with self.lock:
            migrants = self.island.get_migrants(N_MIGRANTS)
            routes = [island_pb2.Route(cities=m, distance=self.island.distance(m))
                      for m in migrants]
        candidatos = self.alive_peers()
        random.shuffle(candidatos)
        for target in candidatos:
            try:
                self.stubs[target].Migrate(
                    island_pb2.MigrateRequest(sender_id=str(self.id), migrants=routes),
                    timeout=RPC_TIMEOUT)
                return
            except grpc.RpcError as e:
                self.mark_suspect(target)
                self.log(f"nó {target} indisponível ({e.code().name}), "
                         f"tentando outro nó", force=True)
        if self.stubs:
            self.log("nenhum nó disponível para migração, seguindo sozinho")

    # ---------- evolução ----------
    def evolution_loop(self):
        t0 = time.perf_counter()
        start_gen = self.generation
        while True:
            if self.max_gens and self.generation >= self.max_gens:
                if self.result_file and not os.path.exists(self.result_file):
                    with self.lock:
                        b = self.island.best()
                        d = self.island.distance(b)
                    with open(self.result_file, "w") as f:
                        json.dump({"node": self.id, "distance": d,
                                   "generations": self.generation - start_gen,
                                   "elapsed": time.perf_counter() - t0}, f)
                time.sleep(0.5)
                continue
            with self.lock:
                self.island.evolve(GENS_PER_STEP)
                self.generation += GENS_PER_STEP
                gen = self.generation
            if gen % MIGRATION_EVERY == 0 and self.stubs:
                self.send_migrants()
            if gen % CHECKPOINT_EVERY == 0:
                self.save_checkpoint()
            if self.step_sleep:
                time.sleep(self.step_sleep)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--id", type=int, required=True)
    p.add_argument("--total", type=int, required=True, help="quantidade total de nós")
    p.add_argument("--max-gens", type=int, default=0,
                   help="gerações por nó até parar (0 = roda para sempre)")
    p.add_argument("--peers", default="",
                   help='endereços dos nós, ex.: "1=192.168.0.10,2=192.168.0.11:50052"')
    p.add_argument("--port", type=int, default=0, help="porta local (padrão 50050+id)")
    p.add_argument("--resume", action="store_true",
                   help="retoma do checkpoint_no<id>.json (após uma queda)")
    p.add_argument("--step-sleep", type=float, default=0.05,
                   help="pausa entre blocos de gerações (0 no benchmark)")
    p.add_argument("--result-file", default="", help=argparse.SUPPRESS)
    p.add_argument("--quiet", action="store_true", help="mostra só eventos importantes")
    args = p.parse_args()

    peers = parse_peers(args.peers, args.total)
    port = args.port or int(peers[args.id].rsplit(":", 1)[1])

    node = Node(args.id, args.total, args.max_gens, peers, args.resume,
                args.step_sleep, args.result_file, args.quiet)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    island_pb2_grpc.add_IslandServiceServicer_to_server(node, server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    node.log(f"servidor na porta {port} | peers: "
             f"{ {k: v for k, v in peers.items() if k != args.id} }", force=True)

    threading.Thread(target=node.evolution_loop, daemon=True).start()
    threading.Thread(target=node.monitor_loop, daemon=True).start()
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        node.log("encerrando", force=True)
        server.stop(0)


if __name__ == "__main__":
    main()
