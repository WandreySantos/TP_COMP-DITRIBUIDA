"""Aplica os ajustes no node.py (dois líderes + horário no log).
Uso: python aplicar_ajustes.py   (na pasta do projeto)
Cria backup em node_backup.py antes de alterar.
"""
import shutil

ARQ = "node.py"
s = open(ARQ, encoding="utf-8").read()
shutil.copy(ARQ, "node_backup.py")

trocas = [
    ("1. localhost -> 127.0.0.1",
     'peers = {pid: f"localhost:{BASE_PORT + pid}"',
     'peers = {pid: f"127.0.0.1:{BASE_PORT + pid}"'),

    ("2. Coordinator sem repetir 'novo líder'",
     """        else:
            self.leader_id = request.leader_id
            self.log(f"novo líder: {request.leader_id}")""",
     """        elif self.leader_id != request.leader_id:
            self.leader_id = request.leader_id
            self.log(f"novo líder: {request.leader_id}")"""),

    ("3. líder se reanuncia a cada relatório",
     """    def leader_report(self):
        results = []""",
     """    def leader_report(self):
        # reanuncia a liderança a cada relatório: corrige anúncios perdidos
        # e evita dois líderes ao mesmo tempo
        for pid in self.stubs:
            self.announce_to(pid)
        if self.leader_id != self.id:
            return
        results = []"""),

    ("4. horário no log",
     'print(f"[nó {self.id}] {msg}", flush=True)',
     'print(f"{time.strftime(\'%H:%M:%S\')} [nó {self.id}] {msg}", flush=True)'),
]

ok = True
for nome, antigo, novo in trocas:
    if novo in s:
        print(f"[já aplicado] {nome}")
    elif antigo in s:
        s = s.replace(antigo, novo, 1)
        print(f"[OK] {nome}")
    else:
        print(f"[NÃO ENCONTRADO] {nome}")
        ok = False

open(ARQ, "w", encoding="utf-8").write(s)
compile(s, ARQ, "exec")
print("\nnode.py atualizado." if ok else "\nAlgum trecho não foi encontrado: mande o node.py.")
