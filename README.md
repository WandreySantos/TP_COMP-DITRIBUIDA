# Algoritmo Genético Distribuído (TSP) — gRPC, Bully, tolerância a falhas e réplicas

Cada nó roda uma "ilha" de um algoritmo genético para o Problema do Caixeiro
Viajante (50 cidades), troca indivíduos com os outros nós via gRPC, participa
de uma eleição de líder (Bully) e guarda uma réplica da melhor rota global.

| Entrega | Requisito | Onde está |
|---|---|---|
| 1 | RPC (gRPC) | `proto/island.proto`, `node.py` |
| 1 | Eleição de líder (Bully) | `start_election`, `Election`, `Coordinator` |
| 2 (obrigatório) | Tratamento de falhas | heartbeat, detector de suspeitos, migração com nova tentativa, checkpoint + `--resume` |
| 2 | Controle de réplicas | primário-backup com versão e quórum (`ReplicateBest`, `GetReplica`) |
| 2 | Análise de desempenho | `benchmark.py` (sequencial x distribuído) |

## 1. Pré-requisitos
Python 3.10–3.12 e pip. Internet só para instalar os pacotes.

## 2. Arquivos
```
ga-distribuido/
├── ga_core.py          # algoritmo genético (uma ilha)
├── node.py             # nó distribuído (gRPC, Bully, falhas, réplicas)
├── benchmark.py        # análise de desempenho
├── visualizar.py       # mostra a evolução de uma ilha (rotas.png)
├── requirements.txt    # grpcio, grpcio-tools, matplotlib
└── proto/island.proto
```
`island_pb2.py` e `island_pb2_grpc.py` são gerados no passo 4. Não copie a pasta `.venv`.

## 3. Ambiente
```
python -m venv .venv
.venv\Scripts\activate              # Windows CMD/PowerShell
source .venv/Scripts/activate       # Windows Git Bash
source .venv/bin/activate           # Linux/macOS
python -m pip install -r requirements.txt
```
Erro de script no PowerShell: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.

## 4. Gerar o código gRPC (obrigatório de novo: o .proto ganhou 2 RPCs)
```
python -m grpc_tools.protoc -I proto --python_out=. --grpc_python_out=. proto/island.proto
```

## 5. Testes rápidos sem rede
```
python ga_core.py        # distância cai de ~2000 para ~670
python visualizar.py     # gera rotas.png
```

## 6. Rodar 3 nós (mesma máquina)
Um terminal por nó (ambiente ativado):
```
python node.py --id 1 --total 3 --max-gens 1000
python node.py --id 2 --total 3 --max-gens 1000
python node.py --id 3 --total 3 --max-gens 1000
```
Porta = 50050 + id. `--max-gens 0` (padrão) roda para sempre. `--quiet` mostra só eventos importantes.
O líder salva `melhor_rota.png` a cada melhora e `melhor_rota_final.png` no fim.
Cada nó grava `checkpoint_no<id>.json` a cada 50 gerações.

## 7. Rodar em máquinas diferentes (rede local)
Mesmo `--peers` em todos os PCs (porta opcional; padrão 50050+id):
```
python node.py --id 1 --total 3 --peers "1=192.168.0.10,2=192.168.0.11,3=192.168.0.12"
```
Libere as portas 50051–5005N no firewall (Windows, como admin):
`netsh advfirewall firewall add rule name="GA gRPC" dir=in action=allow protocol=TCP localport=50051-50060`

## 8. Roteiro de testes (tratamento de falhas e réplicas)

| Teste | Ação | O que deve aparecer |
|---|---|---|
| Funcionamento | Subir 1, 2 e 3 | nó 3: `SOU O LÍDER`, `RELATÓRIO GLOBAL: 3/3 nós vivos`, `COMMIT réplica v1 (acks 3/3, quórum 2)`; nos outros: `réplica atualizada para v1` |
| Queda do líder | Ctrl+C no nó 3 | nós 1 e 2: `heartbeat do líder 3 falhou (1/2)`, `(2/2)`, `considerado morto`; nó 2: `SOU O LÍDER` e `RÉPLICA RECUPERADA: vN` (melhor rota não se perde) |
| Queda de nó comum | Ctrl+C no nó 1 | líder: `FALHA DETECTADA: nó 1 não responde`, `2/3 nós vivos`; quem ia migrar para o 1: `nó 1 indisponível, tentando outro nó` |
| Recuperação (crash) | `python node.py --id 1 --total 3 --resume` | `RECUPERADO do checkpoint: geração X, réplica vN`; líder: `nó 1 voltou / entrou no sistema` |
| Retorno do líder | `python node.py --id 3 --total 3 --resume` | nó 3 volta como líder e recupera a réplica mais nova dos outros (`veio do nó …`) |
| Sem quórum | Com 3 nós, derrubar 2 | líder: `réplica vN SEM QUÓRUM (acks 1/3)`; ao voltar um nó, a versão é reenviada e confirmada |
| 5 nós | `--total 5`, ids 1 a 5 | líder 5; se cair, o 4 assume |

## 9. Análise de desempenho
```
python benchmark.py --nodes 1 2 3 4 --gens 500 --reps 3
```
Compara o mesmo trabalho (N ilhas × G gerações) em **1 processo sequencial** e em
**N nós gRPC em paralelo**. Gera `desempenho.csv` e `desempenho.png` (tempo e speedup).
O speedup depende dos núcleos da máquina: com N nós em N núcleos, o esperado é ficar perto de N,
menos o custo de comunicação. Feche outros programas antes de medir.

## 10. Problemas comuns

| Sintoma | Causa provável |
|---|---|
| `No module named grpc_tools` | Ambiente não ativado: passo 3 |
| `No module named island_pb2` ou `has no attribute 'ReplicaUpdate'` | Regerar o gRPC: passo 4 |
| `address already in use` | Já existe nó com esse id rodando |
| `UNAVAILABLE` no começo | O outro nó ainda não subiu (normal) |
| Nós em PCs diferentes não se veem | Firewall ou IP errado no `--peers` |
