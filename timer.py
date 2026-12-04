import time
from datetime import datetime

inicio = None

while True:
    print("\n===== CRONÔMETRO GA =====")
    print("1 - Iniciar medição")
    print("2 - Finalizar medição")
    print("3 - Sair")

    opcao = input("Escolha: ")

    if opcao == "1":
        inicio = time.perf_counter()
        print(f"Iniciado às {datetime.now():%H:%M:%S}")

    elif opcao == "2":
        if inicio is None:
            print("Nenhuma medição iniciada.")
        else:
            tempo = time.perf_counter() - inicio
            print(f"Finalizado às {datetime.now():%H:%M:%S}")
            print(f"Tempo total: {tempo:.2f} segundos")
            inicio = None

    elif opcao == "3":
        break

    else:
        print("Opção inválida.")