import socket     # comunicação TCP
import threading  # concorrência
import json       # serialização
import uuid       # identificador único
import time       # timestamp

HOST = "127.0.0.1"  # endereço servidor
PORTA = 5000        # porta servidor

lamport = 0   # relógio lógico
vector = {}   # relógio vetorial

nome = None   # identidade cliente

def incrementar_lamport():
    global lamport
    lamport += 1   # evento local
    return lamport


def atualizar_lamport(remoto):
    global lamport
    lamport = max(lamport, remoto) + 1   # merge lamport


def enviar_json(sock, msg):
    sock.sendall((json.dumps(msg) + "\n").encode())   # envio json


def receber_json(sock):
    buffer = ""   # buffer recepção
    while True:
        data = sock.recv(1024).decode()   # leitura socket
        if not data:
            return None   # desconexão
        buffer += data    # acumulação
        if "\n" in buffer:
            linha, buffer = buffer.split("\n", 1)   # delimitação mensagem
            return json.loads(linha)   # desserialização


def listener(sock):

    global lamport

    while True:

        msg = receber_json(sock)   # recepção assíncrona

        if msg is None:
            break   # fim conexão

        rl = msg.get("lamport")   # timestamp remoto

        if rl is not None:
            atualizar_lamport(rl)   # atualização relógio

        print("\nEVENTO:", msg)   # observabilidade


def enviar_comando(sock, acao, dados=None):

    incrementar_lamport()   # marca envio

    msg = {
        "tipo": "comando",              # categoria
        "acao": acao,                   # operação
        "id": str(uuid.uuid4()),        # correlação
        "origem": f"cliente:{nome}",    # identificação
        "ts": time.time(),              # tempo real
        "lamport": lamport,             # ordem lógica
        "vector": vector,               # causalidade
        "dados": dados or {}            # payload
    }

    enviar_json(sock, msg)   # transmissão


def main():

    global nome

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)   # socket TCP
    sock.connect((HOST, PORTA))   # conexão servidor

    nome = input("Nome do treinador: ")   # entrada usuário

    t = threading.Thread(target=listener, args=(sock,), daemon=True)   # thread recepção
    t.start()

    enviar_comando(sock, "registrar", {"nome": nome})   # registro cliente

    while True:

        comando = input("> ")   # interface linha comando

        if comando == "LISTAR":
            enviar_comando(sock, "listar")   # consulta mercado

        elif comando.startswith("COMPRAR"):
            _, p, q = comando.split()   # parsing compra
            enviar_comando(sock, "comprar", {"pokemon": p, "quantidade": int(q)})   # operação compra

        elif comando.startswith("VENDER"):
            _, p, q, preco = comando.split()   # parsing venda
            enviar_comando(sock, "vender", {
                "pokemon": p,
                "quantidade": int(q),
                "preco": float(preco)
            })   # operação venda

        elif comando == "REQ":
            enviar_comando(sock, "request_resource")   # exclusão mútua

        elif comando == "REL":
            enviar_comando(sock, "release_resource")   # liberação recurso

        elif comando == "ELECT":
            enviar_comando(sock, "elect")   # eleição líder

        elif comando == "SAIR":
            enviar_comando(sock, "sair")   # encerramento
            break


if __name__ == "__main__":
    main()   # entrada principal