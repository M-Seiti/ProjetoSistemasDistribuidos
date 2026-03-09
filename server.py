import json          # serialização
import os            # variáveis de ambiente
import socket        # comunicação TCP
import threading     # concorrência
import time          # timestamp
from typing import Any, Dict, Optional  # tipagem

HOST = "127.0.0.1"   # endereço local
PORTA = 5000         # porta do servidor

KAFKA_ENABLED = os.getenv("KAFKA_ENABLED", "1") == "1"  # habilitação kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")  # broker
TOPICO_COMANDOS = os.getenv("KAFKA_TOPIC_COMMANDS", "marketplace.comandos")  # tópico comandos
TOPICO_EVENTOS = os.getenv("KAFKA_TOPIC_EVENTS", "marketplace.eventos")  # tópico eventos
TOPICO_COORDENACAO = os.getenv("KAFKA_TOPIC_COORDINATION", "marketplace.coordenacao")  # tópico coordenação

_kafka_producer = None
_kafka_lock = threading.Lock()  # sincronização kafka

def _inicializar_kafka() -> Optional[Any]:
    global _kafka_producer
    if not KAFKA_ENABLED:
        return None
    try:
        from kafka import KafkaProducer  # produtor kafka

        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,  # conexão broker
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),  # serialização valor
            key_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else v,  # serialização chave
        )
        _kafka_producer = producer
        return producer
    except Exception:
        _kafka_producer = None
        return None

def publicar_kafka(topico: str, mensagem: Dict[str, Any], chave: Optional[str] = None):
    producer = _kafka_producer
    if producer is None:
        return
    try:
        with _kafka_lock:  # exclusão mútua
            future = producer.send(topico, key=chave, value=mensagem)  # publicação
            future.get(timeout=3)  # confirmação
    except Exception:
        pass

mercado = {  # estado compartilhado
    "pikachu": {"preco": 100.0, "quantidade": 5},
    "charmander": {"preco": 150.0, "quantidade": 3},
    "bulbasaur": {"preco": 120.0, "quantidade": 4},
}

mercado_lock = threading.Lock()  # lock mercado
clientes = []                    # conexões ativas
nomes = {}                       # identificação clientes
clientes_lock = threading.Lock() # lock clientes

class RelogioLamport:
    def __init__(self):
        self.t = 0  # tempo lógico

    def marcar(self):
        self.t += 1  # evento local
        return self.t

    def atualizar(self, remoto):
        self.t = max(self.t, int(remoto or 0)) + 1  # merge lamport
        return self.t

class RelogioVetorial:
    def __init__(self, id_):
        self.id = id_
        self.v = {id_: 0}  # vetor inicial

    def incrementar(self):
        self.v[self.id] = self.v.get(self.id, 0) + 1  # evento local
        return self.v[self.id]

    def atualizar(self, remoto):
        for k, val in (remoto or {}).items():
            self.v[k] = max(self.v.get(k, 0), int(val))  # merge vetorial
        self.incrementar()  # recebimento

    def para_dict(self):
        return dict(self.v)  # serialização

relogio_lamport_servidor = RelogioLamport()         # relógio lamport
relogio_vetorial_servidor = RelogioVetorial("servidor")  # relógio vetorial

def agora():
    return time.time()  # tempo real

def enviar_json(writer, msg):
    if msg.get("tipo") == "evento":
        msg.setdefault("lamport", relogio_lamport_servidor.t)  # carimbo lamport
        msg.setdefault("vector", relogio_vetorial_servidor.para_dict())  # carimbo vetorial
    writer.write((json.dumps(msg) + "\n").encode())  # envio
    writer.flush()  # descarga buffer

def ler_json(reader):
    linha = reader.readline()  # leitura linha
    if not linha:
        return None  # desconexão
    return json.loads(linha.decode())  # desserialização

def snapshot_mercado():
    with mercado_lock:  # consistência
        return [
            {"pokemon": p, "preco": v["preco"], "quantidade": v["quantidade"]}
            for p, v in mercado.items()
        ]  # snapshot

def broadcast_evento(evento, excluir=None):
    with clientes_lock:
        destino = list(clientes)  # cópia segura
    for c in destino:
        if c is excluir:
            continue
        enviar_json(c, dict(evento))  # difusão

def processar_comando(msg, writer):
    eventos = []  # fila de resposta
    acao = msg.get("acao")  # roteamento
    dados = msg.get("dados", {})  # payload
    msg_id = msg.get("id")  # correlação
    nome = nomes.get(writer, "desconhecido")  # origem
    rl = msg.get("lamport")  # lamport remoto
    rv = msg.get("vector")   # vetor remoto

    if rl is not None:
        relogio_lamport_servidor.atualizar(rl)  # atualização lamport
    if rv is not None:
        relogio_vetorial_servidor.atualizar(rv)  # atualização vetorial

    if acao == "registrar":
        nomes[writer] = dados.get("nome", "desconhecido")  # registro cliente
        eventos.append({"tipo":"evento","acao":"registrado","id":msg_id,"origem":"servidor","ts":agora(),"dados":{"mensagem":"Registrado"}})  # confirmação
        return eventos

    if acao == "request_resource":
        with clientes_lock:
            num = len(clientes)  # participantes
            for c in list(clientes):
                enviar_json(c,{
                    "tipo":"evento",
                    "acao":"request_resource",  # exclusão mútua
                    "origem":nome,
                    "id":msg_id,
                    "ts":agora(),
                    "dados":{
                        "requester":nome,         # solicitante
                        "num_clients":num,        # cardinalidade
                        "lamport":msg.get("lamport"),  # ordem lógica
                        "vector":msg.get("vector")     # causalidade
                    }
                })
        return []

    if acao == "reply_resource":
        target = dados.get("to")  # destino resposta
        with clientes_lock:
            for c,n in list(nomes.items()):
                if n == target:
                    enviar_json(c,{
                        "tipo":"evento",
                        "acao":"reply_resource",  # permissão
                        "origem":nome,
                        "id":msg_id,
                        "ts":agora(),
                        "dados":{"from":nome}     # remetente
                    })
                    break
        return []

    if acao == "release_resource":
        with clientes_lock:
            for c in list(clientes):
                enviar_json(c,{
                    "tipo":"evento",
                    "acao":"release_resource",  # liberação
                    "origem":nome,
                    "id":msg_id,
                    "ts":agora(),
                    "dados":{"releaser":nome}   # liberador
                })
        return []

    if acao == "elect":
        with clientes_lock:
            names = [n for n in nomes.values() if n != "desconhecido"]  # candidatos
        if names:
            leader = sorted(names)[0]  # critério lexicográfico
            ev = {
                "tipo":"evento",
                "acao":"leader_announced",  # eleição
                "origem":"servidor",
                "id":msg_id,
                "ts":agora(),
                "dados":{"leader":leader}   # líder
            }
            broadcast_evento(ev)  # anúncio
        return []

    if nome == "desconhecido":
        eventos.append({"tipo":"evento","acao":"erro","id":msg_id,"origem":"servidor","ts":agora(),"dados":{"mensagem":"Registre-se primeiro"}})  # validação
        return eventos

    if acao == "listar":
        eventos.append({"tipo":"evento","acao":"resultado","id":msg_id,"origem":"servidor","ts":agora(),"dados":{"itens":snapshot_mercado()}})  # consulta
        return eventos

    if acao == "comprar":
        p = str(dados["pokemon"]).lower()  # normalização
        q = int(dados["quantidade"])       # quantidade
        with mercado_lock:
            if p not in mercado or mercado[p]["quantidade"] < q:
                eventos.append({"tipo":"evento","acao":"erro","id":msg_id,"origem":"servidor","ts":agora(),"dados":{"mensagem":"Compra inválida"}})  # validação
                return eventos
            mercado[p]["quantidade"] -= q  # atualização estoque

        eventos.append({"tipo":"evento","acao":"resultado","id":msg_id,"origem":"servidor","ts":agora(),"dados":{"mensagem":f"{nome} comprou {q}x {p}"}})  # retorno operação
        eventos.append({"tipo":"evento","acao":"mercado_atualizado","origem":"servidor","ts":agora(),"dados":{"pokemon":p}})  # broadcast estado
        return eventos

    if acao == "vender":
        p = str(dados["pokemon"]).lower()  # normalização
        q = int(dados["quantidade"])       # quantidade
        preco = float(dados["preco"])      # preço
        with mercado_lock:
            if p not in mercado:
                mercado[p]={"preco":preco,"quantidade":q}  # inserção
            else:
                mercado[p]["preco"]=preco                  # atualização preço
                mercado[p]["quantidade"]+=q                # atualização estoque

        eventos.append({"tipo":"evento","acao":"resultado","id":msg_id,"origem":"servidor","ts":agora(),"dados":{"mensagem":f"{nome} vendeu {q}x {p}"}})  # retorno operação
        eventos.append({"tipo":"evento","acao":"mercado_atualizado","origem":"servidor","ts":agora(),"dados":{"pokemon":p}})  # broadcast estado
        return eventos

    if acao == "sair":
        eventos.append({"tipo":"evento","acao":"encerrar","id":msg_id,"origem":"servidor","ts":agora(),"dados":{"mensagem":"Encerrando"}})  # finalização
        return eventos

    eventos.append({"tipo":"evento","acao":"erro","id":msg_id,"origem":"servidor","ts":agora(),"dados":{"mensagem":"Ação inválida"}})  # fallback
    return eventos

def tratar_cliente(sock,endereco):
    reader = sock.makefile("rb")  # entrada
    writer = sock.makefile("wb")  # saída

    with clientes_lock:
        clientes.append(writer)  # registro conexão

    try:
        enviar_json(writer,{
            "tipo":"evento",
            "acao":"boas_vindas",  # handshake
            "origem":"servidor",
            "ts":agora(),
            "dados":{"mensagem":"Conectado"}
        })

        while True:
            msg = ler_json(reader)  # recepção
            if msg is None:
                break  # desconexão

            eventos = processar_comando(msg,writer)  # processamento

            for ev in eventos:
                if ev["acao"]=="mercado_atualizado":
                    broadcast_evento(ev)  # difusão
                else:
                    enviar_json(writer,ev)  # resposta direta

            if any(ev["acao"]=="encerrar" for ev in eventos):
                break  # encerramento

    finally:
        with clientes_lock:
            if writer in clientes:
                clientes.remove(writer)  # limpeza conexão
            nomes.pop(writer,None)       # limpeza nome
        sock.close()  # fechamento socket

def main():
    _inicializar_kafka()  # bootstrap kafka

    with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)  # reuso porta
        s.bind((HOST,PORTA))   # bind
        s.listen()             # escuta
        print(f"Servidor ativo em {HOST}:{PORTA}")  # status

        while True:
            conn,addr = s.accept()  # nova conexão
            threading.Thread(target=tratar_cliente,args=(conn,addr),daemon=True).start()  # thread cliente

if __name__=="__main__":
    main()  # entrada principal